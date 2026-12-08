package tui

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/workload"
)

func terminalMetricsUpdate() *MultiNodeMetricsUpdate {
	return &MultiNodeMetricsUpdate{Aggregated: &PerformanceMetric{
		StepID: "step-final", OpType: "CREATE", TestState: constants.TestStateCompleted, CompletionPercent: 100,
	}}
}

func TestCompletionReachedWaitsForCompletedWhenTheEntryCollectsFilesAfterTheTotals(t *testing.T) {
	running := &TestStatus{State: constants.StateRunning}
	completed := &TestStatus{State: constants.StateCompleted}
	lost := errors.New("the entry engine no longer reports run 41")
	for _, tc := range []struct {
		name            string
		requireTerminal bool
		update          *MultiNodeMetricsUpdate
		status          *TestStatus
		statusErr       error
		entryLost       error
		want            bool
	}{
		{"terminal metrics end an ordinary run", false, terminalMetricsUpdate(), running, nil, nil, true},
		{"terminal metrics while RUNNING do not end a collecting run", true, terminalMetricsUpdate(), running, nil, nil, false},
		{"COMPLETED ends a collecting run", true, terminalMetricsUpdate(), completed, nil, nil, true},
		{"COMPLETED ends a collecting run without metrics", true, nil, completed, nil, nil, true},
		{"an unanswered status does not end a collecting run", true, terminalMetricsUpdate(), nil, errors.New("timeout"), nil, false},
		{"a lost owned run never ends a collecting run normally", true, terminalMetricsUpdate(), completed, nil, lost, false},
		{"a lost owned run never ends an ordinary run normally", false, terminalMetricsUpdate(), running, nil, lost, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &MultiHostTestOrchestrator{requireTerminal: tc.requireTerminal, expectedStepIDs: []string{"step-final"}}
			if got := m.completionReached(tc.update, tc.status, tc.statusErr, tc.entryLost); got != tc.want {
				t.Fatalf("completionReached() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSetCompletionRulesRequiresTerminalOnlyForDistributedCollectingRuns(t *testing.T) {
	saveItemsWrite := scenario.ScenarioParams{WorkloadType: workload.Write, SaveItems: true}
	for _, tc := range []struct {
		name        string
		distributed bool
		params      scenario.ScenarioParams
		want        bool
	}{
		{"distributed write with save-items", true, saveItemsWrite, true},
		{"single-host write with save-items", false, saveItemsWrite, false},
		{"distributed write without save-items", true, scenario.ScenarioParams{WorkloadType: workload.Write}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, closedServerURL(), newSteppingClock(time.Second), "worker")
			wrapper.setCompletionRules(tc.params, NewLaunchHooks(nil), tc.distributed)
			if wrapper.requireTerminal != tc.want {
				t.Fatalf("requireTerminal = %v, want %v", wrapper.requireTerminal, tc.want)
			}
		})
	}
}

// collectingRunServer answers /status with RUNNING for run 41 for runningPolls polls, then with
// final, and /metrics/json throughout with the terminal CREATE row of step s-create.
func collectingRunServer(t *testing.T, runningPolls int32, final string, statusCalls *atomic.Int32) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/status":
			if statusCalls.Add(1) <= runningPolls {
				_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":41,"step_id":"s-create"}`))
				return
			}
			_, _ = w.Write([]byte(final))
		case "/metrics/json":
			_, _ = fmt.Fprintf(w, `[{"metrics_schema":2,"scope":"node","role":"entry","node_id":"n0","run_id":"41",`+
				`"sample_ts":"%s","step_id":"s-create","op_type":"CREATE","timestamp":%d,"elapsed_time_seconds":0.1,`+
				`"test_state":2,"completion_percent":100,"overall_completion_percent":100,"unbounded":false,`+
				`"overall_unbounded":false,"operations":{"success_count":1,"failed_count":0,"success_rate_last":1,`+
				`"failed_rate_last":0},"bandwidth":{"bytes_total":1024,"bytes_rate_last":1024},`+
				`"timing":{"latency_mean_us":1000,"duration_mean_us":1000},"concurrency":{"current":0,"mean":0}}]`,
				time.Now().UTC().Format(time.RFC3339Nano), time.Now().UnixMilli())
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func startCollectingRunPolling(t *testing.T, serverURL string, requireTerminal, sessionManaged bool) *MultiHostTestOrchestrator {
	t.Helper()
	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, serverURL, newSteppingClock(time.Millisecond))
	wrapper.expectedStepIDs = []string{"s-create"}
	wrapper.requireTerminal = requireTerminal
	wrapper.sessionManaged = sessionManaged
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	wrapper.StartMetricsPolling(ctx)
	t.Cleanup(wrapper.StopMetricsPolling)
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("the run did not complete")
	}
	return wrapper
}

func TestMultiHostMetricsPollingCollectingRunCompletesAtTheEntrysCompleted(t *testing.T) {
	const runningPolls = 5
	completed := `{"state":"COMPLETED","run_id":41,"step_id":"none"}`

	// The control: the terminal rows alone end an ordinary run while the entry still runs.
	var ordinaryCalls atomic.Int32
	ordinary := collectingRunServer(t, runningPolls, completed, &ordinaryCalls)
	startCollectingRunPolling(t, ordinary.URL, false, true)
	if calls := ordinaryCalls.Load(); calls > runningPolls {
		t.Fatalf("the ordinary run completed after %d status polls, want it on the terminal rows", calls)
	}

	var collectingCalls atomic.Int32
	collecting := collectingRunServer(t, runningPolls, completed, &collectingCalls)
	wrapper := startCollectingRunPolling(t, collecting.URL, true, true)
	if calls := collectingCalls.Load(); calls <= runningPolls {
		t.Fatalf("completed after %d status polls, before the entry reported COMPLETED", calls)
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("CompletionError() = %v, want nil", err)
	}
}

func TestMultiHostMetricsPollingCollectingRunKeepsTheExternalStopFailure(t *testing.T) {
	for _, requireTerminal := range []bool{false, true} {
		t.Run(fmt.Sprintf("requireTerminal=%t", requireTerminal), func(t *testing.T) {
			var calls atomic.Int32
			// No RUNNING poll, so the terminal rows cannot end the run before the STOPPED.
			server := collectingRunServer(t, 0, `{"state":"STOPPED","run_id":41,"step_id":"s-create"}`, &calls)
			wrapper := startCollectingRunPolling(t, server.URL, requireTerminal, false)
			if err := wrapper.CompletionError(); !errors.Is(err, errExternalStop) {
				t.Fatalf("CompletionError() = %v, want %v", err, errExternalStop)
			}
		})
	}
}

// The distributed launch decides the final-state wait from the run's parameters.
func TestEntryAPIRunRequiresTheFinalStateForADistributedSaveItemsWrite(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/run" && r.Method == http.MethodPost:
			w.Header().Set("ETag", "\"41\"")
			_, _ = w.Write([]byte(`{"runId":"41"}`))
		case r.URL.Path == "/status":
			_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":41,"step_id":"none"}`))
		case r.URL.Path == "/metrics/json":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Millisecond), "worker")
	wrapper.waitForAPIs = func(context.Context, time.Duration) error { return nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := wrapper.startEntryAPIRun(ctx, "repo/spt:test",
		scenario.ScenarioParams{WorkloadType: workload.Write, SaveItems: true},
		[]byte(`Load.config({}).run();`), nil, "Distributed run", LaunchHooks{})
	if err != nil {
		t.Fatalf("startEntryAPIRun() error = %v", err)
	}
	defer wrapper.StopMetricsPolling()
	if !wrapper.requireTerminal {
		t.Fatal("a distributed save-items write does not wait for the entry's COMPLETED")
	}
}

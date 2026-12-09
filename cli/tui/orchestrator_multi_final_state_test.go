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
	"github.com/dell/storage-performance-tool/cli/internal/deletemetrics"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/workload"
)

func terminalMetricsUpdate() *MultiNodeMetricsUpdate {
	return &MultiNodeMetricsUpdate{Aggregated: &PerformanceMetric{
		StepID: "step-final", OpType: "CREATE", TestState: constants.TestStateCompleted, CompletionPercent: 100,
	}}
}

func TestCompletionReachedWaitsForCompletedWhenTheRunRequiresTheFinalState(t *testing.T) {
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
		{"terminal metrics end a LIST run", false, terminalMetricsUpdate(), running, nil, nil, true},
		{"terminal metrics while RUNNING do not end a waiting run", true, terminalMetricsUpdate(), running, nil, nil, false},
		{"COMPLETED reaches the end of a waiting run", true, terminalMetricsUpdate(), completed, nil, nil, true},
		// COMPLETED alone ends a waiting run that is not a DELETE; a DELETE then also needs the final
		// step's terminal DELETE row, which the polling loop reads fresh from every node.
		{"COMPLETED without metrics reaches the end of a waiting run", true, nil, completed, nil, nil, true},
		{"an unanswered status does not end a waiting run", true, terminalMetricsUpdate(), nil, errors.New("timeout"), nil, false},
		{"a lost owned run never ends a waiting run normally", true, terminalMetricsUpdate(), completed, nil, lost, false},
		{"a lost owned run never ends a LIST run normally", false, terminalMetricsUpdate(), running, nil, lost, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &MultiHostTestOrchestrator{requireTerminal: tc.requireTerminal, expectedStepIDs: []string{"step-final"}}
			if got := m.completionReached(tc.update, tc.status, tc.statusErr, tc.entryLost); got != tc.want {
				t.Fatalf("completionReached() = %v, want %v", got, tc.want)
			}
		})
	}
}

// replayParams are the scenario params replay.Generate produces for every archive: a write.
func replayParams() scenario.ScenarioParams {
	return scenario.ScenarioParams{WorkloadType: "write"}
}

func TestSetCompletionRulesRequiresTerminalForEveryWorkloadButList(t *testing.T) {
	traced := []string{scenario.OpTracePersistPath + "=true"}
	for _, tc := range []struct {
		name   string
		params scenario.ScenarioParams
		want   bool
	}{
		{"write", scenario.ScenarioParams{WorkloadType: workload.Write}, true},
		{"write with save-items", scenario.ScenarioParams{WorkloadType: workload.Write, SaveItems: true}, true},
		{"replay, as replay.Generate builds it", replayParams(), true},
		{"read", scenario.ScenarioParams{WorkloadType: workload.Read}, true},
		{"mixed without a PUT share", scenario.ScenarioParams{WorkloadType: workload.Mixed}, true},
		{"delete", scenario.ScenarioParams{WorkloadType: workload.Delete}, true},
		{"mock", scenario.ScenarioParams{WorkloadType: workload.Mock}, true},
		{"list", scenario.ScenarioParams{WorkloadType: workload.List}, false},
		{"LIST", scenario.ScenarioParams{WorkloadType: "LIST"}, false},
	} {
		for _, distributed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s distributed=%v", tc.name, distributed), func(t *testing.T) {
				_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, closedServerURL(), newSteppingClock(time.Second), "worker")
				wrapper.requireTerminal = !tc.want
				wrapper.setCompletionRules(tc.params, NewLaunchHooks(nil), distributed)
				if wrapper.requireTerminal != tc.want {
					t.Fatalf("requireTerminal = %v, want %v", wrapper.requireTerminal, tc.want)
				}
			})
		}
	}

	// A LIST waits only on a distributed launch that persists op traces (#531).
	for _, tc := range []struct {
		name        string
		overrides   []string
		distributed bool
		want        bool
	}{
		{"distributed traced list", traced, true, true},
		{"traced list on the primary alone or one host", traced, false, false},
		{"distributed untraced list", []string{scenario.OpTracePersistPath + "=false"}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, closedServerURL(), newSteppingClock(time.Second), "worker")
			wrapper.requireTerminal = !tc.want
			params := scenario.ScenarioParams{WorkloadType: workload.List, EngineOverrides: tc.overrides}
			wrapper.setCompletionRules(params, NewLaunchHooks(nil), tc.distributed)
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

// The distributed launch decides the final-state wait from the run's workload.
func TestEntryAPIRunRequiresTheFinalStateForEveryWorkloadButList(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params scenario.ScenarioParams
		want   bool
	}{
		{"write without save-items", scenario.ScenarioParams{WorkloadType: workload.Write}, true},
		{"write with save-items", scenario.ScenarioParams{WorkloadType: workload.Write, SaveItems: true}, true},
		{"replay", replayParams(), true},
		{"delete", scenario.ScenarioParams{WorkloadType: workload.Delete}, true},
		// The entry API launch is distributed: a LIST that persists op traces waits (#531).
		{"list with op traces", scenario.ScenarioParams{WorkloadType: workload.List,
			EngineOverrides: []string{scenario.OpTracePersistPath + "=true"}}, true},
		{"list without op traces", scenario.ScenarioParams{WorkloadType: workload.List}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			wrapper.requireTerminal = !tc.want
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			err := wrapper.startEntryAPIRun(ctx, "repo/spt:test", tc.params,
				[]byte(`Load.config({}).run();`), nil, "Distributed run", LaunchHooks{})
			if err != nil {
				t.Fatalf("startEntryAPIRun() error = %v", err)
			}
			defer wrapper.StopMetricsPolling()
			if wrapper.requireTerminal != tc.want {
				t.Fatalf("a distributed %s: requireTerminal = %v, want %v", tc.name, wrapper.requireTerminal, tc.want)
			}
		})
	}
}

// A multi-host replay's orchestrator gets replay.Generate's write params and no setter: they
// hold completion while the entry is RUNNING with terminal metrics, and complete on COMPLETED.
func TestMultiHostMetricsPollingReplayParamsCompleteAtTheEntrysCompleted(t *testing.T) {
	const runningPolls = 5
	var calls atomic.Int32
	server := collectingRunServer(t, runningPolls, `{"state":"COMPLETED","run_id":41,"step_id":"none"}`, &calls)
	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Millisecond), "worker")
	// Only the entry answers; the worker's poll fails, so the rows come from the entry alone.
	wrapper.multiHost.hosts = wrapper.multiHost.hosts[:1]
	wrapper.expectedStepIDs = []string{"s-create"}
	wrapper.setCompletionRules(replayParams(), NewLaunchHooks(nil), true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("the replay did not complete at the entry's COMPLETED")
	}
	if got := calls.Load(); got <= runningPolls {
		t.Fatalf("completed after %d status polls, before the entry reported COMPLETED", got)
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("CompletionError() = %v, want nil", err)
	}
}

// deleteMetricsLagServer answers /status with COMPLETED for run 41 throughout, and
// /metrics/json with a pre-terminal DELETE row (failure-budget outcome still running) for
// pendingPolls reads, then with the terminal row whose outcome is final. The first read is the
// first tick's, taken before its status; every later read follows a COMPLETED status.
func deleteMetricsLagServer(
	t *testing.T, pendingPolls int32, final string, statusCalls, metricsCalls *atomic.Int32,
) *httptest.Server {
	t.Helper()
	pending, _ := rejectedDeleteSteps(t, false)
	pending.Role = "entry"
	terminal := pending
	terminalDelete := *pending.Delete
	terminal.Delete = &terminalDelete
	terminal.Delete.FailurePolicy.Outcome = final
	pendingPayload := marshalSteps(t, []JSONMetricsStep{pending})
	terminalPayload := marshalSteps(t, []JSONMetricsStep{terminal})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/status":
			statusCalls.Add(1)
			_, _ = w.Write([]byte(`{"state":"COMPLETED","run_id":41,"step_id":"none"}`))
		case constants.SptMetricsEndpoint:
			if metricsCalls.Add(1) <= pendingPolls {
				_, _ = w.Write([]byte(pendingPayload))
				return
			}
			_, _ = w.Write([]byte(terminalPayload))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func startDeletePolling(t *testing.T, serverURL string) *MultiHostTestOrchestrator {
	t.Helper()
	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, serverURL, newSteppingClock(time.Millisecond))
	wrapper.expectedStepIDs = []string{policyTestStep}
	wrapper.setCompletionRules(scenario.ScenarioParams{WorkloadType: workload.Delete}, NewLaunchHooks(nil), true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	wrapper.StartMetricsPolling(ctx)
	t.Cleanup(wrapper.StopMetricsPolling)
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("the DELETE run did not complete")
	}
	return wrapper
}

// Trap (a): COMPLETED arrives before the DELETE's terminal metrics. Completion waits for them, so
// the rejected failure policy they carry is recorded and the run exits 1, not 0. The last of the
// bounded fresh reads after COMPLETED still counts.
func TestMultiHostDeleteCompletedBeforeTerminalMetricsKeepsTheRejectedPolicy(t *testing.T) {
	// The first tick's read, then all but the last capture read, are pending.
	const pendingPolls = constants.TerminalMetricsCaptureAttempts
	var statusCalls, metricsCalls atomic.Int32
	server := deleteMetricsLagServer(t, pendingPolls, deletemetrics.OutcomeFailed, &statusCalls, &metricsCalls)
	wrapper := startDeletePolling(t, server.URL)
	requireDeletePolicyLeaf(t, wrapper.CompletionError(), false, deleteVerdicts[0].text)
	if got := metricsCalls.Load(); got != pendingPolls+1 {
		t.Fatalf("completed after %d metrics reads, want %d: on the first terminal one", got, pendingPolls+1)
	}
}

// Trap (a): terminal DELETE metrics never arrive. The run fails after the bounded number of fresh
// reads after COMPLETED, with the local orchestrator's text.
func TestMultiHostDeleteWithoutTerminalMetricsFailsAfterTheAttemptBound(t *testing.T) {
	var statusCalls, metricsCalls atomic.Int32
	server := deleteMetricsLagServer(t, 1<<30, deletemetrics.OutcomeFailed, &statusCalls, &metricsCalls)
	wrapper := startDeletePolling(t, server.URL)
	requireDeleteCaptureFailure(t, wrapper.CompletionError())
	// The first tick's read came before its COMPLETED status, so it is not an attempt.
	if got := metricsCalls.Load() - 1; got != constants.TerminalMetricsCaptureAttempts {
		t.Fatalf("gave up after %d reads after COMPLETED, want %d", got, constants.TerminalMetricsCaptureAttempts)
	}
}

func requireDeleteCaptureFailure(t *testing.T, err error) {
	t.Helper()
	want := fmt.Sprintf("terminal DELETE metrics capture failed after %d attempts: "+
		"controller-authoritative terminal DELETE metrics are unavailable", constants.TerminalMetricsCaptureAttempts)
	if err == nil || err.Error() != want || !errors.Is(err, errTerminalDeleteMetricsUnavailable) {
		t.Fatalf("CompletionError() = %v, want %q", err, want)
	}
}

// A DELETE whose terminal metrics pass the policy completes cleanly once they arrive: here on the
// first fresh read after COMPLETED, within the COMPLETED tick.
func TestMultiHostDeleteCompletesOnTerminalMetricsThatPass(t *testing.T) {
	var statusCalls, metricsCalls atomic.Int32
	server := deleteMetricsLagServer(t, 1, deletemetrics.OutcomeCompletedCleanly, &statusCalls, &metricsCalls)
	wrapper := startDeletePolling(t, server.URL)
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("CompletionError() = %v, want nil", err)
	}
	if got := metricsCalls.Load(); got != 2 {
		t.Fatalf("completed after %d metrics reads, want 2", got)
	}
	if got := statusCalls.Load(); got != 1 {
		t.Fatalf("completed after %d COMPLETED ticks, want 1", got)
	}
}

// The terminal-metrics wait does not delay a run that is not a DELETE: it completes on its
// first COMPLETED tick.
func TestMultiHostNonDeleteRunCompletesOnItsFirstCompletedTick(t *testing.T) {
	var calls atomic.Int32
	server := collectingRunServer(t, 0, `{"state":"COMPLETED","run_id":41,"step_id":"none"}`, &calls)
	wrapper := startCollectingRunPolling(t, server.URL, true, false)
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("CompletionError() = %v, want nil", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("completed after %d COMPLETED ticks, want 1", got)
	}
}

// Trap (b): a run that ends only at COMPLETED needs /status. Without a RunSession, a /status
// outage while the entry's metrics still answer reaches the unavailable bound instead of hanging.
func TestMultiHostWaitingRunGivesUpOnAStatusOutageDespiteEntryMetrics(t *testing.T) {
	step := newTestStep()
	step.RunID = "41"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(marshalSteps(t, []JSONMetricsStep{step})))
	}))
	defer server.Close()

	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(30*time.Second))
	wrapper.setCompletionRules(scenario.ScenarioParams{WorkloadType: workload.Write}, NewLaunchHooks(nil), true)
	if !wrapper.requireTerminal || wrapper.sessionManaged {
		t.Fatalf("requireTerminal=%t sessionManaged=%t, want a waiting run without a RunSession",
			wrapper.requireTerminal, wrapper.sessionManaged)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	requireUnavailableGiveUp(t, ctx, wrapper.CompletionCh(), wrapper.CompletionError, recorder,
		entryUnavailableMessage+": unexpected status code: 503")
}

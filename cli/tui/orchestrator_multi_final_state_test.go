package tui

import (
	"context"
	"errors"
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
		name   string
		hosts  []string
		params scenario.ScenarioParams
		want   bool
	}{
		{"distributed write with save-items", []string{"worker"}, saveItemsWrite, true},
		{"single-host write with save-items", nil, saveItemsWrite, false},
		{"distributed write without save-items", []string{"worker"}, scenario.ScenarioParams{WorkloadType: workload.Write}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, closedServerURL(), newSteppingClock(time.Second), tc.hosts...)
			wrapper.setCompletionRules(tc.params, NewLaunchHooks(nil))
			if wrapper.requireTerminal != tc.want {
				t.Fatalf("requireTerminal = %v, want %v", wrapper.requireTerminal, tc.want)
			}
		})
	}
}

func TestMultiHostMetricsPollingCollectingRunCompletesAtTheEntrysCompleted(t *testing.T) {
	const runningPolls = 5
	var statusCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/status" {
			_, _ = w.Write([]byte("[]"))
			return
		}
		if statusCalls.Add(1) <= runningPolls {
			_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":41,"step_id":"none"}`))
			return
		}
		_, _ = w.Write([]byte(`{"state":"COMPLETED","run_id":41,"step_id":"none"}`))
	}))
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Millisecond), "worker")
	wrapper.requireTerminal = true
	wrapper.sessionManaged = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("a collecting run did not complete at the entry's COMPLETED")
	}
	if calls := statusCalls.Load(); calls <= runningPolls {
		t.Fatalf("completed after %d status polls, before the entry reported COMPLETED", calls)
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("CompletionError() = %v, want nil", err)
	}
}

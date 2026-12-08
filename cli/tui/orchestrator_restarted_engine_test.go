package tui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const idleAfterRestart = `{"state":"IDLE","since":"2026-12-07T21:49:39.192Z"}`

// restartedEngineServer answers /status with RUNNING for runID for ownedCalls polls, then with
// afterRestart. Metrics answer throughout with a node row that carries no run ID, as a fresh JVM does.
func restartedEngineServer(t *testing.T, runID string, ownedCalls int32, afterRestart string) *httptest.Server {
	t.Helper()
	var calls atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/status" {
			if calls.Add(1) <= ownedCalls {
				_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":` + runID + `,"step_id":"none"}`))
				return
			}
			_, _ = w.Write([]byte(afterRestart))
			return
		}
		step := newTestStep()
		step.RunID = ""
		step.StepID = ""
		_, _ = w.Write([]byte(marshalSteps(t, []JSONMetricsStep{step})))
	}))
}

func TestMonitorStatusEndsWhenTheOwnedRunIsLostAfterItWasSeen(t *testing.T) {
	server := restartedEngineServer(t, "77", 3, idleAfterRestart)
	defer server.Close()
	orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(time.Millisecond))
	orchestrator.apiClient.SetRunID("77")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go orchestrator.monitorStatus(ctx)
	requireUnavailableGiveUp(t, ctx, orchestrator.CompletionCh(), orchestrator.CompletionError, recorder,
		"the engine no longer reports run 77 (it reports IDLE with no run ID)")
}

func TestMonitorStatusSessionManagedLeavesTheLossToTheTracker(t *testing.T) {
	server := restartedEngineServer(t, "77", 3, idleAfterRestart)
	defer server.Close()
	orchestrator, _ := newUnavailableTestOrchestrator(server.URL, newSteppingClock(30*time.Second))
	orchestrator.apiClient.SetRunID("77")
	orchestrator.sessionManaged = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go orchestrator.monitorStatus(ctx)
	select {
	case <-orchestrator.CompletionCh():
		t.Fatalf("session-managed monitor ended the run: %v", orchestrator.CompletionError())
	case <-time.After(100 * time.Millisecond):
	}
}

func TestMonitorStatusIdleFromTheStartGivesUpOnlyAtTheBound(t *testing.T) {
	server := restartedEngineServer(t, "77", 0, idleAfterRestart)
	defer server.Close()
	orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(30*time.Second))
	orchestrator.apiClient.SetRunID("77")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go orchestrator.monitorStatus(ctx)
	requireUnavailableGiveUp(t, ctx, orchestrator.CompletionCh(), orchestrator.CompletionError, recorder, engineUnavailableMessage)
	if err := orchestrator.CompletionError(); !strings.Contains(err.Error(), "no longer reports run 77") {
		t.Fatalf("completion error = %v, want the foreign status as the cause", err)
	}
}

func TestMonitorStatusStopOrCancelOnTheBoundPollRecordsNoFailure(t *testing.T) {
	// The poll that crosses the bound is the stop's own: the engine answers IDLE, then the CLI stops.
	for _, seen := range []bool{false, true} {
		t.Run(map[bool]string{false: "before the owned run", true: "after the owned run"}[seen], func(t *testing.T) {
			ownedCalls := int32(0)
			if seen {
				ownedCalls = 2
			}
			var calls atomic.Int32
			var cancel context.CancelFunc
			ctx, cancelCtx := context.WithCancel(context.Background())
			cancel = cancelCtx
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path != "/status" {
					_, _ = w.Write([]byte("[]"))
					return
				}
				if calls.Add(1) <= ownedCalls {
					_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":77,"step_id":"none"}`))
					return
				}
				cancel()
				_, _ = w.Write([]byte(idleAfterRestart))
			}))
			defer server.Close()
			orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(30*time.Second))
			orchestrator.apiClient.SetRunID("77")
			go orchestrator.monitorStatus(ctx)
			select {
			case <-orchestrator.CompletionCh():
				t.Fatalf("a stop on the bound poll became a failure: %v", orchestrator.CompletionError())
			case <-time.After(200 * time.Millisecond):
			}
			if failed := recorder.failedStatus(); failed != nil {
				t.Fatalf("a FAILED update was recorded on a stop: %+v", failed)
			}
		})
	}
}

func TestMonitorStatusIdleAfterAnOwnedRunStillAnsweringIsNotLostInCompatibilityMode(t *testing.T) {
	server := restartedEngineServer(t, "77", 0, idleAfterRestart)
	defer server.Close()
	orchestrator, _ := newUnavailableTestOrchestrator(server.URL, newSteppingClock(30*time.Second))
	orchestrator.apiClient.setCompatibilityRunID("")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go orchestrator.monitorStatus(ctx)
	select {
	case <-orchestrator.CompletionCh():
		t.Fatalf("compatibility mode gave up on an IDLE status: %v", orchestrator.CompletionError())
	case <-time.After(300 * time.Millisecond):
	}
}

func TestMultiHostEndsWhenTheEntryNoLongerReportsTheOwnedRun(t *testing.T) {
	server := restartedEngineServer(t, "41", 3, idleAfterRestart)
	defer server.Close()
	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("multi-host polling did not end after the entry lost the owned run")
	}
	if err := wrapper.CompletionError(); err == nil || !strings.Contains(err.Error(), "the entry engine no longer reports run 41") {
		t.Fatalf("completion error = %v", err)
	}
	if failed := recorder.failedStatus(); failed == nil {
		t.Fatalf("no FAILED status forwarded: %+v", recorder.statuses)
	}
}

func TestMultiHostIdleFromTheStartGivesUpOnlyAtTheBoundDespiteEntryMetrics(t *testing.T) {
	server := restartedEngineServer(t, "41", 0, idleAfterRestart)
	defer server.Close()
	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(30*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	requireUnavailableGiveUp(t, ctx, wrapper.CompletionCh(), wrapper.CompletionError, recorder, entryUnavailableMessage)
}

func TestMultiHostIdleMetricsWithAFailedStatusDoNotResetTheClock(t *testing.T) {
	// The entry's /status fails, and its metrics answer with only an idle row with no run ID.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		step := newTestStep()
		step.RunID = ""
		step.StepID = ""
		_, _ = w.Write([]byte(marshalSteps(t, []JSONMetricsStep{step})))
	}))
	defer server.Close()
	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(30*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	requireUnavailableGiveUp(t, ctx, wrapper.CompletionCh(), wrapper.CompletionError, recorder, entryUnavailableMessage)
}

func TestMultiHostSessionManagedLeavesTheLossToTheTracker(t *testing.T) {
	server := restartedEngineServer(t, "41", 3, idleAfterRestart)
	defer server.Close()
	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(30*time.Second))
	wrapper.sessionManaged = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
		t.Fatalf("session-managed polling ended the run: %v", wrapper.CompletionError())
	case <-time.After(100 * time.Millisecond):
	}
}

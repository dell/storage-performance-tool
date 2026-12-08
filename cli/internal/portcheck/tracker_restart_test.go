package portcheck

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// restartedEngineMux answers /status with RUNNING for the owned run for ownedCalls polls, then with
// the given status. Step files answer as stable leftovers once the engine has restarted, and the
// metrics endpoint carries only a row with no run ID, as a fresh JVM does.
func restartedEngineMux(t *testing.T, ownedRunID int64, ownedCalls int32, afterRestart map[string]any, stepIDs ...string) *http.ServeMux {
	t.Helper()
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		if statusCalls.Add(1) <= ownedCalls {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "RUNNING", "run_id": ownedRunID, "step_id": "none"})
			return
		}
		_ = json.NewEncoder(w).Encode(afterRestart)
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"run_id": "", "step_id": "", "timestamp": 1000}})
	})
	for _, id := range stepIDs {
		mux.HandleFunc("/logs/"+id+"/metrics.FileTotal", func(w http.ResponseWriter, _ *http.Request) {
			if statusCalls.Load() <= ownedCalls {
				http.NotFound(w, nil)
				return
			}
			w.Header().Set("Content-Length", "64")
			w.Header().Set("Last-Modified", "Sat, 01 Aug 2026 12:00:00 GMT")
			w.WriteHeader(http.StatusOK)
		})
	}
	return mux
}

func TestRunTrackerOwnedRunThenIdleIsLostNotCompletion(t *testing.T) {
	const ownedRunID = int64(17)
	for _, requireTerminal := range []bool{false, true} {
		for _, observed := range []map[string]any{
			{"state": "IDLE"},
			{"state": "IDLE", "run_id": 99},
		} {
			server := httptest.NewServer(restartedEngineMux(t, ownedRunID, 3, observed, "current-step"))
			tracker := NewRunTracker(server.URL)
			tracker.ExpectedRunID = ownedRunID
			tracker.PollInterval = 2 * time.Millisecond
			tracker.StableConfirmations = 2
			tracker.RequireTerminalState = requireTerminal
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := tracker.WaitForCompletion(ctx, []string{"current-step"})
			cancel()
			server.Close()
			var lost *OwnedRunLostError
			if !errors.As(err, &lost) || lost.ExpectedRunID != ownedRunID || lost.State != "IDLE" {
				t.Fatalf("requireTerminal=%v observed=%v: WaitForCompletion() error = %v, want OwnedRunLostError",
					requireTerminal, observed, err)
			}
			if observed["run_id"] != nil && (lost.ObservedRunID != 99 || !strings.Contains(err.Error(), "with run 99")) {
				t.Fatalf("requireTerminal=%v: WaitForCompletion() error = %v, want the observed run 99 named", requireTerminal, err)
			}
		}
	}
}

func TestRunTrackerIdleFromTheFirstPollEndsAtTheBoundWithTheLossCause(t *testing.T) {
	// One step with a stable leftover file: it must not complete the run, and the bound ends it.
	server := httptest.NewServer(restartedEngineMux(t, 17, 0, map[string]any{"state": "IDLE"}, "only-step"))
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = 30 * time.Millisecond
	tracker.StartupTimeout = time.Minute
	tracker.StableConfirmations = 2
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"only-step"})
	var lost *OwnedRunLostError
	if err == nil || !errors.As(err, &lost) || lost.ExpectedRunID != 17 {
		t.Fatalf("WaitForCompletion() error = %v, want the bound wrapping OwnedRunLostError", err)
	}
}

func TestRunTrackerIdleFromTheFirstPollWithTwoStepsEndsInsteadOfHanging(t *testing.T) {
	// The second step has no file, so allDone can never hold: only the bound ends the run.
	mux := restartedEngineMux(t, 17, 0, map[string]any{"state": "IDLE"}, "step-1")
	server := httptest.NewServer(mux)
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = 30 * time.Millisecond
	tracker.StartupTimeout = time.Minute
	tracker.StableConfirmations = 2
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"step-1", "step-2"})
	var lost *OwnedRunLostError
	if err == nil || !errors.As(err, &lost) {
		t.Fatalf("WaitForCompletion() error = %v, want the bound wrapping OwnedRunLostError", err)
	}
}

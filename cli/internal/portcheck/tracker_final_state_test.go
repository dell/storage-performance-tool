package portcheck

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A distributed entry writes the totals row and then collects the nodes' files, so with
// RequireTerminalState a stable totals file does not complete the run while /status says RUNNING.
func TestRunTrackerTerminalRequiredWaitsPastAStableTotalsFileForCompleted(t *testing.T) {
	const expectedRunID = int64(17)
	const runningPolls = 10
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		state := "RUNNING"
		if statusCalls.Add(1) > runningPolls {
			state = "COMPLETED"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"state": state, "run_id": expectedRunID, "step_id": "current-step",
		})
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{})
	})
	mux.HandleFunc("/logs/current-step/metrics.FileTotal", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			http.Error(w, "HEAD required", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Length", "64")
		w.Header().Set("Last-Modified", "Sat, 01 Aug 2026 12:00:00 GMT")
		w.WriteHeader(http.StatusOK)
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	for _, requireTerminal := range []bool{false, true} {
		statusCalls.Store(0)
		tracker := NewRunTracker(server.URL)
		tracker.ExpectedRunID = expectedRunID
		tracker.PollInterval = 2 * time.Millisecond
		tracker.StartupTimeout = time.Second
		tracker.StableConfirmations = 2
		tracker.RequireTerminalState = requireTerminal
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		result, err := tracker.WaitForCompletion(ctx, []string{"current-step"})
		cancel()
		if err != nil {
			t.Fatalf("requireTerminal=%t: WaitForCompletion() error = %v", requireTerminal, err)
		}
		calls := statusCalls.Load()
		if !requireTerminal && calls > runningPolls {
			t.Fatalf("the control waited %d status polls; the stable totals file should end it while RUNNING", calls)
		}
		if requireTerminal && (calls <= runningPolls || result.FinalState != "COMPLETED") {
			t.Fatalf("completed after %d status polls with final state %q, want COMPLETED after %d RUNNING polls",
				calls, result.FinalState, runningPolls)
		}
	}
}

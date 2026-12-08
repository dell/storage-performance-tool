package portcheck

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A leftover file under a pre-ownership IDLE must not complete the run once /status stops answering.
func TestRunTrackerLeftoverFileUnderPreOwnedIdleEndsAtTheBoundNotNil(t *testing.T) {
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		if statusCalls.Add(1) <= 4 {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE"})
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"run_id": "", "step_id": "", "timestamp": 1000}})
	})
	mux.HandleFunc("/logs/only-step/metrics.FileTotal", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "64")
		w.Header().Set("Last-Modified", "Sat, 01 Aug 2026 12:00:00 GMT")
		w.WriteHeader(http.StatusOK)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	for _, requireTerminal := range []bool{false, true} {
		statusCalls.Store(0)
		tracker := NewRunTracker(server.URL)
		tracker.ExpectedRunID = 17
		tracker.PollInterval = 2 * time.Millisecond
		tracker.UnavailableTimeout = 30 * time.Millisecond
		tracker.StartupTimeout = time.Minute
		tracker.StableConfirmations = 2
		tracker.RequireTerminalState = requireTerminal
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := tracker.WaitForCompletion(ctx, []string{"only-step"})
		cancel()
		var lost *OwnedRunLostError
		if err == nil || !errors.As(err, &lost) || lost.ExpectedRunID != 17 {
			t.Fatalf("requireTerminal=%v: WaitForCompletion() error = %v, want the bound wrapping OwnedRunLostError", requireTerminal, err)
		}
	}
}

// A retained COMPLETED for run 16 before the owned run must not leave a stale loss cause once the owned run is seen.
func TestRunTrackerStaleLostBeforeSeenIsClearedOnceTheOwnedRunIsSeen(t *testing.T) {
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		switch n := statusCalls.Add(1); {
		case n == 1:
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "COMPLETED", "run_id": 16, "step_id": "retained"})
		case n <= 3:
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "RUNNING", "run_id": 17, "step_id": "current"})
		default:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	for _, requireTerminal := range []bool{false, true} {
		statusCalls.Store(0)
		tracker := NewRunTracker(server.URL)
		tracker.ExpectedRunID = 17
		tracker.PollInterval = 2 * time.Millisecond
		tracker.UnavailableTimeout = 30 * time.Millisecond
		tracker.StartupTimeout = time.Minute
		tracker.RequireTerminalState = requireTerminal
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := tracker.WaitForCompletion(ctx, []string{"current-step"})
		cancel()
		var lost *OwnedRunLostError
		if errors.As(err, &lost) {
			t.Fatalf("requireTerminal=%v: WaitForCompletion() error = %v, want no stale OwnedRunLostError once run 17 was seen", requireTerminal, err)
		}
	}
}

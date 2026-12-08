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

// Pins that the terminal-mode bound still ends the wait under owned metrics while a pre-owned mismatch is pending.
func TestRunTrackerOwnedMetricsUnderPendingMismatchDoNotResetTheBound(t *testing.T) {
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		if statusCalls.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE", "run_id": 16})
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"run_id": "17", "step_id": "current", "timestamp": 1000}})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = 30 * time.Millisecond
	tracker.StartupTimeout = time.Minute
	tracker.RequireTerminalState = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"current"})
	if err == nil || ctx.Err() != nil {
		t.Fatalf("WaitForCompletion() error = %v (ctx %v), want the bound to end the wait", err, ctx.Err())
	}
}

// Owned-run metrics in non-terminal mode mark the run seen, which clears the pre-owned loss cause.
func TestRunTrackerOwnedMetricsMarkTheRunSeenInCompatibilityMode(t *testing.T) {
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		if statusCalls.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE", "run_id": 16})
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"run_id": "17", "step_id": "current", "timestamp": 1000}})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = 30 * time.Millisecond
	tracker.StartupTimeout = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"current"})
	var lost *OwnedRunLostError
	if errors.As(err, &lost) {
		t.Fatalf("WaitForCompletion() error = %v, want no pre-owned loss cause once owned metrics show run 17", err)
	}
}

// A pre-owned mismatch with a leftover step file must not mark the step file as active run evidence.
func TestRunTrackerPendingMismatchDoesNotCountLeftoverFilesAsActivity(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE", "run_id": 16})
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{})
	})
	mux.HandleFunc("/logs/only-step/metrics.FileTotal", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "64")
		w.Header().Set("Last-Modified", "Sat, 01 Aug 2026 12:00:00 GMT")
		w.WriteHeader(http.StatusOK)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = time.Minute
	tracker.StartupTimeout = 30 * time.Millisecond
	tracker.StableConfirmations = 2
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"only-step"})
	if err == nil || !strings.Contains(err.Error(), "observed no run activity") {
		t.Fatalf("WaitForCompletion() error = %v, want the startup bound because the leftover file is not run activity", err)
	}
}

// Foreign metrics rows are not availability for the expected run while /status is down.
func TestRunTrackerForeignMetricsDoNotResetTheBound(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"run_id": "16", "step_id": "retained", "timestamp": 1000}})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = 30 * time.Millisecond
	tracker.StartupTimeout = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"current"})
	if err == nil || ctx.Err() != nil {
		t.Fatalf("WaitForCompletion() error = %v (ctx %v), want the bound to end the wait", err, ctx.Err())
	}
}

// IDLE that names the expected run is not reported as the run being lost.
func TestRunTrackerIdleNamingTheExpectedRunIsNotLost(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE", "run_id": 17})
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{})
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	for _, requireTerminal := range []bool{false, true} {
		tracker := NewRunTracker(server.URL)
		tracker.ExpectedRunID = 17
		tracker.PollInterval = 2 * time.Millisecond
		tracker.UnavailableTimeout = 30 * time.Millisecond
		tracker.StartupTimeout = 30 * time.Millisecond
		tracker.RequireTerminalState = requireTerminal
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := tracker.WaitForCompletion(ctx, []string{"current"})
		cancel()
		var lost *OwnedRunLostError
		if errors.As(err, &lost) {
			t.Fatalf("requireTerminal=%v: WaitForCompletion() error = %v, want IDLE naming run 17 not reported as lost", requireTerminal, err)
		}
	}
}

// A step file that answers HEAD without content is availability, but not run evidence, under a pending mismatch.
func TestRunTrackerProbeUnderPendingMismatchDoesNotResetTheBound(t *testing.T) {
	var statusCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		if statusCalls.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE", "run_id": 16})
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{})
	})
	mux.HandleFunc("/logs/only-step/metrics.FileTotal", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	tracker := NewRunTracker(server.URL)
	tracker.ExpectedRunID = 17
	tracker.PollInterval = 2 * time.Millisecond
	tracker.UnavailableTimeout = 30 * time.Millisecond
	tracker.StartupTimeout = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := tracker.WaitForCompletion(ctx, []string{"only-step"})
	var lost *OwnedRunLostError
	if err == nil || ctx.Err() != nil || !errors.As(err, &lost) {
		t.Fatalf("WaitForCompletion() error = %v (ctx %v), want the bound to end the wait with the pre-owned loss", err, ctx.Err())
	}
}

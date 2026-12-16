/*
Copyright © 2026 Dell Technologies
*/

package headless

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/tui"
)

// cancelOnCleanupManager cancels the run context as the runner removes the
// container, the way a signal arriving during the runner's own stop does.
type cancelOnCleanupManager struct {
	*tui.MockDockerManager
	cancel context.CancelFunc
}

func (m *cancelOnCleanupManager) Cleanup() error {
	m.cancel()
	return m.MockDockerManager.Cleanup()
}

// startCompletedFakeEngine serves an engine API whose run has completed and
// returns its port.
func startCompletedFakeEngine(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"ready":true,"status":"ready","scope":"node","role":"entry","node_id":"node-0"}`))
	})
	mux.HandleFunc("/run", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"runId":"test-run-001"}`))
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"state":"COMPLETED","message":"all steps done"}`))
	})
	mux.HandleFunc("/metrics/json", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("/shutdown", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "already stopped", http.StatusServiceUnavailable)
	})
	server := httptest.NewUnstartedServer(mux)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
}

func TestLocalHeadlessInterruptBeforeCompletionReturnsCancellation(t *testing.T) {
	runner, err := NewHeadlessRunner(tui.NewMockDockerManager(), HeadlessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runner.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err = runner.runBenchmark(ctx, "", func(context.Context, *tui.TestOrchestrator) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("runBenchmark() error = %v, want the interruption", err)
	}
}

func TestLocalHeadlessInterruptAfterCompletionReturnsNil(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := &cancelOnCleanupManager{MockDockerManager: tui.NewMockDockerManager(), cancel: cancel}
	runner, err := NewHeadlessRunner(manager, HeadlessOptions{APIPort: startCompletedFakeEngine(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runner.Close() }()

	done := make(chan error, 1)
	go func() {
		done <- runner.runBenchmark(ctx, "", func(launchCtx context.Context, orchestrator *tui.TestOrchestrator) error {
			return orchestrator.StartTestWithContent(launchCtx, "test-image",
				scenario.Params{WorkloadType: "mock", Threads: 1}, []byte(`Load.config({}).start().await();`), nil)
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runBenchmark() error = %v, want nil for a signal after the run completed", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runBenchmark() did not return after the run completed")
	}
	if ctx.Err() == nil {
		t.Fatal("the test did not cancel the run context during the runner's stop")
	}
}

func TestLocalHeadlessAutoTerminate(t *testing.T) {
	for _, tc := range []struct {
		name            string
		signalDuringOwn bool
	}{
		{name: "plain auto-terminate stays an auto-terminate"},
		{name: "a signal during the auto-terminate stop interrupts", signalDuringOwn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var manager tui.DockerInterface = tui.NewMockDockerManager()
			if tc.signalDuringOwn {
				manager = &cancelOnCleanupManager{MockDockerManager: tui.NewMockDockerManager(), cancel: cancel}
			}
			runner, err := NewHeadlessRunner(manager, HeadlessOptions{AutoTerminateSeconds: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = runner.Close() }()

			err = runner.runBenchmark(ctx, "", func(context.Context, *tui.TestOrchestrator) error { return nil })
			autoTerminated, _ := AutoTerminateState(err)
			if tc.signalDuringOwn {
				if autoTerminated || !errors.Is(err, context.Canceled) {
					t.Fatalf("runBenchmark() error = %v, want the interruption, not an auto-terminate", err)
				}
				return
			}
			if !autoTerminated {
				t.Fatalf("runBenchmark() error = %v, want an auto-terminate", err)
			}
		})
	}
}

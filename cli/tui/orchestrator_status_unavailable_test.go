package tui

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/hostparse"
)

const engineUnavailableMessage = "the engine stopped answering for 2m0s before the run finished"

// steppingClock advances by step on every reading, so a status loop polling every
// few milliseconds crosses the two-minute bound in a handful of ticks.
type steppingClock struct {
	mu   sync.Mutex
	now  time.Time
	step time.Duration
}

func newSteppingClock(step time.Duration) *steppingClock {
	return &steppingClock{now: time.Unix(1_000_000, 0), step: step}
}

func (c *steppingClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(c.step)
	return c.now
}

type statusRecorder struct {
	mu       sync.Mutex
	statuses []*TestStatus
	errors   []string
}

func (r *statusRecorder) onStatus(status *TestStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statuses = append(r.statuses, status)
}

func (r *statusRecorder) onError(message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, message)
}

func (r *statusRecorder) failedStatus() *TestStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, status := range r.statuses {
		if status != nil && status.State == constants.StateFailed {
			return status
		}
	}
	return nil
}

func newUnavailableTestOrchestrator(baseURL string, clock *steppingClock) (*TestOrchestrator, *statusRecorder) {
	orchestrator := NewTestOrchestrator(nil, constants.SptAPIPort, "")
	orchestrator.apiClient = NewSptAPIClient(baseURL)
	orchestrator.apiClient.httpClient.Timeout = 200 * time.Millisecond
	orchestrator.statusInterval = 2 * time.Millisecond
	orchestrator.now = clock.Now
	recorder := &statusRecorder{}
	orchestrator.SetCallbacks(recorder.onStatus, nil, nil, recorder.onError)
	return orchestrator, recorder
}

func closedServerURL() string {
	server := httptest.NewServer(http.NotFoundHandler())
	url := server.URL
	server.Close()
	return url
}

func requireUnavailableGiveUp(t *testing.T, ctx context.Context, completion <-chan struct{}, completionErr func() error,
	recorder *statusRecorder, want string) {
	t.Helper()
	select {
	case <-completion:
	case <-ctx.Done():
		t.Fatal("status polling did not give up after the engine stopped answering")
	}
	err := completionErr()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("completion error = %v, want %q", err, want)
	}
	failed := recorder.failedStatus()
	if failed == nil || !strings.Contains(failed.Message, want) {
		t.Fatalf("status callbacks = %+v, want FAILED with %q", recorder.statuses, want)
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if len(recorder.errors) != 1 || !strings.Contains(recorder.errors[0], "Test FAILED: "+want) {
		t.Fatalf("error callbacks = %q, want one Test FAILED line", recorder.errors)
	}
}

func TestMonitorStatusGivesUpWhenEngineStopsAnswering(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer hung.Close()

	for _, tc := range []struct {
		name    string
		baseURL string
	}{
		{name: "connection refused", baseURL: closedServerURL()},
		{name: "hung status call", baseURL: hung.URL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orchestrator, recorder := newUnavailableTestOrchestrator(tc.baseURL, newSteppingClock(30*time.Second))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			go orchestrator.monitorStatus(ctx)
			requireUnavailableGiveUp(t, ctx, orchestrator.CompletionCh(), orchestrator.CompletionError,
				recorder, engineUnavailableMessage)
		})
	}
}

func TestMonitorStatusGivesUpOnStatusFailuresWhileMetricsAnswer(t *testing.T) {
	var metricsRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
		case constants.SptMetricsEndpoint:
			metricsRequests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(marshalSteps(t, []JSONMetricsStep{newTestStep()})))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(10*time.Second))
	orchestrator.metricsBackoffCfg.Base = 2 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go orchestrator.monitorMetrics(ctx)
	go orchestrator.monitorStatus(ctx)
	requireUnavailableGiveUp(t, ctx, orchestrator.CompletionCh(), orchestrator.CompletionError,
		recorder, engineUnavailableMessage+": unexpected status code: 503")
	if metricsRequests.Load() == 0 {
		t.Fatal("metrics were never polled, so the test did not exercise metrics answering")
	}
}

func TestMonitorStatusSuccessResetsTheUnavailableClock(t *testing.T) {
	// Five failed polls span less than the bound; one success between streaks
	// must reset the clock, or the streaks add up past it.
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.NotFound(w, r)
			return
		}
		if requests.Add(1)%6 != 0 {
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"state":"RUNNING"}`))
	}))
	defer server.Close()

	orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(10*time.Second))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		orchestrator.monitorStatus(ctx)
	}()
	deadline := time.After(10 * time.Second)
	for requests.Load() < 60 {
		select {
		case <-orchestrator.CompletionCh():
			cancel()
			t.Fatalf("a run that kept answering between short outages gave up: %v", orchestrator.CompletionError())
		case <-deadline:
			cancel()
			t.Fatal("timed out waiting for status polls")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	<-done
	if err := orchestrator.CompletionError(); err != nil {
		t.Fatalf("completion error = %v, want none", err)
	}
	if recorder.failedStatus() != nil {
		t.Fatalf("status callbacks = %+v, want no FAILED", recorder.statuses)
	}
}

func TestMonitorStatusSessionManagedNeverGivesUp(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "status unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(time.Hour))
	orchestrator.sessionManaged = true
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		orchestrator.monitorStatus(ctx)
	}()
	deadline := time.After(10 * time.Second)
	for requests.Load() < 20 {
		select {
		case <-orchestrator.CompletionCh():
			t.Fatal("a session-managed run gave up; the auto-results tracker owns engine loss there")
		case <-deadline:
			t.Fatal("timed out waiting for status polls")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	<-done
	if err := orchestrator.CompletionError(); err != nil || recorder.failedStatus() != nil {
		t.Fatalf("session-managed run recorded a failure: err=%v statuses=%+v", err, recorder.statuses)
	}
}

func TestMonitorStatusStopDuringOutageRecordsNoFailure(t *testing.T) {
	for _, stop := range []string{"context cancelled", "stop requested"} {
		t.Run(stop, func(t *testing.T) {
			inFlight := make(chan struct{}, 1)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case inFlight <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-r.Context().Done():
				}
				http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			}))
			defer server.Close()

			// Every failure crosses the bound at once, so only the stop check keeps
			// the failed poll from being recorded.
			orchestrator, recorder := newUnavailableTestOrchestrator(server.URL, newSteppingClock(time.Hour))
			orchestrator.apiClient.httpClient.Timeout = 10 * time.Second
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				orchestrator.monitorStatus(ctx)
			}()
			select {
			case <-inFlight:
			case <-time.After(10 * time.Second):
				t.Fatal("status poll did not start")
			}
			if stop == "context cancelled" {
				cancel()
			} else {
				orchestrator.stopOnce.Do(func() { close(orchestrator.stopCh) })
				close(release)
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("status polling did not end after the stop")
			}
			if err := orchestrator.CompletionError(); err != nil || recorder.failedStatus() != nil {
				t.Fatalf("stop recorded an engine-loss failure: err=%v statuses=%+v", err, recorder.statuses)
			}
			select {
			case <-orchestrator.CompletionCh():
				t.Fatal("stop signaled completion")
			default:
			}
		})
	}
}

func TestStopTestSkipsShutdownGraceAfterFailedShutdown(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/shutdown" {
			http.Error(w, "frozen", http.StatusServiceUnavailable)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	manager := NewMockDockerManager()
	manager.SetContainerID("container-1")
	orchestrator := NewTestOrchestrator(manager, constants.SptAPIPort, "")
	orchestrator.apiClient = NewSptAPIClient(server.URL)
	if err := orchestrator.StopTest(); err != nil {
		t.Fatalf("StopTest() error = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) == 0 || paths[len(paths)-1] != "/shutdown" {
		t.Fatalf("requests = %q, want nothing after the failed /shutdown", paths)
	}
	if manager.GetCleanupCallCount() != 1 {
		t.Fatalf("cleanup calls = %d, want 1", manager.GetCleanupCallCount())
	}
}

func newUnavailableMultiHostOrchestrator(t *testing.T, entryURL string, clock *steppingClock, extraHosts ...string) (
	*MultiHostOrchestrator, *MultiHostTestOrchestrator, *statusRecorder) {
	t.Helper()
	infos := []*hostparse.HostInfo{{Original: "entry", Host: "entry"}}
	for _, host := range extraHosts {
		infos = append(infos, &hostparse.HostInfo{Original: host, Host: host})
	}
	orchestrator := NewMultiHostOrchestrator(infos, len(infos))
	for _, host := range orchestrator.hosts {
		host.SetStatus(HostStatusRunning)
	}
	orchestrator.hosts[0].APIClient = NewSptAPIClient(entryURL)
	orchestrator.hosts[0].APIClient.httpClient.Timeout = 200 * time.Millisecond
	orchestrator.hosts[0].APIClient.SetRunID("41")
	wrapper := NewMultiHostTestOrchestrator(orchestrator)
	wrapper.pollInterval = 2 * time.Millisecond
	wrapper.now = clock.Now
	recorder := &statusRecorder{}
	wrapper.SetCallbacks(recorder.onStatus, nil, nil, recorder.onError)
	return orchestrator, wrapper, recorder
}

const entryUnavailableMessage = "the entry engine stopped answering for 2m0s before the run finished"

func TestMultiHostMetricsPollingGivesUpWhenEntryLost(t *testing.T) {
	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, closedServerURL(), newSteppingClock(30*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	requireUnavailableGiveUp(t, ctx, wrapper.CompletionCh(), wrapper.CompletionError, recorder, entryUnavailableMessage)
}

func TestMultiHostMetricsPollingAttachedWorkerEntryLossLeavesWorkerUntouched(t *testing.T) {
	var workerRequests atomic.Int32
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(marshalSteps(t, []JSONMetricsStep{newTestStep()})))
	}))
	defer worker.Close()

	orchestrator, wrapper, recorder := newUnavailableMultiHostOrchestrator(
		t, closedServerURL(), newSteppingClock(30*time.Second), "worker")
	orchestrator.SetAttachExistingWorkers(true)
	entryManager := NewMockDockerManager()
	entryManager.SetContainerID("entry-container")
	orchestrator.hosts[0].DockerManager = entryManager
	orchestrator.hosts[0].ContainerID = "entry-container"
	orchestrator.hosts[0].SetManaged(true)
	workerManager := NewMockDockerManager()
	workerManager.SetContainerID("worker-container")
	orchestrator.hosts[1].DockerManager = workerManager
	orchestrator.hosts[1].ContainerID = "worker-container"
	orchestrator.hosts[1].SetManaged(false)
	orchestrator.hosts[1].APIClient = NewSptAPIClient(worker.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	requireUnavailableGiveUp(t, ctx, wrapper.CompletionCh(), wrapper.CompletionError, recorder, entryUnavailableMessage)
	wrapper.StopMetricsPolling()
	if workerRequests.Load() == 0 {
		t.Fatal("the attached worker was never polled")
	}

	before := workerRequests.Load()
	if err := orchestrator.StopAllContainers(context.Background()); err != nil {
		t.Fatalf("StopAllContainers() error = %v", err)
	}
	if workerManager.GetCleanupCallCount() != 0 || orchestrator.hosts[1].ContainerID != "worker-container" {
		t.Fatalf("the unmanaged attached worker was touched: cleanups=%d id=%q",
			workerManager.GetCleanupCallCount(), orchestrator.hosts[1].ContainerID)
	}
	if got := workerRequests.Load(); got != before {
		t.Fatalf("cleanup sent %d requests to the unmanaged worker, want none", got-before)
	}
	if entryManager.GetCleanupCallCount() != 1 {
		t.Fatalf("entry cleanup calls = %d, want 1", entryManager.GetCleanupCallCount())
	}
}

func TestMultiHostMetricsPollingEntryMetricsResetTheUnavailableClock(t *testing.T) {
	var statusRequests, metricsRequests atomic.Int32
	step := newTestStep()
	step.RunID = "41"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			statusRequests.Add(1)
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		metricsRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(marshalSteps(t, []JSONMetricsStep{step})))
	}))
	defer server.Close()

	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	deadline := time.After(10 * time.Second)
	for statusRequests.Load() < 20 {
		select {
		case <-wrapper.CompletionCh():
			t.Fatalf("entry metrics answered but the run gave up: %v", wrapper.CompletionError())
		case <-deadline:
			t.Fatal("timed out waiting for entry polls")
		case <-time.After(time.Millisecond):
		}
	}
	wrapper.StopMetricsPolling()
	if err := wrapper.CompletionError(); err != nil || recorder.failedStatus() != nil {
		t.Fatalf("entry metrics answering recorded a failure: err=%v", err)
	}
	statuses, metrics := statusRequests.Load(), metricsRequests.Load()
	if statuses > metrics+1 {
		t.Fatalf("status calls = %d for %d metrics polls, want one status call per tick", statuses, metrics)
	}
}

func TestMultiHostMetricsPollingMakesOneEntryStatusCallPerTick(t *testing.T) {
	var statusRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			statusRequests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":41}`))
			return
		}
		http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Second))
	wrapper.pollInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := time.Now()
	wrapper.StartMetricsPolling(ctx)
	time.Sleep(300 * time.Millisecond)
	wrapper.StopMetricsPolling()
	elapsed := time.Since(started)
	maxTicks := int32(elapsed/wrapper.pollInterval) + 1
	if got := statusRequests.Load(); got == 0 || got > maxTicks {
		t.Fatalf("status calls = %d in %d ticks, want at most one per tick", got, maxTicks)
	}
}

func TestMultiHostMetricsPollingEntryFailedKeepsItsMessage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"state":"FAILED","run_id":41,"message":"engine cause"}`))
			return
		}
		http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	// A run that waits for the entry's COMPLETED fails on FAILED the same way.
	for _, requireTerminal := range []bool{false, true} {
		t.Run(fmt.Sprintf("requireTerminal=%t", requireTerminal), func(t *testing.T) {
			_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Hour))
			wrapper.requireTerminal = requireTerminal
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			wrapper.StartMetricsPolling(ctx)
			defer wrapper.StopMetricsPolling()
			select {
			case <-wrapper.CompletionCh():
			case <-ctx.Done():
				t.Fatal("entry FAILED did not complete the run")
			}
			err := wrapper.CompletionError()
			if err == nil || !strings.Contains(err.Error(), "engine cause") || strings.Contains(err.Error(), "stopped answering") {
				t.Fatalf("completion error = %v, want the entry engine's own cause", err)
			}
		})
	}
}

func TestMultiHostMetricsPollingSessionManagedNeverGivesUp(t *testing.T) {
	var statusRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			statusRequests.Add(1)
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Hour))
	wrapper.sessionManaged = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	deadline := time.After(10 * time.Second)
	for statusRequests.Load() < 20 {
		select {
		case <-wrapper.CompletionCh():
			t.Fatal("a session-managed distributed run gave up on entry loss")
		case <-deadline:
			t.Fatal("timed out waiting for entry polls")
		case <-time.After(time.Millisecond):
		}
	}
	wrapper.StopMetricsPolling()
	if err := wrapper.CompletionError(); err != nil || recorder.failedStatus() != nil {
		t.Fatalf("session-managed run recorded a failure: err=%v", err)
	}
}

func TestMultiHostMetricsPollingStopDuringOutageRecordsNoFailure(t *testing.T) {
	inFlight := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		select {
		case inFlight <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Hour))
	wrapper.multiHost.hosts[0].APIClient.httpClient.Timeout = 10 * time.Second
	wrapper.StartMetricsPolling(context.Background())
	select {
	case <-inFlight:
	case <-time.After(10 * time.Second):
		t.Fatal("entry status poll did not start")
	}
	wrapper.StopMetricsPolling()
	time.Sleep(50 * time.Millisecond)
	if err := wrapper.CompletionError(); err != nil || recorder.failedStatus() != nil {
		t.Fatalf("stopping the polling recorded an engine-loss failure: err=%v", err)
	}
}

func TestStopAllContainersSkipsLingerAfterFailedShutdown(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/shutdown" {
			http.Error(w, "frozen", http.StatusServiceUnavailable)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	orchestrator := NewMultiHostOrchestrator([]*hostparse.HostInfo{{Host: "host1", Original: "host1"}}, 1)
	host := orchestrator.hosts[0]
	manager := NewMockDockerManager()
	manager.SetContainerID("container-1")
	host.DockerManager = manager
	host.ContainerID = "container-1"
	host.SetStatus(HostStatusRunning)
	host.SetManaged(true)
	host.APIClient = NewSptAPIClient(server.URL)

	started := time.Now()
	if err := orchestrator.StopAllContainers(context.Background()); err != nil {
		t.Fatalf("StopAllContainers() error = %v", err)
	}
	if elapsed := time.Since(started); elapsed >= constants.ContainerShutdownGrace {
		t.Fatalf("StopAllContainers took %s after a failed shutdown, want less than the %s grace",
			elapsed, constants.ContainerShutdownGrace)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) == 0 || paths[len(paths)-1] != "/shutdown" {
		t.Fatalf("requests = %q, want nothing after the failed /shutdown", paths)
	}
	if manager.GetCleanupCallCount() != 1 || host.IsManaged() {
		t.Fatalf("container was not removed: cleanups=%d managed=%t", manager.GetCleanupCallCount(), host.IsManaged())
	}
}

package tui

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/runcontrol"
)

func (r *statusRecorder) lastStatus() *TestStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.statuses) == 0 {
		return nil
	}
	return r.statuses[len(r.statuses)-1]
}

func TestMonitorStatusExternalStopBeforeAnyMetricsReportsTheStop(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"state":"STOPPED","run_id":77}`))
		case constants.SptMetricsEndpoint, constants.SptFleetMetricsEndpoint:
			_, _ = w.Write([]byte(`[]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	orchestrator := NewTestOrchestrator(nil, constants.SptAPIPort, "")
	orchestrator.apiClient = NewSptAPIClient(server.URL)
	orchestrator.apiClient.SetRunID("77")
	orchestrator.statusInterval = 2 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go orchestrator.monitorStatus(ctx)

	select {
	case <-orchestrator.CompletionCh():
	case <-ctx.Done():
		t.Fatal("an external stop before any metrics did not end the run")
	}
	err := orchestrator.CompletionError()
	if !errors.Is(err, errExternalStop) || strings.Contains(err.Error(), "metrics") {
		t.Fatalf("completion error = %v, want the external stop, not a metrics capture failure", err)
	}
}

func TestMonitorStatusStoppedAfterOwnStopRecordsNoFailure(t *testing.T) {
	inFlight := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/status" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		select {
		case inFlight <- struct{}{}:
		default:
		}
		<-release
		// The engine reports STOPPED for this CLI's own /shutdown too.
		_, _ = w.Write([]byte(`{"state":"STOPPED","run_id":77}`))
	}))
	defer server.Close()

	orchestrator := NewTestOrchestrator(nil, constants.SptAPIPort, "")
	orchestrator.apiClient = NewSptAPIClient(server.URL)
	orchestrator.apiClient.SetRunID("77")
	orchestrator.statusInterval = 2 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		orchestrator.monitorStatus(ctx)
	}()
	select {
	case <-inFlight:
	case <-time.After(5 * time.Second):
		t.Fatal("status poll did not start")
	}
	orchestrator.stopOnce.Do(func() { close(orchestrator.stopCh) })
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("status polling did not end after this CLI's stop")
	}
	if err := orchestrator.CompletionError(); err != nil {
		t.Fatalf("a STOPPED read after this CLI's own stop recorded %v", err)
	}
}

func completedStepPayload(t *testing.T, stepID string) string {
	t.Helper()
	step := newTestStep()
	step.RunID = "41"
	step.StepID = stepID
	step.TestState = constants.TestStateCompleted
	step.CompletionPercent = 100
	step.Unbounded = true
	step.Limit = &JSONMetricsLimit{Type: constants.LimitTypeNone}
	return marshalSteps(t, []JSONMetricsStep{step})
}

// newEntryStatusServer serves completed unbounded step metrics and the entry
// status that state returns for each status request (numbered from 1).
func newEntryStatusServer(t *testing.T, stepID string, state func(request int32) string) *httptest.Server {
	t.Helper()
	payload := completedStepPayload(t, stepID)
	var requests atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/status" {
			_, _ = w.Write([]byte(`{"state":"` + state(requests.Add(1)) + `","run_id":41,"step_id":"` + stepID + `"}`))
			return
		}
		_, _ = w.Write([]byte(payload))
	}))
}

func TestMultiHostMetricsPollingExternalStopOnUnboundedStepFails(t *testing.T) {
	server := newEntryStatusServer(t, "list-step", func(int32) string { return constants.StateStopped })
	defer server.Close()

	_, wrapper, recorder := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Second))
	wrapper.SetExpectedStepIDs([]string{"list-step"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("an external stop did not end the run")
	}
	if err := wrapper.CompletionError(); !errors.Is(err, errExternalStop) {
		t.Fatalf("completion error = %v, want the external stop", err)
	}
	if status := recorder.lastStatus(); status == nil || status.State != constants.StateStopped {
		t.Fatalf("status callbacks = %+v, want STOPPED forwarded", recorder.statuses)
	}
}

func TestMultiHostMetricsPollingStepTwoStopWithoutPlannedStepsFails(t *testing.T) {
	// Step 1 looks finished in metrics while the entry still runs; then the run
	// is stopped from outside in step 2.
	server := newEntryStatusServer(t, "step1", func(request int32) string {
		if request <= 5 {
			return constants.StateRunning
		}
		return constants.StateStopped
	})
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("the step-2 stop did not end the run")
	}
	if err := wrapper.CompletionError(); !errors.Is(err, errExternalStop) {
		t.Fatalf("completion error = %v, want the external stop, not step 1's completion", err)
	}
}

func TestMultiHostMetricsPollingCompletesWithoutPlannedStepsOnceTheEntryFinishes(t *testing.T) {
	server := newEntryStatusServer(t, "step1", func(request int32) string {
		if request <= 3 {
			return constants.StateRunning
		}
		return constants.StateCompleted
	})
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("a finished run without planned steps did not complete")
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("completion error = %v, want none", err)
	}
}

func TestMultiHostMetricsPollingStoppedSessionManagedRecordsNoFailure(t *testing.T) {
	server := newEntryStatusServer(t, "step1", func(int32) string { return constants.StateStopped })
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Second))
	wrapper.SetExpectedStepIDs([]string{"step1"})
	wrapper.sessionManaged = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("the session-managed run did not complete on its metrics")
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("a session-managed STOPPED recorded %v; the RunSession decides the outcome", err)
	}
}

func TestMultiHostMetricsPollingStoppedAfterPollingStoppedRecordsNoFailure(t *testing.T) {
	var stopped atomic.Bool
	inFlight := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/status" {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		if stopped.Load() {
			select {
			case inFlight <- struct{}{}:
			default:
			}
			<-release
			_, _ = w.Write([]byte(`{"state":"STOPPED","run_id":41}`))
			return
		}
		_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":41}`))
	}))
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Second))
	wrapper.multiHost.hosts[0].APIClient.httpClient.Timeout = 10 * time.Second
	wrapper.StartMetricsPolling(context.Background())
	// This CLI's own stop: polling stops before /shutdown, then the engine
	// reports STOPPED to a status call still in flight.
	stopped.Store(true)
	select {
	case <-inFlight:
	case <-time.After(5 * time.Second):
		t.Fatal("status poll did not start")
	}
	wrapper.StopMetricsPolling()
	close(release)
	time.Sleep(50 * time.Millisecond)
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("a STOPPED read after polling stopped recorded %v", err)
	}
	select {
	case <-wrapper.CompletionCh():
		t.Fatal("a STOPPED read after polling stopped completed the run")
	default:
	}
}

func TestMultiHostMetricsPollingTransientStatusErrorWhileEntryMetricsAnswerCompletes(t *testing.T) {
	payload := completedStepPayload(t, "step1")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	defer server.Close()

	_, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Hour))
	wrapper.SetExpectedStepIDs([]string{"step1"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wrapper.StartMetricsPolling(ctx)
	defer wrapper.StopMetricsPolling()
	select {
	case <-wrapper.CompletionCh():
	case <-ctx.Done():
		t.Fatal("a run whose entry metrics show completion did not complete during a status error")
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("completion error = %v, want none", err)
	}
}

func TestModelCtrlCMarksInterruptAndQDoesNot(t *testing.T) {
	model := InitialModel()
	updated, cmd := model.Update(tea.KeyMsg{Type: tea.KeyCtrlC})
	if !updated.(Model).interrupted || cmd == nil {
		t.Fatal("the Ctrl-C key did not mark the model interrupted and quit")
	}
	updated, cmd = model.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'q'}})
	if updated.(Model).interrupted || cmd == nil {
		t.Fatal("q must quit without marking an interrupt")
	}
}

func TestTUIInterruptErrorOnlyForCtrlCBeforeCompletion(t *testing.T) {
	interrupted := InitialModel()
	interrupted.interrupted = true
	quit := InitialModel()
	open := make(chan struct{})
	closed := make(chan struct{})
	close(closed)
	session := NewSessionLaunchHooks(runcontrol.NewSession(), nil)

	for _, tc := range []struct {
		name          string
		model         tea.Model
		hooks         LaunchHooks
		launchErr     error
		completionErr error
		completion    <-chan struct{}
		want          error
	}{
		{name: "Ctrl-C before completion", model: interrupted, completion: open, want: context.Canceled},
		{name: "Ctrl-C after completion", model: interrupted, completion: closed},
		{name: "q before completion", model: quit, completion: open},
		{name: "q after completion", model: quit, completion: closed},
		{name: "Ctrl-C with a RunSession", model: interrupted, hooks: session, completion: open},
		{name: "Ctrl-C after a recorded failure", model: interrupted, completionErr: errExternalStop, completion: open},
		{name: "Ctrl-C after a launch failure", model: interrupted, launchErr: errors.New("start failed"), completion: open},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tuiInterruptError(tc.model, tc.hooks, tc.launchErr, tc.completionErr, tc.completion)
			if !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
				t.Fatalf("tuiInterruptError() = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestHandleAPIStatusShowsStoppedInTheHeader(t *testing.T) {
	model := InitialModel()
	model.handleAPIStatus(apiStatusMsg(TestStatus{State: constants.StateStopped}))
	if model.containerStatus != "Test "+constants.StateStopped {
		t.Fatalf("header = %q, want Test STOPPED", model.containerStatus)
	}
}

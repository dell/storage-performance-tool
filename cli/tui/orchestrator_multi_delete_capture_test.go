package tui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/deletemetrics"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/workload"
)

// captureSeedStep is the CREATE step a seeded DELETE runs before its DELETE step.
const captureSeedStep = "mt-001-20261111.100000.000-seed"

// captureEarlierDeleteStep is a DELETE step that runs before the final one.
const captureEarlierDeleteStep = "mt-001-20261111.100000.000-delete-first"

// captureReply is one /metrics/json answer: a status code and a body.
type captureReply struct {
	code int
	body string
}

// captureNode is one fake engine's /metrics/json. reply gets the node's read number (from 1) and
// whether the entry had already answered COMPLETED when the read arrived.
type captureNode struct {
	reply               func(read int32, afterCompleted bool) captureReply
	reads               atomic.Int32
	readsAfterCompleted atomic.Int32
}

// deleteCaptureEngine is a fake entry and worker for a DELETE of run 41. The entry answers
// /status with RUNNING until completeWhen reports true (on every status call when it is nil),
// then with COMPLETED; it also serves the fleet row in fleet.
type deleteCaptureEngine struct {
	completeWhen func() bool
	completed    atomic.Bool
	statusCalls  atomic.Int32
	entry        captureNode
	worker       captureNode
	fleet        atomic.Value
}

func (e *deleteCaptureEngine) serveMetrics(node *captureNode, w http.ResponseWriter) {
	read := node.reads.Add(1)
	after := e.completed.Load()
	if after {
		node.readsAfterCompleted.Add(1)
	}
	reply := node.reply(read, after)
	w.Header().Set("Content-Type", "application/json")
	if reply.code != 0 && reply.code != http.StatusOK {
		http.Error(w, reply.body, reply.code)
		return
	}
	_, _ = w.Write([]byte(reply.body))
}

func (e *deleteCaptureEngine) servers(t *testing.T) (entryURL, workerURL string) {
	t.Helper()
	entry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			e.statusCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if e.completed.Load() || e.completeWhen == nil || e.completeWhen() {
				e.completed.Store(true)
				_, _ = w.Write([]byte(`{"state":"COMPLETED","run_id":41,"step_id":"none"}`))
				return
			}
			_, _ = w.Write([]byte(`{"state":"RUNNING","run_id":41,"step_id":"` + policyTestStep + `"}`))
		case constants.SptMetricsEndpoint:
			e.serveMetrics(&e.entry, w)
		case constants.SptFleetMetricsEndpoint:
			fleet, _ := e.fleet.Load().(string)
			if fleet == "" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(fleet))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(entry.Close)
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != constants.SptMetricsEndpoint {
			http.NotFound(w, r)
			return
		}
		e.serveMetrics(&e.worker, w)
	}))
	t.Cleanup(worker.Close)
	return entry.URL, worker.URL
}

// twoNodeDeleteRows are the entry's and worker's terminal rows of a DELETE step with the given
// failure-policy outcomes, and the entry's matching fleet row.
type twoNodeDeleteRows struct {
	entry, worker, fleet string
}

func newTwoNodeDeleteRows(
	t *testing.T, wrapper *MultiHostTestOrchestrator, entryOutcome, workerOutcome string,
) twoNodeDeleteRows {
	t.Helper()
	return newTwoNodeDeleteStepRows(t, wrapper, policyTestStep, entryOutcome, workerOutcome)
}

func newTwoNodeDeleteStepRows(
	t *testing.T, wrapper *MultiHostTestOrchestrator, stepID, entryOutcome, workerOutcome string,
) twoNodeDeleteRows {
	t.Helper()
	row, _ := rejectedDeleteSteps(t, false)
	row.StepID = stepID
	row.CompletionPercent = 100
	row.ElapsedTimeSeconds = 300
	row.OverallCompletion = 100
	withOutcome := func(role, outcome string) JSONMetricsStep {
		step := row
		del := *row.Delete
		step.Delete = &del
		step.Role = role
		step.Delete.FailurePolicy.Outcome = outcome
		return step
	}
	hosts := wrapper.multiHost.hosts
	ids := []string{wrapper.fleetContributorID(hosts[0]), wrapper.fleetContributorID(hosts[1])}
	fleet := withOutcome(aggregateLabel, entryOutcome)
	fleet.Scope = "fleet"
	fleet.NodesCount = 2
	fleet.NodesPresent = ids
	fleet.ContributorsPresent = ids
	fleet.Delete = testDeleteMetrics("single", 1, 2, 2)
	fleet.Delete.Buckets = []DeleteBucketMetrics{{Bucket: "bucket-a", Selected: 2, Attempted: 2, Accepted: 2}}
	fleet.Delete.Timing.Latency = testTimingStat(2, 7)
	fleet.Delete.Timing.Duration = testTimingStat(2, 11)
	fleet.Delete.FailurePolicy.Outcome = entryOutcome
	return twoNodeDeleteRows{
		entry:  marshalSteps(t, []JSONMetricsStep{withOutcome("entry", entryOutcome)}),
		worker: marshalSteps(t, []JSONMetricsStep{withOutcome("worker", workerOutcome)}),
		fleet:  marshalSteps(t, []JSONMetricsStep{fleet}),
	}
}

// seedCreateRow is the seed step's terminal CREATE row, as a node serves it before the DELETE
// step's row replaces it.
func seedCreateRow(t *testing.T, role string) string {
	t.Helper()
	step := newTestStep()
	step.RunID = "41"
	step.Role = role
	step.StepID = captureSeedStep
	step.OpType = "CREATE"
	step.TestState = constants.TestStateCompleted
	step.CompletionPercent = 100
	step.OverallCompletion = 50
	return marshalSteps(t, []JSONMetricsStep{step})
}

// startTwoNodeDelete wires a two-host DELETE (entry and worker, no RunSession) to engine and
// returns the orchestrator. Each node's backoff after a failed read outlasts every capture window
// here, so a skipped node is never polled again within the test unless the capture ignores
// backoff.
func startTwoNodeDelete(
	t *testing.T, engine *deleteCaptureEngine, expectedSteps []string,
	configure func(*MultiHostTestOrchestrator),
) (*MultiHostTestOrchestrator, bool) {
	t.Helper()
	entryURL, workerURL := engine.servers(t)
	orchestrator, wrapper, _ := newUnavailableMultiHostOrchestrator(
		t, entryURL, newSteppingClock(time.Millisecond), "worker")
	orchestrator.hosts[1].APIClient = NewSptAPIClient(workerURL)
	orchestrator.hosts[1].APIClient.httpClient.Timeout = 200 * time.Millisecond
	orchestrator.hosts[1].APIClient.SetRunID("41")
	wrapper.backoffCfg = backoffConfig{Initial: 5 * time.Second, Max: 5 * time.Second, WarnAfter: time.Hour}
	wrapper.expectedStepIDs = expectedSteps
	wrapper.setCompletionRules(scenario.ScenarioParams{WorkloadType: workload.Delete}, NewLaunchHooks(nil), true)
	if configure != nil {
		configure(wrapper)
	}
	return wrapper, runDeleteCapture(t, wrapper)
}

func runDeleteCapture(t *testing.T, wrapper *MultiHostTestOrchestrator) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	t.Cleanup(cancel)
	wrapper.StartMetricsPolling(ctx)
	t.Cleanup(wrapper.StopMetricsPolling)
	select {
	case <-wrapper.CompletionCh():
		return true
	case <-ctx.Done():
		return false
	}
}

func requireCompletedWith(t *testing.T, wrapper *MultiHostTestOrchestrator, done bool, check func(error)) {
	t.Helper()
	if !done {
		t.Fatal("the DELETE run did not complete")
	}
	check(wrapper.CompletionError())
}

// A DELETE's COMPLETED tick may read no terminal DELETE row of the final step: the read fails, the
// engine has no row yet, or a node still serves the seed step. Completion then reads every node
// again and keeps the rejected verdict the next read carries, instead of ending cleanly.
func TestMultiHostDeleteCaptureKeepsTheRejectedVerdictAfterAnUnreadyCompletedTick(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps []string
		// completedTick is the entry's and worker's answer to the read the COMPLETED tick takes
		// before its status.
		completedTick func(rows, earlier twoNodeDeleteRows, t *testing.T) (entry, worker captureReply, fleet string)
	}{
		{"the entry's read fails", []string{policyTestStep},
			func(rows, _ twoNodeDeleteRows, _ *testing.T) (captureReply, captureReply, string) {
				return captureReply{code: http.StatusServiceUnavailable, body: "busy"}, captureReply{body: rows.worker}, ""
			}},
		{"no node has a row yet", []string{policyTestStep},
			func(_, _ twoNodeDeleteRows, _ *testing.T) (captureReply, captureReply, string) {
				return captureReply{body: "[]"}, captureReply{body: "[]"}, ""
			}},
		{"the nodes still serve the seed step", []string{captureSeedStep, policyTestStep},
			func(_, _ twoNodeDeleteRows, t *testing.T) (captureReply, captureReply, string) {
				return captureReply{body: seedCreateRow(t, "entry")}, captureReply{body: seedCreateRow(t, "worker")}, ""
			}},
		{"the nodes still serve an earlier DELETE step", []string{captureEarlierDeleteStep, policyTestStep},
			// The earlier step's rows, and its fleet row, are complete and clean.
			func(_, earlier twoNodeDeleteRows, _ *testing.T) (captureReply, captureReply, string) {
				return captureReply{body: earlier.entry}, captureReply{body: earlier.worker}, earlier.fleet
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := &deleteCaptureEngine{}
			var rows, earlier twoNodeDeleteRows
			var once sync.Once
			var entryTick, workerTick captureReply
			var tickFleet string
			setup := func() {
				once.Do(func() { entryTick, workerTick, tickFleet = tc.completedTick(rows, earlier, t) })
			}
			// Every status call answers COMPLETED, so the first tick is the COMPLETED tick and its
			// read (before the status) is the nodes' first. The fleet row is read after the nodes.
			engine.entry.reply = func(read int32, _ bool) captureReply {
				if read == 1 {
					setup()
					if tickFleet != "" {
						engine.fleet.Store(tickFleet)
					}
					return entryTick
				}
				engine.fleet.Store(rows.fleet)
				return captureReply{body: rows.entry}
			}
			engine.worker.reply = func(read int32, _ bool) captureReply {
				if read == 1 {
					setup()
					return workerTick
				}
				return captureReply{body: rows.worker}
			}
			wrapper, done := startTwoNodeDelete(t, engine, tc.steps, func(w *MultiHostTestOrchestrator) {
				rows = newTwoNodeDeleteRows(t, w, deletemetrics.OutcomeFailed, deletemetrics.OutcomeFailed)
				earlier = newTwoNodeDeleteStepRows(t, w, captureEarlierDeleteStep,
					deletemetrics.OutcomeCompletedCleanly, deletemetrics.OutcomeCompletedCleanly)
				engine.fleet.Store(rows.fleet)
			})
			requireCompletedWith(t, wrapper, done, func(err error) {
				requireDeletePolicyLeaf(t, err, false, deleteVerdicts[0].text)
			})
			if got := engine.entry.readsAfterCompleted.Load(); got != 1 {
				t.Fatalf("entry reads after COMPLETED = %d, want the one fresh read", got)
			}
		})
	}
}

// A DELETE whose terminal metrics cannot be read after COMPLETED fails after exactly the bounded
// number of fresh reads of every node, and so does one whose nodes report outcomes that do not
// aggregate into one DELETE row.
func TestMultiHostDeleteCaptureFailsAfterTheBoundedFreshReads(t *testing.T) {
	for _, tc := range []struct {
		name          string
		entry, worker func(rows twoNodeDeleteRows) captureReply
	}{
		{"the reads keep failing",
			func(twoNodeDeleteRows) captureReply {
				return captureReply{code: http.StatusServiceUnavailable, body: "busy"}
			},
			func(twoNodeDeleteRows) captureReply {
				return captureReply{code: http.StatusServiceUnavailable, body: "busy"}
			}},
		{"the nodes report mixed outcomes",
			func(rows twoNodeDeleteRows) captureReply { return captureReply{body: rows.entry} },
			func(rows twoNodeDeleteRows) captureReply { return captureReply{body: rows.worker} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := &deleteCaptureEngine{}
			var rows twoNodeDeleteRows
			engine.entry.reply = func(int32, bool) captureReply { return tc.entry(rows) }
			engine.worker.reply = func(int32, bool) captureReply { return tc.worker(rows) }
			wrapper, done := startTwoNodeDelete(t, engine, []string{policyTestStep}, func(w *MultiHostTestOrchestrator) {
				rows = newTwoNodeDeleteRows(t, w, deletemetrics.OutcomeFailed, deletemetrics.OutcomeCompletedCleanly)
				engine.fleet.Store(rows.fleet)
			})
			requireCompletedWith(t, wrapper, done, requireDeleteCaptureFailureFunc(t))
			for name, node := range map[string]*captureNode{"entry": &engine.entry, "worker": &engine.worker} {
				if got := node.readsAfterCompleted.Load(); got != constants.TerminalMetricsCaptureAttempts {
					t.Fatalf("%s reads after COMPLETED = %d, want %d", name, got, constants.TerminalMetricsCaptureAttempts)
				}
			}
		})
	}
}

func requireDeleteCaptureFailureFunc(t *testing.T) func(error) {
	return func(err error) { requireDeleteCaptureFailure(t, err) }
}

// A healthy two-host DELETE whose worker failed its last reads before COMPLETED is still in poll
// backoff at COMPLETED. The capture reads it anyway, so the run completes cleanly, with or
// without a RunSession.
func TestMultiHostDeleteCaptureReadsAWorkerInBackoff(t *testing.T) {
	const workerFailures = 3
	for _, sessionManaged := range []bool{false, true} {
		t.Run(map[bool]string{false: "no RunSession", true: "RunSession"}[sessionManaged], func(t *testing.T) {
			engine := &deleteCaptureEngine{}
			var rows twoNodeDeleteRows
			engine.entry.reply = func(int32, bool) captureReply { return captureReply{body: rows.entry} }
			engine.worker.reply = func(read int32, _ bool) captureReply {
				if read <= workerFailures {
					return captureReply{code: http.StatusServiceUnavailable, body: "busy"}
				}
				return captureReply{body: rows.worker}
			}
			// COMPLETED comes right after the worker's last failed read.
			engine.completeWhen = func() bool { return engine.worker.reads.Load() >= workerFailures }
			wrapper, done := startTwoNodeDelete(t, engine, []string{policyTestStep}, func(w *MultiHostTestOrchestrator) {
				// A short backoff lets the worker fail several reads before COMPLETED; the last one
				// keeps it in backoff long past the capture's reads.
				w.backoffCfg = backoffConfig{Initial: 5 * time.Millisecond, Max: 5 * time.Second, WarnAfter: time.Hour}
				rows = newTwoNodeDeleteRows(t, w, deletemetrics.OutcomeCompletedCleanly, deletemetrics.OutcomeCompletedCleanly)
				engine.fleet.Store(rows.fleet)
				w.sessionManaged = sessionManaged
			})
			requireCompletedWith(t, wrapper, done, func(err error) {
				if err != nil {
					t.Fatalf("CompletionError() = %v, want nil", err)
				}
			})
			if got := engine.worker.readsAfterCompleted.Load(); got < 1 {
				t.Fatal("the worker was never read after COMPLETED")
			}
		})
	}
}

// A healthy two-host DELETE whose COMPLETED tick already read the terminal row completes on that
// tick, without capture reads.
func TestMultiHostDeleteReadyAtCompletedTakesNoCaptureReads(t *testing.T) {
	engine := &deleteCaptureEngine{}
	var rows twoNodeDeleteRows
	engine.entry.reply = func(int32, bool) captureReply { return captureReply{body: rows.entry} }
	engine.worker.reply = func(int32, bool) captureReply { return captureReply{body: rows.worker} }
	wrapper, done := startTwoNodeDelete(t, engine, []string{policyTestStep}, func(w *MultiHostTestOrchestrator) {
		rows = newTwoNodeDeleteRows(t, w, deletemetrics.OutcomeCompletedCleanly, deletemetrics.OutcomeCompletedCleanly)
		engine.fleet.Store(rows.fleet)
	})
	requireCompletedWith(t, wrapper, done, func(err error) {
		if err != nil {
			t.Fatalf("CompletionError() = %v, want nil", err)
		}
	})
	if got := engine.statusCalls.Load(); got != 1 {
		t.Fatalf("completed after %d status calls, want the first", got)
	}
	for name, node := range map[string]*captureNode{"entry": &engine.entry, "worker": &engine.worker} {
		if got := node.readsAfterCompleted.Load(); got != 0 {
			t.Fatalf("%s reads after COMPLETED = %d, want none", name, got)
		}
	}
}

// A run that is not a DELETE never waits for DELETE metrics: with no host left to read at
// COMPLETED, it completes cleanly.
func TestMultiHostNonDeleteRunWithoutMetricsCompletesAtCompleted(t *testing.T) {
	var statusCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.NotFound(w, r)
			return
		}
		statusCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"state":"COMPLETED","run_id":41,"step_id":"none"}`))
	}))
	defer server.Close()
	orchestrator, wrapper, _ := newUnavailableMultiHostOrchestrator(t, server.URL, newSteppingClock(time.Millisecond))
	orchestrator.hosts[0].SetStatus(HostStatusStopped)
	wrapper.setCompletionRules(scenario.ScenarioParams{WorkloadType: workload.Write}, NewLaunchHooks(nil), true)
	if update := wrapper.collectAllMetrics(context.Background(), true); update != nil {
		t.Fatalf("collectAllMetrics() = %+v, want nil with no ready host", update)
	}
	done := runDeleteCapture(t, wrapper)
	if !done {
		t.Fatal("the write did not complete")
	}
	if err := wrapper.CompletionError(); err != nil {
		t.Fatalf("CompletionError() = %v, want nil", err)
	}
	if got := statusCalls.Load(); got != 1 {
		t.Fatalf("completed after %d status calls, want the first", got)
	}
}

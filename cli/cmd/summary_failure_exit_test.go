package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/portcheck"
	"github.com/dell/storage-performance-tool/cli/internal/results"
	"github.com/dell/storage-performance-tool/cli/internal/results/summary"
	"github.com/dell/storage-performance-tool/cli/internal/runcontrol"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

const summaryFailureMsg = "the results summary could not be produced: "

// summaryLoadErr is a summary failure as generateRunSummary reports it: the loader's per-step
// errors are joined on separate lines.
var summaryLoadErr = fmt.Errorf("load results: %w", errors.Join(
	errors.New("step w-001: metrics totals empty"),
	errors.New("step w-002: range header: EOF")))

const summaryLoadLine = "load results: step w-001: metrics totals empty; step w-002: range header: EOF"

// summaryFailureCase is one end of a run with a summary error. wantMsg is a substring of the
// exit-1 message, empty for exit 0; wantNotMsg must not appear in it.
type summaryFailureCase struct {
	name       string
	runErr     error
	outcome    autoResultsOutcome
	wantMsg    string
	wantNotMsg string
}

func checkSummaryFailureExit(t *testing.T, tc summaryFailureCase, err error) {
	t.Helper()
	if tc.wantMsg == "" {
		if err != nil {
			t.Fatalf("err = %v, want exit 0", err)
		}
		return
	}
	if err == nil || !strings.Contains(err.Error(), tc.wantMsg) {
		t.Fatalf("err = %v, want a message containing %q", err, tc.wantMsg)
	}
	if tc.wantNotMsg != "" && strings.Contains(err.Error(), tc.wantNotMsg) {
		t.Fatalf("err = %v, must not contain %q", err, tc.wantNotMsg)
	}
	if strings.Contains(err.Error(), "\n") {
		t.Fatalf("message %q spans lines", err.Error())
	}
	if tc.runErr != nil && errors.Is(err, tc.runErr) {
		return
	}
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != constants.ExitCodeWorkloadFailure {
		t.Fatalf("err = %v, want exit %d", err, constants.ExitCodeWorkloadFailure)
	}
	if strings.HasPrefix(tc.wantMsg, summaryFailureMsg) && !errors.Is(err, tc.outcome.SummaryErr) {
		t.Fatalf("err = %v does not wrap the summary error", err)
	}
}

func completedTracker() *portcheck.RunResult {
	return &portcheck.RunResult{FinalState: constants.StateCompleted}
}

func withAutoTerminate(outcome autoResultsOutcome, stop autoTerminateStopResult) autoResultsOutcome {
	outcome.AutoTerminated = true
	outcome.AutoTerminateStop = stop
	return outcome
}

// The cases every route judges alike: a summary error exits 1 unless the run was stopped at its
// deadline or by Ctrl-C, and every earlier cause keeps its own message.
func commonSummaryFailureCases() []summaryFailureCase {
	trackerErr := errors.New("completion tracker unavailable for 2m0s")
	return []summaryFailureCase{
		{name: "healthy", outcome: autoResultsOutcome{Tracker: completedTracker()}},
		{name: "no auto-results", outcome: autoResultsOutcome{}},
		{name: "summary error",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryErr: summaryLoadErr},
			wantMsg: summaryFailureMsg + summaryLoadLine},
		{name: "summary write error after a loaded summary",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryRead: true, StepsWithResults: 2,
				SummaryErr: errors.New("write report: create temp file: permission denied")},
			wantMsg: summaryFailureMsg + "write report: create temp file: permission denied"},
		{name: "summary error after a confirmed auto-terminate",
			outcome: withAutoTerminate(autoResultsOutcome{
				Tracker:    &portcheck.RunResult{FinalState: constants.StateStopped},
				SummaryErr: errors.New("load results: step r-002: required partial READ evidence is unavailable"),
			}, autoTerminateStopConfirmed)},
		{name: "summary error when the run had already ended at the deadline",
			outcome: withAutoTerminate(autoResultsOutcome{Tracker: completedTracker(), SummaryErr: summaryLoadErr},
				autoTerminateRunAlreadyEnded),
			wantMsg: summaryFailureMsg + summaryLoadLine},
		{name: "summary error after an unconfirmed auto-terminate keeps the stop's message",
			outcome: withAutoTerminate(autoResultsOutcome{TrackerErr: trackerErr, SummaryErr: summaryLoadErr},
				autoTerminateStopUnconfirmed),
			wantMsg: "auto-terminate: the stop at the deadline was not confirmed", wantNotMsg: summaryFailureMsg},
		{name: "summary error with Ctrl-C",
			outcome: autoResultsOutcome{Tracker: &portcheck.RunResult{FinalState: constants.StateStopped},
				Interrupted: true, SummaryErr: summaryLoadErr}},
		{name: "Ctrl-C's own error wins",
			runErr:  context.Canceled,
			outcome: autoResultsOutcome{TrackerErr: trackerErr, Interrupted: true, SummaryErr: summaryLoadErr},
			wantMsg: context.Canceled.Error(), wantNotMsg: summaryFailureMsg},
		{name: "a run error wins",
			runErr:  errors.New("launch failed"),
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryErr: summaryLoadErr},
			wantMsg: "launch failed", wantNotMsg: summaryFailureMsg},
		{name: "engine FAILED wins",
			outcome: autoResultsOutcome{
				Tracker: &portcheck.RunResult{FinalState: constants.StateFailed, FailureStepID: "w-001",
					FailureCategory: "execution", FailureMessage: "target bucket does not exist"},
				SummaryErr: summaryLoadErr},
			wantMsg: "step w-001 failed (execution): target bucket does not exist", wantNotMsg: summaryFailureMsg},
		{name: "a lost engine wins",
			outcome: autoResultsOutcome{TrackerErr: trackerErr, SummaryErr: summaryLoadErr},
			wantMsg: lostTrackerMsg, wantNotMsg: summaryFailureMsg},
		{name: "a failed fetch wins",
			outcome: autoResultsOutcome{Tracker: completedTracker(), ArtifactErr: results.ErrNoStepTotals,
				SummaryErr: summaryLoadErr},
			wantMsg: lostArtifactMsg, wantNotMsg: summaryFailureMsg},
		{name: "an external stop wins",
			outcome: autoResultsOutcome{Tracker: &portcheck.RunResult{FinalState: constants.StateStopped},
				SummaryErr: summaryLoadErr},
			wantMsg: lostStoppedMsg, wantNotMsg: summaryFailureMsg},
	}
}

func TestAnOrdinaryRunWhoseSummaryFailsExits1(t *testing.T) {
	cases := append(commonSummaryFailureCases(),
		summaryFailureCase{name: "all-failed phases win",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryRead: true,
				AllFailedPhases: []summary.AllFailedPhase{{Label: "Create", FailureCount: 3}},
				SummaryErr:      errors.New("write report: create temp file: permission denied")},
			wantMsg: "phase Create failed", wantNotMsg: summaryFailureMsg},
		// A run that ended on its own before the deadline is judged normally, by the lost-engine
		// rule too.
		summaryFailureCase{name: "no step totals when the run had already ended at the deadline",
			outcome: withAutoTerminate(autoResultsOutcome{Tracker: completedTracker(), ArtifactErr: results.ErrNoStepTotals},
				autoTerminateRunAlreadyEnded),
			wantMsg: lostArtifactMsg},
	)
	for _, workload := range []string{WorkloadTypeWrite, WorkloadTypeMixed, WorkloadTypeMock, WorkloadTypeRead} {
		for _, tc := range cases {
			t.Run(workload+"/"+tc.name, func(t *testing.T) {
				err := resolveRunCompletionError(tc.runErr, tc.outcome, true, scenario.Params{WorkloadType: workload})
				checkSummaryFailureExit(t, tc, err)
			})
		}
	}
}

func TestAReplayWhoseSummaryFailsExits1(t *testing.T) {
	writeErr := errors.New("write report: create temp file: permission denied")
	cases := append(commonSummaryFailureCases(),
		// A step-count failure is found in a loaded summary, and keeps its message when the
		// summary then fails to save.
		summaryFailureCase{name: "missing steps win",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryRead: true, StepsWithResults: 1,
				SummaryErr: writeErr},
			wantMsg: "only 1 of the scenario's 2 steps have results", wantNotMsg: summaryFailureMsg},
		summaryFailureCase{name: "missing steps alone",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryRead: true, StepsWithResults: 1},
			wantMsg: "only 1 of the scenario's 2 steps have results"},
		summaryFailureCase{name: "a partial fetch with a summary",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryRead: true, StepsWithResults: 2,
				ArtifactErr: errors.New("step w-002: missing metrics.total.csv")}},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome := tc.outcome
			if !outcome.SummaryRead && outcome.SummaryErr == nil {
				outcome.SummaryRead, outcome.StepsWithResults = true, 2
			}
			tc.outcome = outcome
			// finishReplay passes a stop at the deadline that found the run active as autoTerminated.
			stoppedAtDeadline := outcome.AutoTerminated && outcome.AutoTerminateStop != autoTerminateRunAlreadyEnded
			checkSummaryFailureExit(t, tc, resolveReplayRunError(tc.runErr, stoppedAtDeadline, 2, outcome))
		})
	}
}

func TestADeleteRunWhoseSummaryFailsExits1(t *testing.T) {
	hashErr := errors.New("load results: step d-001-delete: DELETE artifact delete.objects.csv does not match completion hash")
	cleanupFailed := &portcheck.RunResult{
		FinalState: constants.StateFailed, FailureStepID: "mt-003-20261209.100000.000-cleanup",
		FailureCategory: "execution", FailureMessage: "cleanup partially failed",
	}
	ownedCleanupFailure := &runcontrol.OwnedEngineTerminalFailure{Detail: "cleanup partially failed"}
	independent := errors.New("orchestrator cleanup failed")
	params := scenario.Params{WorkloadType: scenario.WorkloadTypeDelete}
	withCleanup := scenario.Params{WorkloadType: scenario.WorkloadTypeDelete, Cleanup: true}
	for _, tc := range []struct {
		summaryFailureCase
		params scenario.Params
	}{
		{summaryFailureCase{name: "healthy", outcome: autoResultsOutcome{Tracker: completedTracker()}}, params},
		{summaryFailureCase{name: "summary error",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryErr: hashErr},
			wantMsg: summaryFailureMsg + hashErr.Error()}, params},
		{summaryFailureCase{name: "a joined summary error stays on one line",
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryErr: summaryLoadErr},
			wantMsg: summaryFailureMsg + summaryLoadLine}, params},
		{summaryFailureCase{name: "a failed seeded cleanup alone",
			outcome: autoResultsOutcome{Tracker: cleanupFailed}}, withCleanup},
		{summaryFailureCase{name: "a failed seeded cleanup with a summary error",
			outcome: autoResultsOutcome{Tracker: cleanupFailed, SummaryErr: hashErr},
			wantMsg: summaryFailureMsg + hashErr.Error()}, withCleanup},
		{summaryFailureCase{name: "the presenter's reflection of a failed seeded cleanup with a summary error",
			runErr:  ownedCleanupFailure,
			outcome: autoResultsOutcome{Tracker: cleanupFailed, SummaryErr: hashErr},
			wantMsg: summaryFailureMsg + hashErr.Error()}, withCleanup},
		{summaryFailureCase{name: "an independent run error with a failed seeded cleanup wins",
			runErr:  independent,
			outcome: autoResultsOutcome{Tracker: cleanupFailed, SummaryErr: hashErr},
			wantMsg: independent.Error(), wantNotMsg: summaryFailureMsg}, withCleanup},
		{summaryFailureCase{name: "a run error wins",
			runErr:  independent,
			outcome: autoResultsOutcome{Tracker: completedTracker(), SummaryErr: hashErr},
			wantMsg: independent.Error(), wantNotMsg: summaryFailureMsg}, params},
		{summaryFailureCase{name: "a failed DELETE step wins",
			outcome: autoResultsOutcome{
				Tracker: &portcheck.RunResult{FinalState: constants.StateFailed, FailureStepID: "d-001-delete",
					FailureCategory: "execution", FailureMessage: "failure budget exceeded"},
				SummaryErr: hashErr},
			wantMsg: "step d-001-delete failed (execution): failure budget exceeded", wantNotMsg: summaryFailureMsg}, params},
		{summaryFailureCase{name: "a DELETE verdict wins",
			outcome: autoResultsOutcome{Tracker: completedTracker(),
				DeleteTerminalErr: errors.New("DELETE verification found 3 residual objects"), SummaryErr: hashErr},
			wantMsg: "DELETE verification found 3 residual objects", wantNotMsg: summaryFailureMsg}, params},
		{summaryFailureCase{name: "summary error with Ctrl-C",
			outcome: autoResultsOutcome{Tracker: completedTracker(), Interrupted: true, SummaryErr: hashErr}}, params},
		{summaryFailureCase{name: "summary error when the run had already ended at the deadline",
			outcome: withAutoTerminate(autoResultsOutcome{Tracker: completedTracker(), SummaryErr: hashErr},
				autoTerminateRunAlreadyEnded),
			wantMsg: summaryFailureMsg + hashErr.Error()}, params},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkSummaryFailureExit(t, tc.summaryFailureCase,
				resolveRunCompletionError(tc.runErr, tc.outcome, true, tc.params))
		})
	}
}

// fakeTraceSink is a trace file whose Sync fails with syncErr.
type fakeTraceSink struct {
	syncErr error
}

func (f *fakeTraceSink) Write(p []byte) (int, error) { return len(p), nil }
func (f *fakeTraceSink) Close() error                { return nil }
func (f *fakeTraceSink) Sync() error                 { return f.syncErr }

// A trace target that can't be synced, such as /dev/null or a pipe, keeps the summary it was
// written; any other sync error is still the summary's error.
func TestTheSummaryTraceIgnoresATargetThatCannotSync(t *testing.T) {
	t.Run("/dev/null", func(t *testing.T) {
		writer, err := newSummaryTraceWriter(io.Discard, os.DevNull)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(writer, "Totals: duration 1s\n"); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("close = %v", err)
		}
		if err := writer.Err(); err != nil {
			t.Fatalf("trace error = %v, want nil", err)
		}
	})
	t.Run("pipe", func(t *testing.T) {
		reader, pipe, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reader.Close() }()
		drained := make(chan string, 1)
		go func() {
			data, _ := io.ReadAll(reader)
			drained <- string(data)
		}()
		writer := &summaryTraceWriter{output: io.Discard, trace: pipe}
		if _, err := io.WriteString(writer, "Totals: duration 1s\n"); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("close = %v", err)
		}
		if err := writer.Err(); err != nil {
			t.Fatalf("trace error = %v, want nil", err)
		}
		if got := <-drained; got != "Totals: duration 1s\n" {
			t.Fatalf("pipe got %q", got)
		}
	})
	for _, tc := range []struct {
		name    string
		syncErr error
		want    bool
	}{
		{name: "EINVAL", syncErr: &fs.PathError{Op: "sync", Path: "/dev/null", Err: syscall.EINVAL}},
		{name: "ENOTSUP", syncErr: &fs.PathError{Op: "sync", Path: "/mnt/trace.log", Err: syscall.ENOTSUP}},
		{name: "EIO", syncErr: &fs.PathError{Op: "sync", Path: "/mnt/trace.log", Err: syscall.EIO}, want: true},
		{name: "closed", syncErr: os.ErrClosed, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &summaryTraceWriter{output: io.Discard, trace: &fakeTraceSink{syncErr: tc.syncErr}}
			writer.Flush()
			if got := writer.Err(); (got != nil) != tc.want || tc.want && !errors.Is(got, tc.syncErr) {
				t.Fatalf("trace error = %v, want error %t", got, tc.want)
			}
		})
	}
}

const summaryFailureMetricsHeader = "DateTimeISO8601,OpType,Concurrency,NodeCount,ConcurrencyCurr,ConcurrencyMean,CountSucc,CountFail,Size,StepDuration[s],DurationSum[s],TPAvg[op/s],TPLast[op/s],BWAvg[MiB/s],BWLast[MiB/s],DurationAvg[us],DurationMin[us],DurationQ_0.25[us],DurationQ_0.5[us],DurationQ_0.75[us],DurationMax[us],LatencyAvg[us],LatencyMin[us],LatencyQ_0.25[us],LatencyQ_0.5[us],LatencyQ_0.75[us],LatencyMax[us]\n"

const summaryFailureMetricsRow = "\"2026-12-09T10:00:00Z\",CREATE,8,1,8,8,2499,0,2620391424,7.554,244.988254,334.69,320.28,334.69,320.28,79900,28000,59000,79876,108000,623000,79900,28000,59000,79876,108000,623000\n"

// A run whose summary can't be loaded or saved exits 1, and a healthy run, or one with the summary
// totals turned off, exits 0. The run goes through the auto-results monitor, a real fetcher against
// a faked engine, and the real summary.
func TestARunWhoseSummaryCannotBeProducedExits1(t *testing.T) {
	const step = "w-001-20261209.100000.000-create"
	persistOff := "output:\n  metrics:\n    summary:\n      persist: false\n"
	for _, tc := range []struct {
		name       string
		totals     string // "" serves no metrics.total.csv
		config     string
		unwritable bool   // the results folder is made read-only once the files are fetched
		traceFile  string // --trace-file
		wantMsg    string
	}{
		{name: "healthy", totals: summaryFailureMetricsHeader + summaryFailureMetricsRow, config: "output: {}\n"},
		{name: "healthy with the trace to /dev/null", totals: summaryFailureMetricsHeader + summaryFailureMetricsRow,
			config: "output: {}\n", traceFile: os.DevNull},
		{name: "summary totals off", config: persistOff},
		{name: "header-only totals", totals: summaryFailureMetricsHeader, config: "output: {}\n",
			wantMsg: summaryFailureMsg + "load results: step " + step + ": metrics totals contains no data rows"},
		{name: "unwritable results folder", totals: summaryFailureMetricsHeader + summaryFailureMetricsRow,
			config: "output: {}\n", unwritable: true,
			wantMsg: summaryFailureMsg + "write report: create temp file: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items := []map[string]any{{"logger": "Config", "size": len(tc.config)}}
			if tc.totals != "" {
				items = append(items, map[string]any{"logger": "metrics.FileTotal", "size": len(tc.totals)})
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/logs/" + step + "/index.json":
					_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": items})
				case "/logs/" + step + "/Config":
					_, _ = w.Write([]byte(tc.config))
				case "/logs/" + step + "/metrics.FileTotal":
					if tc.totals == "" {
						http.NotFound(w, r)
						return
					}
					_, _ = w.Write([]byte(tc.totals))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			installAutoResultsFakes(t, []string{step})
			newResultsFetcherFunc = func(_, output string, _ []string) autoResultsFetcher {
				fetcher := results.NewFetcher(srv.URL, output)
				fetcher.Sleeper = func(time.Duration) {}
				return &fetcherAdapter{fetcher}
			}
			root := t.TempDir()
			generateRunSummaryFunc = func(ctx context.Context, runDir string, out io.Writer, end summary.RunEnd) (*summary.RunSummary, error) {
				if tc.unwritable {
					if err := os.Chmod(runDir, 0o555); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = os.Chmod(runDir, 0o755) })
				}
				return generateRunSummary(ctx, runDir, out, end)
			}
			monitor := startAutoResultsMonitor(
				context.Background(), "http://127.0.0.1:1", "w", root, []string{step}, 42, false, nil, "9999",
				false, 0, "", &runMetadata{ResultsRoot: root, WorkloadType: WorkloadTypeWrite},
				io.Discard, io.Discard, tc.traceFile, nil)
			monitor.Arm()
			var outcome autoResultsOutcome
			select {
			case outcome = <-monitor.done:
			case <-time.After(10 * time.Second):
				t.Fatal("monitor did not complete")
			}
			err := resolveRunCompletionError(nil, outcome, true, scenario.Params{WorkloadType: WorkloadTypeWrite})
			summaries, _ := filepath.Glob(filepath.Join(root, "spt_*_results_summary.txt"))
			if tc.wantMsg == "" {
				if err != nil || outcome.SummaryErr != nil || len(summaries) != 1 {
					t.Fatalf("err = %v, summary err = %v, summaries = %v, want exit 0 with one summary",
						err, outcome.SummaryErr, summaries)
				}
				return
			}
			var exit *ExitCodeError
			if !errors.As(err, &exit) || exit.Code != constants.ExitCodeWorkloadFailure ||
				!strings.Contains(exit.Msg, tc.wantMsg) || strings.Contains(exit.Msg, "\n") {
				t.Fatalf("err = %v, want exit %d with %q on one line", err, constants.ExitCodeWorkloadFailure, tc.wantMsg)
			}
		})
	}
}

package cmd

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/portcheck"
	"github.com/dell/storage-performance-tool/cli/internal/results"
	"github.com/dell/storage-performance-tool/cli/internal/results/summary"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

const (
	lostTrackerMsg  = "completion tracking failed before the run finished; results are incomplete: "
	lostArtifactMsg = "results are incomplete: artifact retrieval: "
	lostStoppedMsg  = "the run was stopped from outside this CLI"
)

// lostEngineCase is one end of a run, judged by both spt run and spt replay. wantMsg is a
// substring of the exit-1 message; empty means the run exits 0.
type lostEngineCase struct {
	name    string
	runErr  error
	outcome autoResultsOutcome
	wantMsg string
	// wantNotMsg must not appear in the message.
	wantNotMsg string
}

func lostEngineCases() []lostEngineCase {
	trackerErr := errors.New("completion tracker unavailable for 2m0s")
	transportErr := fmt.Errorf("fetch: %w", &results.FetchTransportError{
		StepID: "w-001", Artifact: "index.json", Err: errors.New("connect: connection refused"),
	})
	completed := func() *portcheck.RunResult { return &portcheck.RunResult{FinalState: constants.StateCompleted} }
	stopped := func() *portcheck.RunResult { return &portcheck.RunResult{FinalState: constants.StateStopped} }
	confirmed := func(outcome autoResultsOutcome) autoResultsOutcome {
		outcome.AutoTerminated = true
		outcome.AutoTerminateStop = autoTerminateStopConfirmed
		return outcome
	}
	unconfirmed := func(outcome autoResultsOutcome) autoResultsOutcome {
		outcome.AutoTerminated = true
		outcome.AutoTerminateStop = autoTerminateStopUnconfirmed
		return outcome
	}
	failed := &portcheck.RunResult{
		FinalState: constants.StateFailed, FailureStepID: "w-001", FailureCategory: "execution",
		FailureMessage: "target bucket does not exist",
	}
	return []lostEngineCase{
		{name: "nil", outcome: autoResultsOutcome{Tracker: completed()}},
		{name: "no auto-results evidence", outcome: autoResultsOutcome{}},
		{name: "tracker error alone",
			outcome: autoResultsOutcome{TrackerErr: trackerErr},
			wantMsg: lostTrackerMsg + "completion tracker unavailable for 2m0s"},
		{name: "tracker error with the fetch failing too keeps the tracker cause",
			outcome: autoResultsOutcome{TrackerErr: trackerErr, ArtifactErr: results.ErrNoStepTotals},
			wantMsg: lostTrackerMsg},
		{name: "fetch transport error alone",
			outcome: autoResultsOutcome{Tracker: completed(), ArtifactErr: transportErr},
			wantMsg: lostArtifactMsg + "fetch: step w-001: index.json: connect: connection refused"},
		{name: "no step has totals",
			outcome: autoResultsOutcome{Tracker: completed(), ArtifactErr: results.ErrNoStepTotals},
			wantMsg: lostArtifactMsg + results.ErrNoStepTotals.Error()},
		{name: "fetch could not start",
			outcome: autoResultsOutcome{Tracker: completed(),
				ArtifactErr: fmt.Errorf("%w: no steps reported by metrics/json or metrics/fleet/json", errNoResultSteps)},
			wantMsg: lostArtifactMsg + "results fetch could not start"},
		{name: "a joined fetch error stays on one line",
			outcome: autoResultsOutcome{Tracker: completed(), ArtifactErr: errors.Join(results.ErrNoStepTotals, transportErr)},
			wantMsg: results.ErrNoStepTotals.Error() + "; fetch: step w-001"},
		{name: "transport error after a confirmed auto-terminate",
			outcome: confirmed(autoResultsOutcome{Tracker: stopped(), ArtifactErr: transportErr}),
			wantMsg: lostArtifactMsg},
		{name: "no totals after a confirmed auto-terminate",
			outcome: confirmed(autoResultsOutcome{Tracker: stopped(), ArtifactErr: results.ErrNoStepTotals})},
		{name: "tracker error after a confirmed auto-terminate",
			outcome: confirmed(autoResultsOutcome{Tracker: stopped(), TrackerErr: trackerErr})},
		{name: "tracker error after an unconfirmed auto-terminate",
			outcome: unconfirmed(autoResultsOutcome{TrackerErr: trackerErr}),
			wantMsg: "auto-terminate: the stop at the deadline was not confirmed"},
		{name: "tracker error with Ctrl-C",
			outcome: autoResultsOutcome{TrackerErr: trackerErr, Interrupted: true}},
		{name: "transport error with Ctrl-C",
			outcome: autoResultsOutcome{Tracker: stopped(), ArtifactErr: transportErr, Interrupted: true}},
		{name: "Ctrl-C's own error stays the cause",
			runErr:  context.Canceled,
			outcome: autoResultsOutcome{TrackerErr: trackerErr, Interrupted: true},
			wantMsg: context.Canceled.Error()},
		{name: "external stop",
			outcome: autoResultsOutcome{Tracker: stopped()},
			wantMsg: lostStoppedMsg},
		{name: "a stop this CLI interrupted",
			outcome: autoResultsOutcome{Tracker: stopped(), Interrupted: true}},
		{name: "engine FAILED with a tracker error keeps the engine cause",
			outcome:    autoResultsOutcome{Tracker: failed, TrackerErr: trackerErr, ArtifactErr: transportErr},
			wantMsg:    "step w-001 failed (execution): target bucket does not exist",
			wantNotMsg: "results are incomplete"},
	}
}

func checkLostEngineExit(t *testing.T, tc lostEngineCase, err error) {
	t.Helper()
	if tc.wantMsg == "" {
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		return
	}
	if err == nil || !strings.Contains(err.Error(), tc.wantMsg) {
		t.Fatalf("err = %v, want a message containing %q", err, tc.wantMsg)
	}
	if tc.wantNotMsg != "" && strings.Contains(err.Error(), tc.wantNotMsg) {
		t.Fatalf("err = %v, must not contain %q", err, tc.wantNotMsg)
	}
	if tc.runErr != nil {
		if !errors.Is(err, tc.runErr) {
			t.Fatalf("err = %v, want %v", err, tc.runErr)
		}
		return
	}
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != constants.ExitCodeWorkloadFailure {
		t.Fatalf("err = %v, want exit %d", err, constants.ExitCodeWorkloadFailure)
	}
	if strings.Contains(exit.Msg, "\n") {
		t.Fatalf("message %q spans lines", exit.Msg)
	}
}

func TestAnOrdinaryRunThatLosesItsEngineExits1(t *testing.T) {
	for _, tc := range lostEngineCases() {
		t.Run(tc.name, func(t *testing.T) {
			err := resolveRunCompletionError(tc.runErr, tc.outcome, true, scenario.Params{WorkloadType: "write"})
			checkLostEngineExit(t, tc, err)
		})
	}
}

func TestAReplayThatLosesItsEngineExits1(t *testing.T) {
	for _, tc := range lostEngineCases() {
		t.Run(tc.name, func(t *testing.T) {
			outcome := tc.outcome
			// Every step has results, so the step count passes and only the lost engine can fail it.
			outcome.SummaryRead = true
			outcome.StepsWithResults = 1
			// finishReplay passes a confirmed stop at the deadline as autoTerminated.
			autoTerminated := outcome.AutoTerminated && outcome.AutoTerminateStop == autoTerminateStopConfirmed
			checkLostEngineExit(t, tc, resolveReplayRunError(tc.runErr, autoTerminated, 1, outcome))
		})
	}
}

// A lost engine is not a phase that all failed: the tracker could not show the phase finished.
func TestAllFailedPhasesStillExit1WithoutALostEngine(t *testing.T) {
	outcome := autoResultsOutcome{
		Tracker:         &portcheck.RunResult{FinalState: constants.StateCompleted},
		AllFailedPhases: []summary.AllFailedPhase{{Label: "Create", FailureCount: 3}},
	}
	err := resolveOrdinaryRunError(nil, outcome)
	var exit *ExitCodeError
	if !errors.As(err, &exit) || !strings.Contains(exit.Msg, "phase Create failed") {
		t.Fatalf("err = %v", err)
	}
	outcome.TrackerErr = errors.New("completion tracker unavailable for 2m0s")
	err = resolveOrdinaryRunError(nil, outcome)
	if !errors.As(err, &exit) || strings.Contains(exit.Msg, "phase Create") ||
		!strings.Contains(exit.Msg, lostTrackerMsg) {
		t.Fatalf("lost engine: err = %v", err)
	}
}

// Shutdown and resource-finalization errors after a complete fetch are not exit causes.
func TestAKillAfterACompleteFetchKeepsExit0(t *testing.T) {
	outcome := autoResultsOutcome{
		Tracker:     &portcheck.RunResult{FinalState: constants.StateCompleted},
		ShutdownErr: errors.New("shutdown: connect: connection refused"),
	}
	outcome.Lifecycle.Removal.Err = errors.New("container not found")
	if err := resolveRunCompletionError(nil, outcome, true, scenario.Params{WorkloadType: "write"}); err != nil {
		t.Fatalf("err = %v", err)
	}
	if err := resolveReplayRunError(nil, false, 1, autoResultsOutcome{
		Tracker: outcome.Tracker, ShutdownErr: outcome.ShutdownErr, SummaryRead: true, StepsWithResults: 1,
	}); err != nil {
		t.Fatalf("replay: err = %v", err)
	}
}

// An Error: line names the first causes of a joined error and counts the rest, however deeply the
// errors are joined; the full error goes to spt.log.
func TestALongJoinedErrorIsCountedOnOneLine(t *testing.T) {
	var lost []error
	for i := 1; i <= 5; i++ {
		lost = append(lost, &results.FetchTransportError{StepID: "w-001", Artifact: fmt.Sprintf("a%d", i), Err: errors.New("connection refused")})
	}
	got := oneLineError(errors.Join(errors.New("first\nsecond"), errors.Join(lost...)))
	want := "first; second; step w-001: a1: connection refused; step w-001: a2: connection refused; and 3 more (see spt.log)"
	if got != want {
		t.Fatalf("oneLineError = %q, want %q", got, want)
	}
}

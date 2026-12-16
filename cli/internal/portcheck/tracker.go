package portcheck

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/internal/results"
)

// RunTracker polls the Spt API to detect run and step completion.
type RunTracker struct {
	Client               *SptAPIClient
	HTTPClient           *http.Client
	PollInterval         time.Duration
	IdleGrace            time.Duration
	StartupTimeout       time.Duration
	UnavailableTimeout   time.Duration
	StableConfirmations  int // consecutive confirmations for a step file to be considered stable
	Clock                Clock
	ExpectedRunID        int64
	lastJSONTimestamp    int64
	seenActive           bool
	Debug                bool
	RequireTerminalState bool
}

// SetExpectedRunID binds status and metrics evidence to one preallocated run.
// A zero value retains the legacy unbound behavior for non-verification callers.
func (t *RunTracker) SetExpectedRunID(runID int64) {
	t.ExpectedRunID = runID
}

// NewRunTracker constructs a tracker with sensible defaults.
func NewRunTracker(baseURL string) *RunTracker {
	api := NewSptAPIClient(baseURL, DefaultHTTPTimeout)
	return &RunTracker{
		Client: api,
		HTTPClient: &http.Client{
			Timeout:       DefaultHTTPTimeout,
			Transport:     redirectsAsAnswers(nil),
			CheckRedirect: noRedirects,
		},
		PollInterval:        constants.AutoResultsTrackerPollInterval,
		IdleGrace:           constants.AutoResultsTrackerIdleGrace,
		StartupTimeout:      constants.AutoResultsStartupTimeout,
		UnavailableTimeout:  constants.AutoResultsUnavailableTimeout,
		StableConfirmations: constants.AutoResultsTrackerStableConfirmations,
		Clock:               api.Clock,
	}
}

// StepLifecycle remains an alias for compatibility with existing tracker consumers.
type StepLifecycle = results.StepLifecycle

// StepLifecyclePlanned and the constants in this block define stable per-step lifecycle states.
const (
	StepLifecyclePlanned    = results.StepLifecyclePlanned
	StepLifecycleStarted    = results.StepLifecycleStarted
	StepLifecycleCompleted  = results.StepLifecycleCompleted
	StepLifecycleFailed     = results.StepLifecycleFailed
	StepLifecycleNotStarted = results.StepLifecycleNotStarted
)

// StepCompletion represents lifecycle and completion info for one step.
type StepCompletion struct {
	StepID      string
	Lifecycle   StepLifecycle
	Planned     bool
	Started     bool
	Completed   bool
	Failed      bool
	CompletedAt time.Time
}

// RunResult summarizes the outcome of WaitForCompletion.
type RunResult struct {
	FinalState      string
	RunID           int64
	FailureStepID   string
	FailureCategory string
	FailureMessage  string
	Steps           map[string]StepCompletion
	UsedIdle        bool // true if idle fallback was used
}

type stepProbe struct {
	seenSize    int64
	seenMod     string
	okCount     int
	started     bool
	failed      bool
	completed   bool
	completedAt time.Time
}

// OwnedRunLostError reports that the engine no longer reports the owned run: after the run was
// seen, /status answered with another run ID, with none, or IDLE. The engine binds /status to a run
// before accepting it and keeps that binding through every terminal state, so only a restarted
// engine (IDLE with no run ID) or a replacing run drops it.
type OwnedRunLostError struct {
	ExpectedRunID int64
	State         string
	ObservedRunID int64
}

func (e *OwnedRunLostError) Error() string {
	observed := ""
	if e.ObservedRunID != 0 {
		observed = strconv.FormatInt(e.ObservedRunID, 10)
	}
	return "the engine " + OwnedRunLostReason(strconv.FormatInt(e.ExpectedRunID, 10), e.State, observed)
}

// OwnedRunLostReason describes what the engine reports instead of the owned run. An empty
// observedRunID means the status carried no run ID. Messages that name their own engine share it.
func OwnedRunLostReason(expectedRunID, state, observedRunID string) string {
	observed := "with no run ID"
	if observedRunID != "" {
		observed = "with run " + observedRunID
	}
	return fmt.Sprintf("no longer reports run %s (it reports %s %s): it was restarted, or another run replaced it",
		expectedRunID, state, observed)
}

// WaitForCompletion polls until the run is terminal or all steps are confirmed complete.
func (t *RunTracker) WaitForCompletion(ctx context.Context, stepIDs []string) (*RunResult, error) {
	if t.Client == nil {
		return nil, fmt.Errorf("nil client")
	}

	stepState := make(map[string]*stepProbe, len(stepIDs))
	for _, id := range stepIDs {
		stepState[id] = &stepProbe{}
	}

	idleSince := time.Time{}
	unavailableSince := time.Time{}
	terminalStatusUnavailableSince := time.Time{}
	lastIncompatibleState := ""
	lastIncompatibleRunID := int64(0)
	// seenOwnedRun is per wait: the engine has answered for the owned run at least once.
	seenOwnedRun := false
	// lostBeforeSeen is the latest status mismatch seen before the owned run, which the bounds wrap.
	var lostBeforeSeen error
	startupSince := t.Clock.Now()
	t.seenActive = false
	t.lastJSONTimestamp = 0
	final := &RunResult{Steps: make(map[string]StepCompletion, len(stepIDs))}

	for {
		select {
		case <-ctx.Done():
			return populateStepLifecycles(final, stepState, stepIDs), ctx.Err()
		case <-t.Clock.After(t.PollInterval):
		}

		// 1) Check run state
		status, observed, terminal, trackerAvailable, matchingStateValid, statusMismatch := t.checkRunState(ctx)
		state := status.State
		if t.Debug {
			logging.LogDebug("auto-results", "poll",
				"state", state,
				"seen_active", t.seenActive,
				"terminal", terminal,
				"status_mismatch", statusMismatch)
		}
		if matchingStateValid && t.ExpectedRunID > 0 {
			seenOwnedRun = true
			lostBeforeSeen = nil
		}
		if statusMismatch {
			lost := &OwnedRunLostError{ExpectedRunID: t.ExpectedRunID, State: observed.State, ObservedRunID: observed.RunID}
			if seenOwnedRun {
				return populateStepLifecycles(final, stepState, stepIDs), lost
			}
			lostBeforeSeen = lost
		}
		pending := statusMismatch || (lostBeforeSeen != nil && !seenOwnedRun)
		if state != "" {
			final.FinalState = state
			final.RunID = status.RunID
			if state == constants.StateFailed {
				final.FailureStepID = status.StepID
				final.FailureCategory = status.Category
				final.FailureMessage = status.Message
			} else {
				// The engine's status carrier may retain its configured placeholder
				// step ID after a successful run. Failure attribution belongs only
				// to FAILED states and must not leak into successful evidence.
				final.FailureStepID = ""
				final.FailureCategory = ""
				final.FailureMessage = ""
			}
		}
		if current, ok := stepState[status.StepID]; ok {
			current.started = true
			if state == constants.StateFailed {
				current.failed = true
			}
		}
		if t.RequireTerminalState {
			if matchingStateValid {
				terminalStatusUnavailableSince = time.Time{}
				lastIncompatibleState = ""
				lastIncompatibleRunID = 0
			} else if terminalStatusUnavailableSince.IsZero() {
				terminalStatusUnavailableSince = t.Clock.Now()
			} else {
				unavailableTimeout := t.UnavailableTimeout
				if unavailableTimeout <= 0 {
					unavailableTimeout = constants.AutoResultsUnavailableTimeout
				}
				if t.Clock.Now().Sub(terminalStatusUnavailableSince) >= unavailableTimeout {
					message := fmt.Sprintf("matching status for expected run %d unavailable for %s",
						t.ExpectedRunID, unavailableTimeout)
					if lastIncompatibleState != "" {
						message += fmt.Sprintf("; last incompatible state %q for run %d",
							lastIncompatibleState, lastIncompatibleRunID)
					}
					if lostBeforeSeen != nil {
						return populateStepLifecycles(final, stepState, stepIDs), fmt.Errorf("%s: %w", message, lostBeforeSeen)
					}
					return populateStepLifecycles(final, stepState, stepIDs), errors.New(message)
				}
			}
			if observed.State != "" && !matchingStateValid {
				lastIncompatibleState = observed.State
				lastIncompatibleRunID = observed.RunID
			}
		}

		// 2) Probe steps
		allDone := true
		for id, st := range stepState {
			if st.completed {
				continue
			}
			done, size, mod, probeAvailable, err := t.probeStepFile(ctx, id)
			if probeAvailable && !pending {
				trackerAvailable = true
			}
			if err != nil {
				logging.LogDebug("tracker", "probe error", "stepId", id, "error", err.Error())
			}
			if done && size > 0 {
				if !pending {
					t.seenActive = true
				}
				st.started = true
				if st.okCount == 0 {
					st.seenSize = size
					st.seenMod = mod
					st.okCount = 1
				} else if size == st.seenSize && mod == st.seenMod {
					st.okCount++
				} else {
					// size changed; reset confirmation counter
					st.seenSize = size
					st.seenMod = mod
					st.okCount = 1
				}
				if st.okCount >= t.StableConfirmations {
					st.completed = true
					st.completedAt = t.Clock.Now()
				}
			} else {
				st.okCount = 0
			}

			if !st.completed {
				allDone = false
			}
			if t.Debug {
				logging.LogDebug("auto-results", "step",
					"id", id, "done", st.completed, "ok_count", st.okCount, "size", st.seenSize)
			}
		}

		// 3) Idle fallback when /run is not available
		usedIdle, isIdle, idleAvailable, matchedOwnedMetrics := t.checkIdle(ctx)
		// Verification proves the run only through its structured status, so metrics do not count there.
		if matchedOwnedMetrics && !t.RequireTerminalState {
			seenOwnedRun = true
			lostBeforeSeen = nil
		}
		pending = statusMismatch || (lostBeforeSeen != nil && !seenOwnedRun)
		if idleAvailable && !pending {
			trackerAvailable = true
		}
		if t.Debug {
			logging.LogDebug("auto-results", "idle_check", "used", usedIdle, "is_idle", isIdle)
		}
		if !t.RequireTerminalState && !pending && usedIdle && isIdle {
			if idleSince.IsZero() {
				idleSince = t.Clock.Now()
			}
			if t.Clock.Now().Sub(idleSince) >= t.IdleGrace {
				final.FinalState = constants.StateIdle
				final.UsedIdle = true
				terminal = true
			}
		} else {
			idleSince = time.Time{}
		}
		if t.Debug {
			logging.LogDebug("auto-results", "idle_probe",
				"used", usedIdle,
				"since", idleSince,
				"grace", t.IdleGrace,
				"terminal", terminal,
				"all_done", allDone)
		}

		// A healthy but slow run may remain in one state indefinitely. Bound only
		// continuous loss of every API signal, not the valid run duration.
		if trackerAvailable {
			unavailableSince = time.Time{}
		} else if unavailableSince.IsZero() {
			unavailableSince = t.Clock.Now()
		} else {
			unavailableTimeout := t.UnavailableTimeout
			if unavailableTimeout <= 0 {
				unavailableTimeout = constants.AutoResultsUnavailableTimeout
			}
			if t.Clock.Now().Sub(unavailableSince) >= unavailableTimeout {
				if lostBeforeSeen != nil {
					return populateStepLifecycles(final, stepState, stepIDs), fmt.Errorf(
						"completion tracker unavailable for %s: %w", unavailableTimeout, lostBeforeSeen)
				}
				return populateStepLifecycles(final, stepState, stepIDs), fmt.Errorf(
					"completion tracker unavailable for %s", unavailableTimeout)
			}
		}

		// Before the engine has exposed real activity, healthy but empty APIs do
		// not prove that a run ever started. Bound that distinct startup state
		// without imposing any duration cap after the run is active.
		if !t.seenActive && !terminal {
			startupTimeout := t.StartupTimeout
			if startupTimeout <= 0 {
				startupTimeout = constants.AutoResultsStartupTimeout
			}
			if t.Clock.Now().Sub(startupSince) >= startupTimeout {
				if lostBeforeSeen != nil {
					return populateStepLifecycles(final, stepState, stepIDs), fmt.Errorf(
						"completion tracker observed no run activity for %s: %w", startupTimeout, lostBeforeSeen)
				}
				return populateStepLifecycles(final, stepState, stepIDs), fmt.Errorf(
					"completion tracker observed no run activity for %s", startupTimeout)
			}
		}

		// Verification requires the matching structured status carrier. Stable
		// files and idle metrics remain useful lifecycle evidence, but cannot
		// substitute for COMPLETED/FAILED/STOPPED or its primary terminal cause.
		if t.RequireTerminalState {
			if terminal && isStructuredTerminalState(final.FinalState) {
				if final.FinalState == constants.StateCompleted {
					markStepsCompleted(stepState, t.Clock.Now())
				}
				break
			}
			continue
		}
		if terminal || (!pending && len(stepState) > 0 && allDone) {
			if terminal && final.FinalState == constants.StateCompleted {
				markStepsCompleted(stepState, t.Clock.Now())
			}
			break
		}
	}

	return populateStepLifecycles(final, stepState, stepIDs), nil
}

func markStepsCompleted(stepState map[string]*stepProbe, completedAt time.Time) {
	for _, st := range stepState {
		st.started = true
		st.completed = true
		if st.completedAt.IsZero() {
			st.completedAt = completedAt
		}
	}
}

func populateStepLifecycles(final *RunResult, stepState map[string]*stepProbe, stepIDs []string) *RunResult {
	terminalStepIndex := -1
	for index, id := range stepIDs {
		if id == final.FailureStepID {
			terminalStepIndex = index
			break
		}
	}
	for index, id := range stepIDs {
		st := stepState[id]
		lifecycle := StepLifecyclePlanned
		switch {
		case st.completed:
			lifecycle = StepLifecycleCompleted
		case st.failed || (final.FinalState == constants.StateFailed && id == final.FailureStepID):
			lifecycle = StepLifecycleFailed
		case st.started || (terminalStepIndex >= 0 && index <= terminalStepIndex):
			lifecycle = StepLifecycleStarted
		case final.FinalState == constants.StateStopped:
			// Stop-only has no failure step ID. Any planned step which the
			// tracker never observed starting is consequently not started.
			lifecycle = StepLifecycleNotStarted
		case terminalStepIndex >= 0 && index > terminalStepIndex && final.FinalState == constants.StateFailed:
			lifecycle = StepLifecycleNotStarted
		}
		final.Steps[id] = StepCompletion{
			StepID: id, Lifecycle: lifecycle, Planned: true, Started: st.started || lifecycle == StepLifecycleStarted ||
				lifecycle == StepLifecycleCompleted || lifecycle == StepLifecycleFailed,
			Completed: st.completed, Failed: lifecycle == StepLifecycleFailed, CompletedAt: st.completedAt,
		}
	}
	return final
}

func (t *RunTracker) checkRunState(ctx context.Context) (status, observed terminalStatus, terminal, available, matchingStateValid, statusMismatch bool) {
	// New contract: rely on /status only and retain its structured terminal cause.
	st, err := t.Client.getStatusDetail(ctx)
	if err != nil {
		return terminalStatus{}, terminalStatus{}, false, false, false, false
	}
	if t.ExpectedRunID > 0 && st.RunID != t.ExpectedRunID {
		// The endpoint answered, but it describes a restarted (IDLE, no run ID) or
		// another run. That is not availability for this run, nor its activity or end.
		return terminalStatus{}, st, false, false, false, true
	}
	switch st.State {
	case constants.StateRunning:
		t.seenActive = true
		return st, st, false, true, true, false
	case constants.StateStarting, constants.StateInitializing:
		// A matching structured startup state proves that the submitted run
		// exists even before it has emitted operations or step files.
		t.seenActive = true
		return st, st, false, true, true, false
	case constants.StateIdle:
		return st, st, !t.RequireTerminalState && t.seenActive, true, !t.RequireTerminalState, false
	case constants.StateCompleted, constants.StateFailed, constants.StateStopped:
		return st, st, true, true, true, false
	default:
		return st, st, false, false, false, false
	}
}

func isStructuredTerminalState(state string) bool {
	switch state {
	case constants.StateCompleted, constants.StateFailed, constants.StateStopped:
		return true
	default:
		return false
	}
}

// checkIdle tries to infer idle state via /metrics when /run is absent or unhelpful.
// Returns (usedIdleProbe, currentlyIdle, APIAvailable, matchedExpectedRunMetrics).
func (t *RunTracker) checkIdle(ctx context.Context) (bool, bool, bool, bool) {
	steps, err := t.Client.getMetricsJSON(ctx)
	if err != nil {
		return false, false, false, false
	}
	if len(steps) == 0 {
		// An endpoint with no steps is an idle signal in single-host runs after we've
		// observed activity. With an expected run it names no run, so it proves nothing.
		if t.ExpectedRunID > 0 {
			return true, false, false, false
		}
		return true, t.seenActive, true, false
	}
	if t.ExpectedRunID > 0 {
		matching := steps[:0]
		for _, step := range steps {
			if int64(step.RunID) == t.ExpectedRunID {
				matching = append(matching, step)
			}
		}
		steps = matching
		if len(steps) == 0 {
			// An idle sample or another run's retained metrics is neither activity,
			// an idle signal, nor availability for the expected run.
			return true, false, false, false
		}
	}
	t.seenActive = true
	// Aggregate across steps
	var maxTS int64
	var sumRates float64
	hasTerminal := false
	for _, s := range steps {
		if s.Timestamp > maxTS {
			maxTS = s.Timestamp
		}
		sumRates += s.Operations.SuccessRateLast
		sumRates += s.Bandwidth.BytesRateLast
		if s.Terminal {
			hasTerminal = true
		}
	}
	// Idle if no rates and timestamp unchanged since last check
	unchanged := (maxTS == t.lastJSONTimestamp && t.lastJSONTimestamp != 0)
	t.lastJSONTimestamp = maxTS
	matched := t.ExpectedRunID > 0
	// Prefer explicit terminal flag when present, keep legacy heuristic as fallback
	if (hasTerminal && sumRates == 0 && unchanged) || (sumRates == 0 && unchanged) {
		return true, true, true, matched
	}
	return true, false, true, matched
}

// probeStepFile checks if metrics.total.csv exists for a step using HEAD and returns its size and last-modified when available.
func (t *RunTracker) probeStepFile(ctx context.Context, stepID string) (bool, int64, string, bool, error) {
	u, err := url.Parse(t.Client.BaseURL)
	if err != nil {
		return false, 0, "", false, err
	}
	u.Path = path.Join(u.Path, "/logs/", stepID, "metrics.FileTotal")

	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u.String(), nil)
	if err != nil {
		return false, 0, "", false, fmt.Errorf("create request: %w", err)
	}
	resp, err := t.HTTPClient.Do(req)
	if err != nil {
		return false, 0, "", false, fmt.Errorf("http do: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return false, 0, "", false, nil
	}
	// Parse Content-Length and Last-Modified headers
	var size int64
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		if n, perr := strconv.ParseInt(strings.TrimSpace(cl), 10, 64); perr == nil {
			size = n
		}
	}
	lm := resp.Header.Get("Last-Modified")
	return true, size, lm, true, nil
}

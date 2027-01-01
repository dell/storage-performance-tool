/*
Copyright © 2025 Dell Technologies
*/
//revive:disable:package-comments
package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/dell/storage-performance-tool/cli/internal/config"
	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/deletemetrics"
	"github.com/dell/storage-performance-tool/cli/internal/driverstats"
	"github.com/dell/storage-performance-tool/cli/internal/engineinfo"
	"github.com/dell/storage-performance-tool/cli/internal/hostparse"
	"github.com/dell/storage-performance-tool/cli/internal/integrity"
	"github.com/dell/storage-performance-tool/cli/internal/integrityplan"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/internal/nicplan"
	"github.com/dell/storage-performance-tool/cli/internal/poolsizing"
	"github.com/dell/storage-performance-tool/cli/internal/portcheck"
	"github.com/dell/storage-performance-tool/cli/internal/preflight"
	"github.com/dell/storage-performance-tool/cli/internal/results"
	"github.com/dell/storage-performance-tool/cli/internal/results/summary"
	"github.com/dell/storage-performance-tool/cli/internal/runcontrol"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/secretmask"
	"github.com/dell/storage-performance-tool/cli/internal/sizeparse"
	"github.com/dell/storage-performance-tool/cli/internal/terminal"
	"github.com/dell/storage-performance-tool/cli/internal/workload"
	"github.com/dell/storage-performance-tool/cli/tui"
	"github.com/dell/storage-performance-tool/cli/tui/headless"
	"github.com/spf13/cobra"
)

// skipImagePullMessage is what spt run and spt replay print when --skip-image-pull or
// SPT_SKIP_IMAGE_PULL is set. The skip only spares the pull of an image that is already present:
// every engine launch route still pulls a missing non-dev image (cli/README.md, image pull control).
const skipImagePullMessage = "Skipping the engine image pull when the image is present; a missing non-dev engine image is still pulled before the engine starts."

// skipImagePullFlagHelp is the --skip-image-pull help text shared by spt run and spt replay.
const skipImagePullFlagHelp = "Skip the engine image pull when the image is present locally; a missing non-dev image is still pulled, and spt_dev images are never pulled (env: SPT_SKIP_IMAGE_PULL)"

const (
	flagSkipImagePull         = "skip-image-pull"
	flagSptImage              = "spt-image"
	flagAttachExistingWorkers = "attach-existing"
	flagReadShuffle           = "shuffle"
	flagReadShuffleBatchSize  = "shuffle-batch-size"
	flagRandomObjects         = "random-objects"
	flagReadPhasePauseSeconds = "read-phase-pause-seconds"
	flagEngineOverride        = "engine-override"
	flagPrefixShards          = "prefix-shards"
	flagBucketCount           = "bucket-count"
	targetBucketCountPath     = "storage.targetBucket.count"
	flagProvisionTargetBucket = "provision-target-bucket"
	flagBucketMetrics         = "bucket-metrics"
	flagCreatePrefix          = "create-prefix"
	flagRMIRegistryPort       = "rmi-registry-port"
	rmiRegistryPortUsage      = "Engine RMI registry port on every host; give each concurrent spt run on the same hosts, with or without a local worker, its own --rmi-registry-port and --api-port"
	rmiPortStartUsage         = "No effect; kept for compatibility (the engine serves RMI on the registry port)"
	rmiPortCountUsage         = "No effect; kept for compatibility"
	flagInterfaces            = "interfaces"
	flagHostInterfaces        = "host-interfaces"
	itemNamingShardsPath      = "item.naming.shards"
	prefixShardsAuto          = -1
	deleteAllDiscoveredLabel  = "all discovered identities (unbounded)"
	createPrefixDeprecation   = "it never had an effect and will be removed in the next minor release; " +
		"spt provisions target buckets by default (see --provision-target-bucket)"
)

const (
	flagOutputDir        = "output-dir"
	outputDirDeprecation = "it never had an effect; spt run writes results under --results-dir (default ./results)"
)

// resolvePortConflictFunc is a test seam for port conflict resolution.
// In production it points to portcheck.ResolvePortConflict; tests can override.
var resolvePortConflictFunc = portcheck.ResolvePortConflict

// portConflictStdinIsTerminal is a test seam: whether an operator can answer
// the port-conflict prompt on stdin.
var portConflictStdinIsTerminal = terminal.StdinIsTerminal

// validateRunWorkloadTypeFunc keeps command-path tests behind the same workload gate as
// production while allowing prerelease workload slices to exercise later safety seams.
var validateRunWorkloadTypeFunc = ValidateWorkloadType

var shouldRunHeadlessForRun = shouldRunHeadless

type autoResultsRunTracker interface {
	WaitForCompletion(context.Context, []string) (*portcheck.RunResult, error)
	SetDebug(bool)
	SetExpectedRunID(int64)
	SetRequireTerminalState(bool)
}

type runTrackerAdapter struct {
	*portcheck.RunTracker
}

func (r *runTrackerAdapter) SetDebug(debug bool) {
	r.Debug = debug
}

func (r *runTrackerAdapter) SetRequireTerminalState(required bool) {
	r.RequireTerminalState = required
}

type autoResultsFetcher interface {
	FetchArtifactsForSteps(context.Context, []string) (*results.Manifest, error)
}

type fetcherAdapter struct {
	*results.Fetcher
}

// autoResultsOutcome combines the shared lifecycle result with integrity-specific evidence.
type autoResultsOutcome struct {
	Lifecycle            runcontrol.Outcome
	Tracker              *portcheck.RunResult
	TrackerErr           error
	ArtifactErr          error
	DeleteMetricsErr     error
	DeleteTerminalErr    error
	Finalization         *integrity.FinalizeOutcome
	FinalizationErr      error
	ObservedCorruptCount *int64
	CorruptionMetricsErr error
	SummaryErr           error
	ShutdownErr          error
	StepIDs              []string
	AllFailedPhases      []summary.AllFailedPhase
	SummaryRead          bool
	StepsWithResults     int
	// AutoTerminated marks a run that the auto-terminate deadline ended: the
	// monitor stopped tracking on the run session's stop request and asked the
	// engine to stop the run. AutoTerminateStop says how that stop ended.
	AutoTerminated    bool
	AutoTerminateStop autoTerminateStopResult
	// Interrupted marks a run whose tracking Ctrl-C or a cancelled parent context ended, other
	// than at the auto-terminate deadline. It stays set when a later reconciliation clears
	// TrackerErr.
	Interrupted bool

	// LiveCorruptionUnobserved marks a completed verification READ that the live step list never
	// showed, on a run without --allow-empty-selection: its corruption count is unknown, so only an
	// empty selection proven by finalization may pass it, and no count is taken from its files.
	LiveCorruptionUnobserved bool
	// ProducerRecovered marks a LIST or CREATE step that the live step list never showed and whose
	// files were fetched because the tracker says it completed. It records the route only: no exit
	// rule reads it, because every route passes a non-empty selection only when every selected
	// object verified.
	ProducerRecovered bool
}

type postRunBudgets struct {
	Artifacts      time.Duration
	CancelSalvage  time.Duration
	Shutdown       time.Duration
	PreparedInputs time.Duration
	Summary        time.Duration
}

var autoResultsPhaseBudgets = postRunBudgets{
	Artifacts:      constants.AutoResultsArtifactTimeout,
	CancelSalvage:  constants.AutoResultsCancelCleanupTimeout,
	Shutdown:       constants.AutoResultsShutdownTimeout,
	PreparedInputs: constants.ContainerCleanupTimeout,
	Summary:        constants.AutoResultsSummaryTimeout,
}

// autoResultsMonitor separates monitor construction from the launch boundary.
// No engine evidence is consumed until Arm is called.
type autoResultsMonitor struct {
	done        chan autoResultsOutcome
	armed       chan struct{}
	armAck      chan struct{}
	armOnce     sync.Once
	cleanupOnly atomic.Bool
	cancel      context.CancelFunc
	sessionMu   sync.RWMutex
	session     *runcontrol.Session
}

func (m *autoResultsMonitor) Arm() {
	if m == nil {
		return
	}
	m.armOnce.Do(func() { close(m.armed) })
	if m.armAck != nil {
		<-m.armAck
	}
}

func (m *autoResultsMonitor) Cancel() {
	if m == nil {
		return
	}
	resolveCleanupOnly := false
	m.armOnce.Do(func() {
		m.cleanupOnly.Store(true)
		resolveCleanupOnly = true
	})
	if m.cancel != nil {
		m.cancel()
	}
	if resolveCleanupOnly && m.armed != nil {
		close(m.armed)
	}
}

// BindSession connects tracker completion to presentation adapters without
// transferring resource-disposal authority away from the run session.
func (m *autoResultsMonitor) BindSession(session *runcontrol.Session) {
	if m == nil {
		return
	}
	m.sessionMu.Lock()
	m.session = session
	m.sessionMu.Unlock()
}

// hasSummarizableEvidence reports whether the results root holds anything the
// run summary loads: the results manifest or the engine identity manifest. A
// root that cannot be inspected counts as having evidence, so the summary step
// runs and reports the problem itself.
func hasSummarizableEvidence(root string) bool {
	for _, name := range []string{constants.ResultsManifestFileName, constants.EngineInfoManifestName} {
		if _, err := os.Stat(filepath.Join(root, name)); !errors.Is(err, fs.ErrNotExist) {
			return true
		}
	}
	return false
}

// provenNotSubmitted reports that the bound session never dispatched POST /run.
// Without a bound session the monitor cannot tell, so it reports false and the
// caller keeps the conservative cleanup.
func (m *autoResultsMonitor) provenNotSubmitted() bool {
	if m == nil {
		return false
	}
	m.sessionMu.RLock()
	session := m.session
	m.sessionMu.RUnlock()
	return session != nil && session.SubmissionState() == runcontrol.SubmissionNotSubmitted
}

// autoTerminateStopResult is how the monitor's auto-terminate stop ended.
type autoTerminateStopResult int

const (
	// autoTerminateStopConfirmed: the run reached a terminal state after the
	// stop. The zero value means the deadline did not stop the run.
	autoTerminateStopConfirmed autoTerminateStopResult = iota + 1
	// autoTerminateRunAlreadyEnded: the stop found no active run, and the run
	// had ended on its own; the normal exit rules apply.
	autoTerminateRunAlreadyEnded
	// autoTerminateStopUnconfirmed: the stop failed, or the run reported no
	// terminal state after it; the results may be partial.
	autoTerminateStopUnconfirmed
)

// stoppedAtDeadline reports a run that auto-terminate stopped, with the stop
// confirmed.
func (o autoResultsOutcome) stoppedAtDeadline() bool {
	return o.AutoTerminated && o.AutoTerminateStop == autoTerminateStopConfirmed
}

// workloadStopRequested returns the bound session's stop-request channel, or
// nil when no session is bound.
func (m *autoResultsMonitor) workloadStopRequested() <-chan struct{} {
	if m == nil {
		return nil
	}
	m.sessionMu.RLock()
	session := m.session
	m.sessionMu.RUnlock()
	return session.WorkloadStopRequested()
}

func (m *autoResultsMonitor) markWorkloadTerminal() {
	if m == nil {
		return
	}
	m.sessionMu.RLock()
	session := m.session
	m.sessionMu.RUnlock()
	if session != nil {
		session.MarkWorkloadTerminal()
	}
}

// autoResultsRequiresTerminalState reports whether completion waits for the engine's final state
// rather than a stable totals file. A verification run needs it for its outcome; every other run
// but LIST needs it because the engine writes or merges step files after the totals row (see
// scenario.EngineFinalStateRequired), so a fetch on stable totals races that write. A distributed
// LIST waits only when it persists op traces.
func autoResultsRequiresTerminalState(verificationRun bool, metadata *runMetadata) bool {
	if verificationRun {
		return true
	}
	if metadata == nil {
		return false
	}
	distributed := metadata.MultiHost != nil && metadata.MultiHost.Enabled && metadata.readyHosts != 1
	return scenario.EngineFinalStateRequired(distributed, metadata.WorkloadType, metadata.engineOverrides)
}

func configureAutoResultsTracker(tracker autoResultsRunTracker, expectedRunID int64, debug, requireTerminal bool) {
	tracker.SetExpectedRunID(expectedRunID)
	tracker.SetDebug(debug)
	tracker.SetRequireTerminalState(requireTerminal)
}

func recordTrackedStepLifecycles(metadata *runMetadata, result *portcheck.RunResult) {
	if metadata == nil || result == nil {
		return
	}
	metadata.StepLifecycles = make(map[string]string, len(result.Steps))
	for stepID, step := range result.Steps {
		metadata.StepLifecycles[stepID] = string(step.Lifecycle)
	}
}

func captureStoredDeleteMetrics(
	ctx context.Context,
	baseURL string,
	expectedRunID int64,
	runtimeStepIDs []string,
	metadata *runMetadata,
	observed map[string]*deletemetrics.Metrics,
) (captureErr error) {
	if metadata == nil || metadata.WorkloadType != WorkloadTypeDelete {
		return nil
	}
	defer func() {
		if captureErr != nil {
			metadata.DeleteMetrics = nil
			metadata.DeleteMetricsError = captureErr.Error()
		} else {
			metadata.DeleteMetricsError = ""
		}
	}()
	expectedDeleteSteps, err := bindRuntimeDeleteSteps(metadata.ExpectedStepIDs, runtimeStepIDs)
	if err != nil {
		return fmt.Errorf("capture terminal DELETE metrics: %w", err)
	}
	metadata.DeleteArtifactStepIDs = append([]string(nil), expectedDeleteSteps...)
	expectedContributorIDs, err := expectedMetricContributorIDs(metadata, metricCaptureKindDelete)
	if err != nil {
		return fmt.Errorf("capture terminal DELETE metrics: %w", err)
	}
	captured, err := captureDeleteMetricsFunc(
		ctx, baseURL, expectedRunID, expectedDeleteSteps, expectedContributorIDs,
		len(expectedContributorIDs) == 1, observed)
	if err != nil {
		return fmt.Errorf("capture terminal DELETE metrics: %w", err)
	}
	if len(captured) != len(expectedDeleteSteps) {
		return fmt.Errorf(
			"capture terminal DELETE metrics: captured %d of %d expected steps",
			len(captured), len(expectedDeleteSteps))
	}
	for _, stepID := range expectedDeleteSteps {
		if captured[stepID] == nil {
			return fmt.Errorf("capture terminal DELETE metrics: expected step %q is missing", stepID)
		}
	}
	metadata.DeleteMetrics = captured
	return nil
}

func terminalDeleteOutcomeError(metrics map[string]*deletemetrics.Metrics) error {
	failedSteps := make([]string, 0)
	verificationFailedSteps := make([]string, 0)
	for stepID, metric := range metrics {
		if metric != nil && metric.FailurePolicy.Outcome == deletemetrics.OutcomeFailed {
			if deletemetrics.HasVerificationFailure(metric.Verification) {
				verificationFailedSteps = append(verificationFailedSteps, stepID)
			} else {
				failedSteps = append(failedSteps, stepID)
			}
		}
	}
	if len(failedSteps) == 0 && len(verificationFailedSteps) == 0 {
		return nil
	}
	sort.Strings(failedSteps)
	sort.Strings(verificationFailedSteps)
	parts := make([]string, 0, 2)
	if len(verificationFailedSteps) > 0 {
		parts = append(parts, fmt.Sprintf(
			"DELETE verification failed for step(s): %s",
			strings.Join(verificationFailedSteps, ", ")))
	}
	if len(failedSteps) > 0 {
		parts = append(parts, fmt.Sprintf(
			"DELETE failure policy rejected terminal outcome for step(s): %s",
			strings.Join(failedSteps, ", ")))
	}
	return errors.New(strings.Join(parts, "; "))
}

// captureStoredDriverStats stores the terminal driver statistics of the run's steps. It runs
// for every workload. The steps that ended earlier in the run come from observed, which may be
// nil; the capture made here adds the steps the engine still reports. A refused or failed
// capture stores nothing and records why; it never fails the run, and it is independent of the
// DELETE capture. A capture without statistics is recorded only for a run that selected the
// S3-RDMA driver.
func captureStoredDriverStats(
	ctx context.Context,
	baseURL string,
	expectedRunID int64,
	stepIDs []string,
	metadata *runMetadata,
	observed *driverStatsCollector,
) {
	if metadata == nil {
		return
	}
	metadata.DriverStats = nil
	metadata.DriverStatsError = ""
	// The S3-RDMA driver always reports statistics. The steps the CLI generates for a run that
	// selected it use it, unless the workload has a driver of its own: then no step reports any.
	rdma := strings.EqualFold(strings.TrimSpace(metadata.ScenarioParams.S3Driver), scenario.S3DriverRdma)
	var captured *results.DriverStatsCapture
	var stored map[string]*driverstats.Stats
	expectedContributorIDs, err := expectedMetricContributorIDs(metadata, metricCaptureKindDriverStats)
	if err == nil {
		captured, err = captureDriverStatsFunc(
			ctx, baseURL, expectedRunID, stepIDs, expectedContributorIDs,
			len(expectedContributorIDs) == 1)
	}
	metadata.Preparation = preparationMetadata(observed.preparationsWith(captured), expectedContributorIDs, metadata.NicNodes)
	if err == nil {
		stored, err = observed.withFinal(captured, rdma)
	}
	if err != nil {
		metadata.DriverStatsError = err.Error()
		return
	}
	if len(stored) > 0 {
		metadata.DriverStats = stored
		return
	}
	// A run that selected the S3-RDMA driver and has no statistics must say so: the summary
	// then warns instead of showing nothing about the data path.
	if rdma {
		metadata.DriverStatsError = driverStatsNotReported
	}
}

const (
	metricCaptureKindDelete      = "DELETE"
	metricCaptureKindDriverStats = "driver statistics"
	// driverStatsNotReported is the stored reason when a valid capture held no statistics.
	driverStatsNotReported = "the engine reported no driver statistics"
)

// expectedMetricContributorIDs returns the exact contributor identities a terminal capture must
// find in fleet metrics. kind names the captured value in errors.
func expectedMetricContributorIDs(metadata *runMetadata, kind string) ([]string, error) {
	if metadata == nil {
		return nil, fmt.Errorf("expected %s contributor identity is unavailable", kind)
	}
	if metadata.metricContributors != nil {
		contributorIDs, err := metadata.metricContributors()
		if err != nil {
			return nil, fmt.Errorf("resolve %s contributor identity: %w", kind, err)
		}
		if len(contributorIDs) == 0 {
			return nil, fmt.Errorf("expected %s contributor identity is unavailable", kind)
		}
		return append([]string(nil), contributorIDs...), nil
	}
	if len(metadata.Hosts) == 1 {
		return []string{constants.MetricsLocalContributorID}, nil
	}
	return nil, fmt.Errorf("expected %s contributor identity is unavailable for fleet capture", kind)
}

// bindRuntimeDeleteSteps binds the planned DELETE role to runtime identity by
// stable scenario ordinal. Runtime timestamps may differ from the generated
// plan, so planned IDs must never be used when discovery evidence is present.
func bindRuntimeDeleteSteps(plannedStepIDs, runtimeStepIDs []string) ([]string, error) {
	plannedDeleteNumbers := make([]int, 0, 1)
	plannedDeletes := make([]string, 0, 1)
	for _, stepID := range plannedStepIDs {
		stepID = strings.TrimSpace(stepID)
		if !strings.HasSuffix(strings.ToLower(stepID), "-delete") {
			continue
		}
		number, ok := integrityplan.RuntimeStepNumber(stepID)
		if !ok {
			return nil, fmt.Errorf("planned DELETE step identity %q has no stable ordinal", stepID)
		}
		plannedDeleteNumbers = append(plannedDeleteNumbers, number)
		plannedDeletes = append(plannedDeletes, stepID)
	}
	if len(plannedDeletes) == 0 {
		return nil, fmt.Errorf("expected DELETE step identity is unavailable")
	}
	if len(runtimeStepIDs) == 0 {
		return plannedDeletes, nil
	}
	byNumber := make(map[int]string, len(runtimeStepIDs))
	seen := make(map[string]struct{}, len(runtimeStepIDs))
	for _, stepID := range runtimeStepIDs {
		stepID = strings.TrimSpace(stepID)
		if stepID == "" {
			return nil, fmt.Errorf("runtime step identity is empty")
		}
		if _, duplicate := seen[stepID]; duplicate {
			return nil, fmt.Errorf("runtime step identity %q is duplicated", stepID)
		}
		seen[stepID] = struct{}{}
		number, ok := integrityplan.RuntimeStepNumber(stepID)
		if !ok {
			continue
		}
		if existing, conflict := byNumber[number]; conflict {
			return nil, fmt.Errorf(
				"runtime step identities %q and %q conflict for ordinal %d", existing, stepID, number)
		}
		byNumber[number] = stepID
	}
	bound := make([]string, 0, len(plannedDeletes))
	for i, number := range plannedDeleteNumbers {
		stepID := byNumber[number]
		if stepID == "" {
			return nil, fmt.Errorf("runtime evidence is missing planned DELETE step %q", plannedDeletes[i])
		}
		bound = append(bound, stepID)
	}
	return bound, nil
}

// markDiscoveredStoppedStepsStarted reconciles runtime discovery with a
// STOPPED status carrier. The engine's top-level status may not name the
// scenario step, while metrics discovery only reports steps which actually
// started. Preserve that stronger evidence without inventing downstream work.
func markDiscoveredStoppedStepsStarted(result *portcheck.RunResult, discoveredStepIDs []string) {
	if result == nil || result.FinalState != constants.StateStopped {
		return
	}
	for _, stepID := range discoveredStepIDs {
		step, ok := result.Steps[stepID]
		if !ok || (step.Lifecycle != portcheck.StepLifecycleNotStarted &&
			step.Lifecycle != portcheck.StepLifecyclePlanned) {
			continue
		}
		step.Lifecycle = portcheck.StepLifecycleStarted
		step.Started = true
		result.Steps[stepID] = step
	}
}

func mergeTrackedRunResults(observed, terminal *portcheck.RunResult) *portcheck.RunResult {
	if terminal == nil {
		return observed
	}
	if observed == nil {
		return terminal
	}
	if observed.FinalState == constants.StateFailed && terminal.FinalState != constants.StateFailed {
		terminal.FinalState = observed.FinalState
		terminal.FailureStepID = observed.FailureStepID
		terminal.FailureCategory = observed.FailureCategory
		terminal.FailureMessage = observed.FailureMessage
	}
	if terminal.RunID == 0 {
		terminal.RunID = observed.RunID
	}
	if terminal.Steps == nil {
		terminal.Steps = make(map[string]portcheck.StepCompletion, len(observed.Steps))
	}
	for stepID, prior := range observed.Steps {
		current, ok := terminal.Steps[stepID]
		if !ok || trackedLifecycleRank(prior.Lifecycle) > trackedLifecycleRank(current.Lifecycle) {
			terminal.Steps[stepID] = prior
		}
	}
	return terminal
}

func trackedLifecycleRank(lifecycle portcheck.StepLifecycle) int {
	const (
		lifecycleRankUnknown = iota
		lifecycleRankNotStarted
		lifecycleRankStarted
		lifecycleRankCompleted
		lifecycleRankFailed
	)

	switch lifecycle {
	case portcheck.StepLifecycleFailed:
		return lifecycleRankFailed
	case portcheck.StepLifecycleCompleted:
		return lifecycleRankCompleted
	case portcheck.StepLifecycleStarted:
		return lifecycleRankStarted
	case portcheck.StepLifecycleNotStarted:
		return lifecycleRankNotStarted
	default:
		return lifecycleRankUnknown
	}
}

func (f *fetcherAdapter) FetchArtifactsForSteps(ctx context.Context, stepIDs []string) (*results.Manifest, error) {
	return f.Fetcher.FetchArtifactsForSteps(ctx, stepIDs)
}

var (
	newRunTrackerFunc = func(baseURL string) autoResultsRunTracker {
		return &runTrackerAdapter{portcheck.NewRunTracker(baseURL)}
	}
	// connectMultiHostOrchestratorFunc is a test seam for the command's host
	// orchestration boundary. It keeps routing tests independent of Docker and
	// SSH while production continues to use the concrete orchestrator.
	connectMultiHostOrchestratorFunc = func(ctx context.Context, orchestrator *tui.MultiHostOrchestrator) error {
		return orchestrator.ConnectHosts(ctx)
	}
	// readyHostCountFunc reads how many connected hosts a run launches on. It is a test seam:
	// command tests cannot mark a host ready.
	readyHostCountFunc = func(orchestrator *tui.MultiHostOrchestrator) int {
		return orchestrator.GetReadyHostCount()
	}
	// executionParticipantHostsFunc reads a distributed run's locked execution participants. It is
	// a test seam: command tests cannot start the RMI topology that locks them.
	executionParticipantHostsFunc = func(orchestrator *tui.MultiHostOrchestrator) ([]*tui.HostConnection, bool, error) {
		return orchestrator.GetExecutionParticipantHosts()
	}
	prepareDistributedIntegrityRuntimeIdentityFunc = func(
		ctx context.Context, orchestrator *tui.MultiHostOrchestrator, image string,
	) (tui.DistributedRuntimeIdentityEvidence, error) {
		return orchestrator.PrepareDistributedIntegrityRuntimeIdentity(ctx, image)
	}
	startLocalHeadlessRunFunc     = headless.StartHeadlessModeWithParams
	startMultiHostHeadlessRunFunc = headless.StartHeadlessModeWithOrchestrator
	startLocalTUIRunFunc          = tui.StartTUIWithScenarioRunOptions
	startMultiHostTUIRunFunc      = tui.StartTUIWithMultiHostRunOptions
	startAutoResultsFunc          = startAutoResultsMonitor
	discoverStepIDsFunc           = results.DiscoverStepIDsForRunContext
	discoverFleetStepIDsFunc      = results.DiscoverFleetStepIDsForRunContext
	captureDeleteMetricsFunc      = results.CaptureTerminalDeleteMetricsForRunContext
	observeDeleteMetricsFunc      = results.ObserveTerminalDeleteMetricsForRunContext
	captureDriverStatsFunc        = results.CaptureTerminalDriverStatsForRunContext
	observeDriverStatsFunc        = results.ObserveTerminalDriverStatsForRunContext
	driverStatsCollectInterval    = constants.AutoResultsDriverStatsInterval
	newResultsFetcherFunc         = func(baseURL, outputDir string, secretValues []string) autoResultsFetcher {
		fetcher := results.NewFetcher(baseURL, outputDir)
		fetcher.SecretValues = secretValues
		return &fetcherAdapter{fetcher}
	}
	makeResultsDirFunc           = os.MkdirAll
	archivePreparedRunInputsFunc = archivePreparedRunInputs
	// autoResultsMonitorStartHook, when set by a test, runs at the start of the monitor
	// goroutine, before it waits for Arm. Production leaves it nil.
	autoResultsMonitorStartHook func()
	generateRunSummaryFunc      = generateRunSummary
	requestShutdownAllFunc      = requestShutdownAll
	requestRunStopFunc          = requestRunStop
	// runClosingOut receives spt run's closing auto-terminate line; tests capture it.
	runClosingOut io.Writer = os.Stdout
)

var integrityRuntimeGOOS = runtime.GOOS

const integritySupportedGOOS = "linux"

func prepareExternalItemFilesForRun(params scenario.Params) (scenario.Params, error) {
	if (scenario.IsIntegrityWorkload(params) ||
		(params.WorkloadType == WorkloadTypeDelete && params.ItemsFile != "")) &&
		integrityRuntimeGOOS != integritySupportedGOOS {
		return params, fmt.Errorf(
			"%s is unsupported on %s: crash-durable verification evidence requires "+
				"a parent-directory synchronization primitive; use the Linux CLI",
			params.WorkloadType,
			integrityRuntimeGOOS,
		)
	}
	return scenario.PrepareExternalItemFiles(params)
}

// shouldRunHeadless determines if the application should run in headless mode
func shouldRunHeadless(cmd *cobra.Command) bool {
	// Check if explicitly requested
	if headlessFlag, _ := cmd.Flags().GetBool("headless"); headlessFlag {
		return true
	}

	// Auto-detect TTY availability
	if _, err := os.OpenFile("/dev/tty", os.O_RDWR, 0); err != nil {
		fmt.Fprintln(os.Stderr, "[INFO] No TTY detected, running in headless mode")
		return true
	}

	return false
}

// getAPIPort gets the API port from the command flags with default fallback
func getAPIPort(cmd *cobra.Command) string {
	apiPort := apiPortFlag(cmd)

	// Log deprecation notice if user specifies legacy port
	if apiPort == constants.SptLegacyAPIPort {
		fmt.Printf("Note: spt now defaults to port %s (Spt standard). Using legacy port %s.\n", constants.SptAPIPort, constants.SptLegacyAPIPort)
	}

	return apiPort
}

// apiPortFlag returns the --api-port value, or the Spt standard port when it is unset.
func apiPortFlag(cmd *cobra.Command) string {
	apiPort, _ := cmd.Flags().GetString(flagAPIPort)
	if apiPort == "" {
		apiPort = constants.SptAPIPort // Default to Spt standard port
	}
	return apiPort
}

// shouldUseMultiHostOrchestrator selects the path which manages Docker on the
// configured hosts. A lone remote host must use this path too: the single-host
// runner owns Docker on the CLI/controller host and would otherwise ignore the
// remote HostInfo entirely.
func shouldUseMultiHostOrchestrator(hosts []*hostparse.HostInfo) bool {
	if len(hosts) > 1 {
		return true
	}
	return len(hosts) == 1 && hosts[0] != nil && !hosts[0].IsLocal
}

// deriveBaseURL builds the Spt API base URL for results retrieval.
func deriveBaseURL(apiPort string, hosts []*hostparse.HostInfo) string {
	if len(hosts) == 0 || (len(hosts) == 1 && (hosts[0] == nil || hosts[0].IsLocal)) {
		return fmt.Sprintf("http://localhost:%s", apiPort)
	}
	// The first host is the entry node for both remote single-host and
	// distributed runs.
	entry := hosts[0]
	return fmt.Sprintf("http://%s:%s", entry.Host, apiPort)
}

// startAutoResults kicks off background completion tracking and artifact fetching.
// After successful fetch, optionally requests /shutdown on shutdownHosts, entry first, and waits
// for API linger. The caller leaves attached workers out of shutdownHosts.
// preSummaryHook, if non-nil, runs after shutdown completes but before the run
// summary is generated — see its call site below for why that ordering matters.
func startAutoResultsMonitor(parentCtx context.Context, baseURL, label, resultsDir string, expectedStepIDs []string, expectedRunID int64, debug bool, shutdownHosts []*hostparse.HostInfo, apiPort string, shutdownOn bool, lingerSec int, scenarioPath string, metadata *runMetadata, progressOut io.Writer, summaryOut io.Writer, traceFile string, preSummaryHook func(context.Context), integrityOptions ...*integrity.FinalizeOptions) *autoResultsMonitor {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	monitorCtx, cancel := context.WithCancel(parentCtx)
	done := make(chan autoResultsOutcome, 1)
	monitor := &autoResultsMonitor{
		done: done, armed: make(chan struct{}), armAck: make(chan struct{}), cancel: cancel,
	}
	if progressOut == nil {
		progressOut = os.Stdout
	}
	writeProgress := func(format string, args ...interface{}) {
		_, _ = fmt.Fprintf(progressOut, format, args...)
	}
	// Set up the results root and its staged metadata before the monitor goroutine starts.
	// Every launch begins after this function returns, so this setup happens before the
	// launcher's own metadata writes (such as the engine identity gate's rejection record);
	// everything the goroutine does after it is ordered by monitor.armed.
	writeProgress("Auto-results: monitoring %s for completion...\n", baseURL)
	root := ""
	if metadata != nil && metadata.ResultsRoot != "" {
		root = metadata.ResultsRoot
	} else {
		ts := time.Now().UTC().Format("20060102.150405.000")
		root = filepath.Join(resultsDir, fmt.Sprintf("%s-%s", label, ts))
	}
	writeProgress("Auto-results: will save results under %s\n", root)
	if metadata != nil {
		metadata.ResultsRoot = root
		metadata.BaseURL = baseURL
	}
	var setupErr error
	// ensure results directory exists early so we can stage metadata
	if err := makeResultsDirFunc(root, 0o750); err != nil {
		setupErr = errors.Join(fmt.Errorf("create results directory: %w", err))
		logging.LogError("auto-results", "create results dir", err, "path", root)
	} else if archiveErr := archivePreparedRunInputsFunc(metadata, scenarioPath, root); archiveErr != nil {
		setupErr = errors.Join(fmt.Errorf("archive prepared inputs: %w", archiveErr))
		logging.LogError("auto-results", "archive prepared inputs", archiveErr, "dest", root)
	}
	startHook := autoResultsMonitorStartHook
	go func() {
		outcome := autoResultsOutcome{
			Lifecycle: runcontrol.Outcome{
				Resources: runcontrol.ResourceDispositionUnknown,
			},
			ArtifactErr: setupErr,
		}
		defer func() {
			done <- outcome
			cancel()
		}()
		if startHook != nil {
			startHook()
		}
		<-monitor.armed
		if monitor.armAck != nil {
			close(monitor.armAck)
		}
		// interruptCtx ends on Ctrl-C, unlike monitorCtx, which the
		// auto-terminate stop also cancels.
		interruptCtx := parentCtx
		parentCtx = monitorCtx
		phaseBase := context.WithoutCancel(parentCtx)
		verificationRun := len(integrityOptions) > 0 && integrityOptions[0] != nil
		shutdownPerformed := false
		type reconciliationOutcome struct {
			result *portcheck.RunResult
			err    error
		}
		// startTerminalReconciliation follows the owned run to its terminal
		// state while a stop or shutdown request is in flight.
		startTerminalReconciliation := func(ctx context.Context) <-chan reconciliationOutcome {
			done := make(chan reconciliationOutcome, 1)
			go func() {
				reconciler := newRunTrackerFunc(baseURL)
				configureAutoResultsTracker(reconciler, expectedRunID, debug, true)
				result, err := reconciler.WaitForCompletion(ctx, expectedStepIDs)
				done <- reconciliationOutcome{result: result, err: err}
			}()
			return done
		}
		recordTerminalReconciliation := func(label string, reconciled reconciliationOutcome) {
			if reconciled.result != nil {
				outcome.Tracker = mergeTrackedRunResults(outcome.Tracker, reconciled.result)
			}
			if reconciled.err != nil {
				outcome.TrackerErr = fmt.Errorf("%s terminal reconciliation: %w", label, reconciled.err)
			} else {
				outcome.TrackerErr = nil
			}
		}
		runShutdown := func(reconcileTerminal bool) {
			shutdownPerformed = true
			shutdownCtx, cancelShutdown := context.WithTimeout(phaseBase, autoResultsPhaseBudgets.Shutdown)
			defer cancelShutdown()
			outcome.Lifecycle.Shutdown.Started = true
			writeProgress("Auto-results: requesting shutdown...\n")
			if lingerSec <= 0 {
				lingerSec = int(constants.APILingerDefault / time.Second)
			}

			var reconciliationDone <-chan reconciliationOutcome
			if reconcileTerminal {
				reconciliationDone = startTerminalReconciliation(shutdownCtx)
			}

			outcome.ShutdownErr = requestShutdownAllFunc(
				shutdownCtx, shutdownHosts, apiPort, time.Duration(lingerSec)*time.Second, expectedRunID, debug)
			if reconciliationDone != nil {
				recordTerminalReconciliation("post-shutdown", <-reconciliationDone)
			}
			outcome.Lifecycle.Shutdown = runcontrol.CompletedPhase(outcome.ShutdownErr)
			if outcome.ShutdownErr != nil {
				logging.LogError("auto-results", "shutdown encountered issues", outcome.ShutdownErr)
				writeProgress("Shutdown completed with warnings; see logs for details.\n")
			} else {
				writeProgress("Shutdown completed successfully.\n")
			}
		}
		// stopRunAtAutoTerminate stops the step through DELETE /run on the entry
		// node and reconciles its terminal state. The engines stay up, so the
		// artifacts are fetched in full and the end-of-run shutdown follows only
		// when --shutdown-on-complete asks for it. It uses the shutdown budget.
		// The stop counts only once reconciliation sees a terminal state.
		stopRunAtAutoTerminate := func() autoTerminateStopResult {
			stopCtx, cancelStop := context.WithTimeout(phaseBase, autoResultsPhaseBudgets.Shutdown)
			defer cancelStop()
			writeProgress("Auto-results: stopping run %d through the engine API...\n", expectedRunID)
			reconcileCtx, cancelReconcile := context.WithCancel(stopCtx)
			defer cancelReconcile()
			reconciliationDone := startTerminalReconciliation(reconcileCtx)
			stopped, stopErr := requestRunStopFunc(stopCtx, baseURL, expectedRunID)
			if stopErr != nil {
				// Without an accepted stop the run may not end within the budget.
				cancelReconcile()
			}
			reconciled := <-reconciliationDone
			recordTerminalReconciliation("post-stop", reconciled)
			switch {
			case stopErr != nil:
				// The reconciliation's error is only its own cancellation above.
				outcome.TrackerErr = fmt.Errorf("stop run: %w", stopErr)
				logging.LogError("auto-results", "auto-terminate stop request failed", stopErr)
				writeProgress("Auto-results: the run stop request failed; see logs for details.\n")
				return autoTerminateStopUnconfirmed
			case reconciled.err != nil || reconciled.result == nil:
				if outcome.TrackerErr == nil {
					outcome.TrackerErr = errors.New("post-stop terminal reconciliation: no terminal state")
				}
				writeProgress("Auto-results: the run reported no terminal state after the stop request.\n")
				return autoTerminateStopUnconfirmed
			case !stopped && reconciled.result.FinalState != constants.StateStopped:
				writeProgress("Auto-results: the run had already ended (%s) at the auto-terminate deadline.\n",
					reconciled.result.FinalState)
				return autoTerminateRunAlreadyEnded
			case reconciled.result.FinalState != constants.StateStopped:
				// The run ended on its own while the stop was in flight. The
				// stop still counts as confirmed, so the exit rules stay those
				// of a stopped run; only the wording differs.
				writeProgress("Auto-results: the run had already ended (%s) at the auto-terminate deadline.\n",
					reconciled.result.FinalState)
				return autoTerminateStopConfirmed
			default:
				writeProgress("Auto-results: run stopped.\n")
				return autoTerminateStopConfirmed
			}
		}
		cleanupOnly := monitor.cleanupOnly.Load()
		// A launch that failed before POST /run left no workload to stop and no
		// results to summarize. /shutdown carries no run identity, so posting it
		// would only be refused by hosts without an engine, or stop an engine
		// spt launched for nothing. Removal still runs through the pre-summary hook.
		nothingSubmitted := cleanupOnly && monitor.provenNotSubmitted()
		if cleanupOnly {
			outcome.TrackerErr = monitorCtx.Err()
			writeProgress("Auto-results: launch did not establish trusted evidence; skipping ordinary tracking and finalizing resources.\n")
		} else {
			writeProgress("Auto-results: launch armed for run %d\n", expectedRunID)
			tracker := newRunTrackerFunc(baseURL)
			requireTerminal := autoResultsRequiresTerminalState(verificationRun, metadata)
			configureAutoResultsTracker(tracker, expectedRunID, debug, requireTerminal)
			// Wait for terminal run state; step IDs discovered later via metrics/json
			if len(expectedStepIDs) > 0 {
				writeProgress("Auto-results: expecting %d step(s)\n", len(expectedStepIDs))
			}
			// While we wait, continuously discover step IDs so we have exact IDs on completion
			var discovered []string
			var fleetDiscovered []string
			var mu sync.Mutex
			seen := make(map[string]struct{})
			fleetSeen := make(map[string]struct{})
			driverStats := newDriverStatsCollector(time.Now)
			deleteMetrics := &deleteMetricsCollector{}
			stopCh := make(chan struct{})
			var pollWG sync.WaitGroup
			pollWG.Add(1)
			go func() {
				defer pollWG.Done()
				ticker := time.NewTicker(constants.AutoResultsDiscoveryInterval)
				defer ticker.Stop()
				// Keeps the terminal rows the engine drops a while after their step ends.
				terminalRowsTicker := time.NewTicker(driverStatsCollectInterval)
				defer terminalRowsTicker.Stop()
				for {
					select {
					case <-stopCh:
						return
					case <-parentCtx.Done():
						return
					case <-terminalRowsTicker.C:
						mu.Lock()
						_, runtimeStepIDs := selectResultStepIDs(expectedStepIDs, fleetDiscovered, discovered)
						mu.Unlock()
						// The engine names its rows by the runtime identifiers. Under the planned
						// ones an observation would refuse a finished step as unexpected.
						if len(runtimeStepIDs) > 0 {
							driverStats.observe(parentCtx, baseURL, expectedRunID, runtimeStepIDs, metadata)
							deleteMetrics.observe(parentCtx, baseURL, expectedRunID, runtimeStepIDs, metadata)
						}
					case <-ticker.C:
						discoveryStart := time.Now()
						ids, nodeErr := discoverStepIDsFunc(parentCtx, baseURL, expectedRunID)
						if nodeErr == nil && len(ids) > 0 {
							mu.Lock()
							updated := false
							for _, id := range ids {
								if id == "" {
									continue
								}
								if _, ok := seen[id]; ok {
									continue
								}
								seen[id] = struct{}{}
								discovered = append(discovered, id)
								updated = true
							}
							snapshot := append([]string(nil), discovered...)
							mu.Unlock()
							if debug && updated && len(snapshot) > 0 {
								logging.LogDebug("auto-results", "discover", "steps", strings.Join(snapshot, ","))
							}
						}
						// Also poll fleet endpoint for distributed step IDs
						fids, fleetErr := discoverFleetStepIDsFunc(parentCtx, baseURL, expectedRunID)
						if fleetErr == nil && len(fids) > 0 {
							mu.Lock()
							updated := false
							for _, id := range fids {
								if id == "" {
									continue
								}
								if _, ok := fleetSeen[id]; ok {
									continue
								}
								fleetSeen[id] = struct{}{}
								fleetDiscovered = append(fleetDiscovered, id)
								updated = true
							}
							snapshot := append([]string(nil), fleetDiscovered...)
							mu.Unlock()
							if debug && updated && len(snapshot) > 0 {
								logging.LogDebug("auto-results", "discover-fleet", "steps", strings.Join(snapshot, ","))
							}
						}
						if nodeErr == nil && fleetErr == nil {
							mu.Lock()
							_, runtimeStepIDs := selectResultStepIDs(expectedStepIDs, fleetDiscovered, discovered)
							mu.Unlock()
							// Until a step of the run has a row there are no statistics to miss.
							if len(runtimeStepIDs) == 0 {
								driverStats.readBeforeSteps(discoveryStart)
							}
						}
					}
				}
			}()
			outcome.Lifecycle.Workload.Started = true
			// The auto-terminate deadline asks the session to stop the run. Ending
			// tracking takes the interrupted route below, which stops the run and
			// salvages its evidence.
			var autoTerminateRequested atomic.Bool
			trackingDone := make(chan struct{})
			go func() {
				select {
				case <-monitor.workloadStopRequested():
					autoTerminateRequested.Store(true)
					writeProgress("Auto-results: auto-terminate deadline reached; stopping the run...\n")
					cancel()
				case <-trackingDone:
				case <-parentCtx.Done():
				}
			}()
			outcome.Tracker, outcome.TrackerErr = tracker.WaitForCompletion(parentCtx, expectedStepIDs)
			close(trackingDone)
			close(stopCh)
			// Wait for the polling goroutine to actually observe stopCh and return
			// before touching discoverStepIDsFunc/discoverFleetStepIDsFunc below.
			pollWG.Wait()

			// Cancellation can leave the engine RUNNING. Stop and reconcile the
			// owned run before deciding which artifacts and roles are applicable.
			interruptedTracking := parentCtx.Err() != nil && outcome.TrackerErr != nil
			outcome.AutoTerminated = interruptedTracking && autoTerminateRequested.Load()
			outcome.Interrupted = interruptedTracking && !outcome.AutoTerminated
			if outcome.AutoTerminated {
				outcome.AutoTerminateStop = stopRunAtAutoTerminate()
				if outcome.AutoTerminateStop == autoTerminateStopUnconfirmed && shutdownOn {
					// The interrupt route's shutdown also ends the run; its
					// reconciliation can still confirm the stop.
					stopFailure := outcome.TrackerErr
					runShutdown(true)
					if outcome.TrackerErr == nil {
						outcome.AutoTerminateStop = autoTerminateStopConfirmed
						writeProgress("Auto-results: run stopped by the shutdown.\n")
					} else if stopFailure != nil {
						outcome.TrackerErr = fmt.Errorf("%w; %w", stopFailure, outcome.TrackerErr)
					}
				}
			} else if interruptedTracking && shutdownOn {
				runShutdown(true)
			}
			outcome.Lifecycle.Workload = runcontrol.CompletedPhase(outcome.TrackerErr)
			monitor.markWorkloadTerminal()
			if outcome.TrackerErr != nil {
				logging.LogError("auto-results", "completion tracking failed", outcome.TrackerErr)
			}
			outcome.Lifecycle.Artifacts.Started = true
			artifactBudget := autoResultsPhaseBudgets.Artifacts
			// A run that auto-terminate stopped cleanly keeps the full artifact
			// budget: it is a planned end, not an interrupt the user waits on.
			// A Ctrl-C during that stop is an interrupt again.
			if outcome.TrackerErr != nil || (parentCtx.Err() != nil &&
				(!outcome.AutoTerminated || interruptCtx.Err() != nil)) {
				artifactBudget = autoResultsPhaseBudgets.CancelSalvage
			}
			artifactCtx, cancelArtifacts := context.WithTimeout(phaseBase, artifactBudget)
			defer cancelArtifacts()
			// One final fleet discovery after completion (may not have been picked up during polling)
			if fids, err := discoverFleetStepIDsFunc(artifactCtx, baseURL, expectedRunID); err == nil && len(fids) > 0 {
				mu.Lock()
				for _, id := range fids {
					if id == "" {
						continue
					}
					if _, ok := fleetSeen[id]; ok {
						continue
					}
					fleetSeen[id] = struct{}{}
					fleetDiscovered = append(fleetDiscovered, id)
				}
				mu.Unlock()
			}
			if outcome.TrackerErr != nil {
				writeProgress("Auto-results: completion tracking failed; saving the available artifacts to %s...\n", root)
			} else {
				writeProgress("Auto-results: completion detected; fetching artifacts to %s...\n", root)
			}

			// Discovery is already filtered to expectedRunID. Fleet and node metrics
			// therefore describe execution facts and may legitimately use IDs that
			// differ from the CLI-generated plan.
			mu.Lock()
			cachedDiscovered := append([]string(nil), discovered...)
			cachedFleet := append([]string(nil), fleetDiscovered...)
			mu.Unlock()
			stepIDs, runtimeStepIDs := selectResultStepIDs(expectedStepIDs, cachedFleet, cachedDiscovered)
			var discoverErr error
			if len(runtimeStepIDs) == 0 {
				nodeFallback, nodeErr := discoverStepIDsFunc(artifactCtx, baseURL, expectedRunID)
				fleetFallback, fleetErr := discoverFleetStepIDsFunc(artifactCtx, baseURL, expectedRunID)
				stepIDs, runtimeStepIDs = selectResultStepIDs(expectedStepIDs, fleetFallback, nodeFallback)
				if nodeErr != nil || fleetErr != nil {
					discoverErr = errors.Join(nodeErr, fleetErr)
				}
			}
			outcome.StepIDs = append([]string(nil), stepIDs...)
			markDiscoveredStoppedStepsStarted(outcome.Tracker, runtimeStepIDs)
			recordTrackedStepLifecycles(metadata, outcome.Tracker)
			artifactsReady := len(stepIDs) > 0
			if len(stepIDs) == 0 {
				var logErr error
				if discoverErr != nil {
					logErr = fmt.Errorf("%w: discover step IDs: %w", errNoResultSteps, discoverErr)
				} else {
					logErr = fmt.Errorf("%w: no steps reported by metrics/json or metrics/fleet/json", errNoResultSteps)
				}
				outcome.ArtifactErr = errors.Join(outcome.ArtifactErr, logErr)
				logging.LogError("auto-results", "no step IDs discovered; skipping fetch", logErr)
				writeProgress("Results fetch could not start; preserving run metadata and continuing shutdown. Output: %s\n", root)
			}

			var observedRuntimeRoles integrity.StepRoles
			var plannedRoles integrity.StepRoles
			fetchStepIDs := stepIDs
			// readUnseen marks a READ the tracker says completed which the live step list never showed,
			// while it showed another step of the run.
			readUnseen := false
			if verificationRun {
				plan := integrityOptions[0].Plan
				deferredVerification := plan.Valid() && plan.VerificationDeferred()
				plannedRoles = integrity.PlannedStepRoles(plan)
				if plan.Valid() {
					allowMissingVerifier := verifierMayBeMissing(plan, stepRoleLifecycle(
						outcome.Tracker, "", plannedRoles.Read))
					binding, bindErr := integrity.BindObservedStepRoles(plan, runtimeStepIDs, allowMissingVerifier)
					if bindErr != nil {
						outcome.ArtifactErr = errors.Join(outcome.ArtifactErr, bindErr)
						if !deferredVerification {
							outcome.CorruptionMetricsErr = bindErr
						}
						artifactsReady = false
					} else {
						observedRuntimeRoles = binding.Roles
						fetchStepIDs, outcome.ProducerRecovered = stepsToFetch(
							stepIDs, plan, binding.Roles, outcome.Tracker)
						readUnseen = len(runtimeStepIDs) > 0 && binding.Roles.Read == "" &&
							stepRoleLifecycle(outcome.Tracker, "", plannedRoles.Read) == portcheck.StepLifecycleCompleted
					}
				} else {
					observedRuntimeRoles = integrity.ResolveStepRoles(stepIDs, nil)
					plannedRoles = integrity.ResolveStepRoles(expectedStepIDs, nil)
				}
				if !deferredVerification {
					runtimeRoles := observedRuntimeRoles
					readLifecycle := stepRoleLifecycle(outcome.Tracker, runtimeRoles.Read, plannedRoles.Read)
					// A dependent READ which never started cannot publish runtime metrics.
					// Its planned lifecycle remains part of finalization, while runtime
					// evidence and ActualStepIDs stay exact.
					if readLifecycle != portcheck.StepLifecycleNotStarted {
						if readUnseen && !plan.AllowEmpty {
							outcome.CorruptionMetricsErr = fmt.Errorf(
								"verification READ step %s completed, but its live corruption count was not observed",
								plan.Verifier.ID)
							outcome.LiveCorruptionUnobserved = true
						} else if runtimeRoles.Read == "" {
							outcome.CorruptionMetricsErr = fmt.Errorf("verification READ step could not be identified")
						} else {
							corrupt, observeErr := integrity.ObserveJSONCorruptCountContext(artifactCtx, baseURL, runtimeRoles.Read)
							outcome.CorruptionMetricsErr = observeErr
							if observeErr == nil {
								outcome.ObservedCorruptCount = &corrupt
							}
						}
					}
				}
			}

			fetchStepIDs = withFailureStep(fetchStepIDs, outcome.Tracker)

			if metadata != nil {
				metadata.ActualStepIDs = append([]string(nil), stepIDs...)
				metadata.DiscoveredStepIDs = uniqueStepIDs(metadata.DiscoveredStepIDs, runtimeStepIDs)
				if captureErr := captureStoredDeleteMetrics(
					artifactCtx, baseURL, expectedRunID, runtimeStepIDs, metadata, deleteMetrics.observed(),
				); captureErr != nil {
					outcome.DeleteMetricsErr = captureErr
					outcome.ArtifactErr = errors.Join(outcome.ArtifactErr, captureErr)
				} else {
					outcome.DeleteTerminalErr = terminalDeleteOutcomeError(metadata.DeleteMetrics)
				}
				captureStoredDriverStats(artifactCtx, baseURL, expectedRunID, stepIDs, metadata, driverStats)
				if metadata.DriverStatsError != "" {
					logging.LogWarn("auto-results", "driver statistics not stored", "reason", metadata.DriverStatsError)
				}
				if err := writeRunMetadata(metadata, root); err != nil {
					logging.LogError("auto-results", "write run metadata", err, "dest", root)
				}
			}
			integrityFinalizationReady := artifactsReady
			if artifactsReady {
				writeProgress("Auto-results: fetching %d step(s): %s\n", len(fetchStepIDs), strings.Join(fetchStepIDs, ", "))
				fetch := newResultsFetcherFunc(baseURL, root, metadata.knownSecretValues())
				if _, ferr := fetch.FetchArtifactsForSteps(artifactCtx, fetchStepIDs); ferr != nil {
					outcome.ArtifactErr = errors.Join(outcome.ArtifactErr, ferr)
					logging.LogError("auto-results", "artifact fetch failed", ferr, "base_url", baseURL, "out", root)
					writeProgress("Results fetch encountered errors; preserving available evidence and continuing shutdown. Output: %s\n", root)
				}
				captureNicEngines(root, stepIDs, metadata)
				captureEventLoopEngines(root, stepIDs, metadata)
			}
			if integrityFinalizationReady && verificationRun {
				options := *integrityOptions[0]
				if outcome.Tracker != nil {
					options.StepLifecycles = make(map[string]string, len(outcome.Tracker.Steps))
					for stepID, step := range outcome.Tracker.Steps {
						options.StepLifecycles[stepID] = string(step.Lifecycle)
					}
				}
				options.ResultsRoot = root
				options.BaseURL = baseURL
				options.StepIDs = append([]string(nil), stepIDs...)
				options.PlannedStepIDs = append([]string(nil), expectedStepIDs...)
				options.ObservedStepIDs = append([]string(nil), runtimeStepIDs...)
				options.AllowPlannedRoleFallback = len(runtimeStepIDs) == 0
				options.AllowMissingRuntimeVerifier = verifierMayBeMissing(options.Plan, stepRoleLifecycle(
					outcome.Tracker, observedRuntimeRoles.Read, plannedRoles.Read))
				options.Context = artifactCtx
				finalized, finalizeErr := integrity.FinalizeResults(options)
				outcome.Finalization = &finalized
				outcome.FinalizationErr = finalizeErr
				dropLiveCorruptionErrorOfEmptySelection(&outcome)
				if finalizeErr != nil {
					logging.LogError("auto-results", "integrity result finalization failed", finalizeErr, "out", root)
					writeProgress("Integrity result finalization failed; preserved evidence under %s\n", root)
				} else {
					if finalized.VerificationDeferred {
						writeProgress("Integrity: verification deferred; selected=%d attempted=0 verified=0\n",
							finalized.SelectionCount)
					} else {
						writeProgress("Integrity: selected=%d attempted=%d verified=%d remaining=%d corrupt=%d\n",
							finalized.SelectionCount, finalized.VerificationAttemptedCount, finalized.VerifiedCount, finalized.RemainingCount, finalized.CorruptCount)
					}
					digest := finalized.DigestPerformance
					writeProgress("Integrity digest work: objects=%d bytes=%d worker_seconds=%.6f mean_worker_mib_per_second=%.3f additional_payload_passes=%d\n",
						digest.Objects, digest.Bytes, digest.HashWorkerSeconds, digest.MeanWorkerHashMiBPerSecond, digest.AdditionalPayloadPasses)
					if digest.InitialWriteDelaySecondsMaxNode != nil {
						writeProgress("Integrity initial write delay: maximum_node_seconds=%.6f\n", *digest.InitialWriteDelaySecondsMaxNode)
					}
					for _, sample := range finalized.FailureSamples {
						writeProgress("Integrity failure: key=%q version=%q returned_version=%q reason=%s expected_digest=%s actual_digest=%s expected_size=%s actual_size=%s request_id=%q\n",
							sample.Key, sample.RequestedVersion, sample.ReturnedVersion, sample.Reason, sample.ExpectedDigest, sample.ActualDigest, sample.ExpectedSize, sample.ActualSize, sample.RequestID)
					}
					writeProgress("Integrity artifacts: %s\n", root)
				}
			}
			if traceFile != "" {
				if err := appendTraceToResultsManifest(root, traceFile); err != nil {
					logging.LogError("auto-results", "trace artifact append failed", err, "trace_file", traceFile, "out", root)
				}
			}
			writeProgress("Auto-results: results saved to %s\n", root)
			outcome.Lifecycle.Artifacts.Completed = true
			outcome.Lifecycle.Artifacts.Err = errors.Join(outcome.ArtifactErr, outcome.CorruptionMetricsErr, outcome.FinalizationErr)
		}

		// Normal terminal runs collect their completed evidence before shutdown,
		// and so do runs the auto-terminate deadline stopped. Interrupted runs
		// already shut down and reconciled before salvage.
		if shutdownOn && !shutdownPerformed && nothingSubmitted {
			writeProgress("Auto-results: no run was submitted; nothing to shut down.\n")
		} else if shutdownOn && !shutdownPerformed {
			if !cleanupOnly {
				settleTimer := time.NewTimer(constants.AutoResultsShutdownSettleDelay)
				select {
				case <-phaseBase.Done():
					if !settleTimer.Stop() {
						select {
						case <-settleTimer.C:
						default:
						}
					}
				case <-settleTimer.C:
				}
			}
			runShutdown(false)
		}

		// Diagnostics and mandatory removal are required even when graceful API
		// shutdown is disabled. Their canonical finalizer owns independent bounded
		// phase contexts, so summary waits for the complete bounded attempt.
		if preSummaryHook != nil {
			preSummaryHook(phaseBase)
			if metadata != nil && metadata.resourceFinalization != nil {
				outcome.Lifecycle.MergeFinalization(*metadata.resourceFinalization)
			}
		}

		// Prepared inputs remain available through artifact collection and
		// resource finalization, then are removed under an independent budget
		// before the durable summary observes the lifecycle outcome.
		if metadata != nil && metadata.preparedCleanup != nil {
			preparedCtx, cancelPrepared := context.WithTimeout(
				phaseBase, autoResultsPhaseBudgets.PreparedInputs)
			preparedErr := metadata.preparedCleanup(preparedCtx)
			cancelPrepared()
			outcome.Lifecycle.PreparedInputs = runcontrol.CompletedPhase(preparedErr)
			metadata.preparedScenarioJS = nil
			metadata.preparedDefaultsYAML = nil
			if preparedErr != nil {
				logging.LogError("auto-results", "prepared input cleanup failed", preparedErr)
			}
		}

		updateRunLifecycleMetadata(metadata, &outcome)
		if err := writeRunMetadata(metadata, root); err != nil {
			logging.LogError("auto-results", "write pre-summary lifecycle metadata", err)
		}
		// The engine identity gate runs before POST /run and leaves its manifest
		// indexed, so a rejected or refused submission still has a summary to
		// render. Only a start that never reached the gate has nothing to load.
		if nothingSubmitted && !hasSummarizableEvidence(root) {
			writeProgress("Auto-results: no run was submitted; no results were produced.\n")
			return
		}

		writer := summaryOut
		if writer == nil {
			writer = io.Discard
		}
		outcome.Lifecycle.Summary.Started = true
		summaryCtx, cancelSummary := context.WithTimeout(phaseBase, autoResultsPhaseBudgets.Summary)
		var traceOutput *summaryTraceWriter
		if traceFile != "" {
			var traceErr error
			traceOutput, traceErr = newSummaryTraceWriter(writer, traceFile)
			if traceErr != nil {
				outcome.SummaryErr = errors.Join(
					outcome.SummaryErr, fmt.Errorf("open trace for final summary: %w", traceErr))
			} else {
				writer = traceOutput
			}
		}
		runSummary, err := generateRunSummaryFunc(summaryCtx, root, writer, summaryRunEnd(&outcome))
		if err != nil {
			outcome.SummaryErr = errors.Join(outcome.SummaryErr, err)
		}
		outcome.AllFailedPhases = runSummary.AllFailedPhases()
		if runSummary != nil {
			outcome.SummaryRead = true
			outcome.StepsWithResults = len(runSummary.Steps)
		}
		if traceOutput != nil {
			if closeErr := traceOutput.Close(); closeErr != nil {
				outcome.SummaryErr = errors.Join(
					outcome.SummaryErr, fmt.Errorf("close trace after final summary: %w", closeErr))
			}
			if traceErr := traceOutput.Err(); traceErr != nil {
				outcome.SummaryErr = errors.Join(
					outcome.SummaryErr, fmt.Errorf("append final summary to trace: %w", traceErr))
			}
		}
		if traceFile != "" {
			if traceErr := appendTraceToResultsManifest(root, traceFile); traceErr != nil {
				outcome.SummaryErr = errors.Join(
					outcome.SummaryErr, fmt.Errorf("refresh final trace artifact: %w", traceErr))
			}
		}
		if outcome.SummaryErr != nil {
			logging.LogError("auto-results", "generate or persist summary", outcome.SummaryErr)
			writeProgress("Auto-results: summary generation encountered issues; see log.\n")
		}
		cancelSummary()
		outcome.Lifecycle.Summary = runcontrol.CompletedPhase(outcome.SummaryErr)
		updateRunLifecycleMetadata(metadata, &outcome)
		if err := writeRunMetadata(metadata, root); err != nil {
			outcome.SummaryErr = errors.Join(outcome.SummaryErr, fmt.Errorf("write final lifecycle metadata: %w", err))
			outcome.Lifecycle.Summary.Err = outcome.SummaryErr
			logging.LogError("auto-results", "write final lifecycle metadata", err)
		}
	}()
	return monitor
}

// verifierMayBeMissing reports whether a run's READ step can be absent from the live step list. One
// that never started publishes nothing, and neither does the READ step of an empty selection, which
// --allow-empty-selection says to expect. A READ the tracker says completed may also have ended
// between two polls of the live metrics, with or without the flag. Finalization still decides from
// the counts on file.
func verifierMayBeMissing(plan integrityplan.Plan, readLifecycle portcheck.StepLifecycle) bool {
	return readLifecycle == portcheck.StepLifecycleNotStarted ||
		readLifecycle == portcheck.StepLifecycleCompleted || plan.AllowEmpty
}

// stepsToFetch adds each planned producer or READ step that the tracker says completed but the live
// step list never showed: a short step, such as one with nothing to list or read, can end between two
// polls of the live metrics, and its files are still there. A step that isn't known to have completed
// is not reported as a step of this run. Each added step goes before the first step with a later
// ordinal, so the list keeps the plan's order. It also reports whether the producer was added.
func stepsToFetch(
	stepIDs []string, plan integrityplan.Plan, observed integrity.StepRoles, tracker *portcheck.RunResult,
) (fetch []string, producerAdded bool) {
	fetch = stepIDs
	ordinal := func(stepID string) (int, bool) {
		for _, step := range []*integrityplan.PlannedStep{plan.Producer, &plan.Verifier, plan.Cleanup} {
			if step != nil && step.ID == stepID {
				return step.Number, true
			}
		}
		return integrityplan.RuntimeStepNumber(stepID)
	}
	add := func(step *integrityplan.PlannedStep, observedID string) bool {
		if step == nil || step.ID == "" || observedID != "" || slices.Contains(fetch, step.ID) ||
			stepRoleLifecycle(tracker, "", step.ID) != portcheck.StepLifecycleCompleted {
			return false
		}
		at := len(fetch)
		for i, stepID := range fetch {
			if number, ok := ordinal(stepID); ok && number > step.Number {
				at = i
				break
			}
		}
		fetch = slices.Insert(slices.Clone(fetch), at, step.ID)
		return true
	}
	producerAdded = add(plan.Producer, observed.Create+observed.List)
	add(&plan.Verifier, observed.Read)
	return fetch, producerAdded
}

// dropLiveCorruptionErrorOfEmptySelection forgives a missing live corruption count when finalization
// proved that nothing was selected or read. The READ step of an empty selection ends before the
// engine publishes it, so there is no live count to read, and its files already say zero.
func dropLiveCorruptionErrorOfEmptySelection(outcome *autoResultsOutcome) {
	final := outcome.Finalization
	if outcome.FinalizationErr == nil && final != nil && final.EmptySelection && final.VerificationAttemptedCount == 0 {
		outcome.CorruptionMetricsErr = nil
		outcome.LiveCorruptionUnobserved = false
	}
}

func buildIntegrityFinalizeOptions(params scenario.Params, plan integrityplan.Plan) *integrity.FinalizeOptions {
	options := &integrity.FinalizeOptions{
		Workload:            plan.Workload,
		RunID:               plan.RunID,
		AllowEmptySelection: plan.AllowEmpty,
		MaxConsoleFailures:  params.IntegrityMaxConsoleFailures,
		Multipart:           plan.Multipart,
		Plan:                plan.Clone(),
	}
	for _, mount := range params.ItemFileMounts {
		switch filepath.Base(mount.ContainerPath) {
		case integrity.VerifyInputName:
			options.StagedManifest = mount.HostPath
		case integrity.VerifyInputCompletionName:
			options.StagedCompletion = mount.HostPath
		}
	}
	return options
}

func stepRoleLifecycle(result *portcheck.RunResult, runtimeStepID, plannedStepID string) portcheck.StepLifecycle {
	if result == nil {
		return ""
	}
	for _, stepID := range []string{runtimeStepID, plannedStepID} {
		if stepID == "" {
			continue
		}
		if step, ok := result.Steps[stepID]; ok {
			return step.Lifecycle
		}
	}
	return ""
}

// errNoResultSteps marks the artifact error of a run whose results fetch could not start because
// no step of the run was found.
var errNoResultSteps = errors.New("results fetch could not start")

// resultsFetchFailed reports an artifact error that leaves a run's results incomplete: the fetch
// could not start, no step has its totals, or the engine stopped serving artifacts mid-fetch. A
// healthy engine's missing optional artifacts are recorded in the manifest and are not one.
func resultsFetchFailed(err error) bool {
	return errors.Is(err, errNoResultSteps) || errors.Is(err, results.ErrNoStepTotals) ||
		results.IsFetchTransportError(err)
}

// lostEngineRunError returns the exit-1 error of a run that ended without a stop this CLI made
// and without an engine FAILED state, but whose results are incomplete: the completion tracker
// gave up (the engine stopped answering or the run showed no activity), the results fetch failed, or something outside this CLI
// stopped the run (an external DELETE /run). A stop this CLI made (Ctrl-C, or a confirmed
// auto-terminate) explains its own end and partial results, except that the engine lost during
// the fetch after an auto-terminate still exits 1. It returns nil when none applies.
func lostEngineRunError(outcome autoResultsOutcome, autoTerminated bool) error {
	if outcome.Interrupted {
		return nil
	}
	switch {
	case outcome.TrackerErr != nil && !autoTerminated:
		return &ExitCodeError{
			Code:  constants.ExitCodeWorkloadFailure,
			Msg:   "completion tracking failed before the run finished; results are incomplete: " + oneLineError(outcome.TrackerErr),
			Cause: outcome.TrackerErr,
		}
	case resultsFetchFailed(outcome.ArtifactErr) && (!autoTerminated || results.IsFetchTransportError(outcome.ArtifactErr)):
		return &ExitCodeError{
			Code:  constants.ExitCodeWorkloadFailure,
			Msg:   "results are incomplete: artifact retrieval: " + oneLineError(outcome.ArtifactErr),
			Cause: outcome.ArtifactErr,
		}
	case outcome.Tracker != nil && outcome.Tracker.FinalState == constants.StateStopped && !autoTerminated:
		return &ExitCodeError{
			Code: constants.ExitCodeWorkloadFailure,
			Msg:  "the run was stopped from outside this CLI (engine state STOPPED) before it finished; results are incomplete",
		}
	}
	return nil
}

// maxErrorLineCauses is how many causes of a joined error an Error: line names before it counts the rest.
const maxErrorLineCauses = 3

// oneLineError joins the causes of a joined error on one line, for an Error: message. It names the
// first maxErrorLineCauses and counts the rest; the full error is in spt.log.
func oneLineError(err error) string {
	var causes []string
	var walk func(error)
	walk = func(e error) {
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			for _, inner := range joined.Unwrap() {
				walk(inner)
			}
			return
		}
		if e != nil {
			causes = append(causes, strings.ReplaceAll(e.Error(), "\n", "; "))
		}
	}
	walk(err)
	if len(causes) > maxErrorLineCauses {
		causes = append(causes[:maxErrorLineCauses], fmt.Sprintf("and %d more (see spt.log)", len(causes)-maxErrorLineCauses))
	}
	return strings.Join(causes, "; ")
}

// summaryFailureError returns the exit-1 error of a run whose results summary could not be
// loaded, rendered or saved: the summary is the run's evidence, so the run did not produce what it
// was for. It returns nil when the run had no summary failure, and when the summary was not
// expected to be complete: a run that Ctrl-C ended, or that auto-terminate stopped at its deadline
// (stoppedAtDeadline), explains its own missing evidence, as lostEngineRunError allows. A run that
// had already ended on its own at the deadline is judged normally. A run with --auto-results=false
// makes no summary, and a run with output.metrics.summary.persist=false still makes one without
// its totals, so neither has a summary failure. A summary that ran out of its own time budget
// (autoResultsPhaseBudgets.Summary) doesn't fail the run either: the run and its evidence are whole,
// and only the CLI's budget was too short for them, such as a very large DELETE's validation. The
// summary context derives from context.WithoutCancel, so no run cancellation or Ctrl-C ends it, and
// context.DeadlineExceeded can only be its own deadline. The deadline must be the summary's only
// cause (onlySummaryDeadline): a real failure joined with it still exits 1. Each resolver calls it
// last, so a cause it already names keeps its own message.
func summaryFailureError(outcome autoResultsOutcome, stoppedAtDeadline bool) error {
	if outcome.SummaryErr == nil || outcome.Interrupted || stoppedAtDeadline ||
		onlySummaryDeadline(outcome.SummaryErr) {
		return nil
	}
	return &ExitCodeError{
		Code:  constants.ExitCodeWorkloadFailure,
		Msg:   "the results summary could not be produced: " + oneLineError(outcome.SummaryErr),
		Cause: outcome.SummaryErr,
	}
}

// onlySummaryDeadline reports whether every cause of a summary error is context.DeadlineExceeded.
// The summary's errors are joined (errors.Join) and wrapped (fmt.Errorf with %w), as in
// "load results: <step errors joined>", so it walks both: a join counts only when every element
// does, and a wrapper counts when what it wraps counts.
func onlySummaryDeadline(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		for _, cause := range causes {
			if !onlySummaryDeadline(cause) {
				return false
			}
		}
		return len(causes) > 0
	}
	if wrapper, ok := err.(interface{ Unwrap() error }); ok {
		return onlySummaryDeadline(wrapper.Unwrap())
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// resolveOrdinaryRunError makes an engine FAILED status authoritative for workloads outside the
// integrity and DELETE contracts: the run exits 1 with the engine's cause even when the presenter
// reported none, and missing metrics or artifacts never replace that cause. A run whose engine
// was lost or stopped from outside exits 1 (lostEngineRunError). A run that finished cleanly also
// exits 1 if every request of a phase failed, since its numbers measured nothing. The tracker of a
// LIST that does not wait for the engine's final state returns once its step files are stable, so a
// finished run can still read RUNNING, and only a stop it saw keeps a run from being judged: the
// stop says why it ended. A stop after the tracker returned only cut the last pause, so those
// phases had finished and are judged. A tracker that failed can't say a phase finished, so its
// summary isn't judged. Every other run's tracker returns at the engine's final state. A run whose
// results summary could not be produced exits 1 last (summaryFailureError).
func resolveOrdinaryRunError(runErr error, outcome autoResultsOutcome) error {
	if failure := trackedFailureError(runErr, outcome.Tracker); failure != nil {
		return failure
	}
	if runErr != nil {
		return runErr
	}
	// An auto-terminate stop that found the run already ended takes the normal rules. An
	// unconfirmed stop has already exited 1 (autoTerminateStopError).
	autoTerminatedNotAlreadyEnded := outcome.AutoTerminated && outcome.AutoTerminateStop != autoTerminateRunAlreadyEnded
	if lost := lostEngineRunError(outcome, autoTerminatedNotAlreadyEnded); lost != nil {
		return lost
	}
	stopped := outcome.Tracker != nil && outcome.Tracker.FinalState == constants.StateStopped
	// A run auto-terminate stopped is judged as if it had ended there; a
	// Ctrl-C still skips the check.
	if (!stopped || outcome.stoppedAtDeadline()) && outcome.TrackerErr == nil &&
		len(outcome.AllFailedPhases) > 0 {
		return &ExitCodeError{Code: constants.ExitCodeWorkloadFailure, Msg: allFailedPhasesReason(outcome.AllFailedPhases)}
	}
	return summaryFailureError(outcome, autoTerminatedNotAlreadyEnded)
}

// autoTerminateStopError returns the exit-1 error of a run whose
// auto-terminate stop was not confirmed: the stop request failed, or the run
// reported no terminal state after it, so it may still be running and its
// results may be partial. A Ctrl-C during the stop keeps its own result.
func autoTerminateStopError(runErr error, outcome autoResultsOutcome) error {
	if !outcome.AutoTerminated || outcome.AutoTerminateStop != autoTerminateStopUnconfirmed ||
		errors.Is(runErr, context.Canceled) {
		return nil
	}
	message := "auto-terminate: the stop at the deadline was not confirmed, so the run may still be running and its results may be partial"
	if outcome.TrackerErr != nil {
		message += ": " + outcome.TrackerErr.Error()
	}
	if runErr != nil {
		message += "; " + runErr.Error()
	}
	return &ExitCodeError{
		Code: constants.ExitCodeWorkloadFailure, Msg: message, Cause: errors.Join(outcome.TrackerErr, runErr),
	}
}

// trackedFailureError returns the exit-1 error for a run whose tracker saw the engine's FAILED
// terminal state, with the engine's cause and any independent run error, or nil when it saw none.
func trackedFailureError(runErr error, tracker *portcheck.RunResult) error {
	if tracker == nil || tracker.FinalState != constants.StateFailed {
		return nil
	}
	message := trackedFailureReason(tracker)
	if runErr != nil && !runcontrol.IsOnlyOwnedEngineTerminalFailure(runErr) {
		message += "; run also failed: " + runErr.Error()
	}
	return &ExitCodeError{Code: constants.ExitCodeWorkloadFailure, Msg: message, Cause: runErr}
}

func allFailedPhasesReason(phases []summary.AllFailedPhase) string {
	reasons := make([]string, 0, len(phases))
	for _, phase := range phases {
		reasons = append(reasons, phase.String())
	}
	return strings.Join(reasons, "; ")
}

// trackedFailureReason describes a FAILED terminal status, omitting attribution the engine did not report.
func trackedFailureReason(result *portcheck.RunResult) string {
	reason := "step"
	if result.FailureStepID != "" {
		reason += " " + result.FailureStepID
	}
	reason += " failed"
	if result.FailureCategory != "" {
		reason += " (" + result.FailureCategory + ")"
	}
	message := strings.TrimSpace(result.FailureMessage)
	if message == "" {
		message = "engine reported FAILED"
	}
	return reason + ": " + message
}

// unverifiedSelectionReason names the selected objects a complete, non-deferred verification
// left unverified. An ordinary failed GET counts as attempted but not verified, so a complete
// finalization can still leave objects unverified; S3_INTEGRITY.md says such a run exits 1.
// An empty selection keeps its own handling.
func unverifiedSelectionReason(final *integrity.FinalizeOutcome) string {
	if final == nil || !final.Complete || final.VerificationDeferred || final.EmptySelection {
		return ""
	}
	unverified := max(final.RemainingCount, final.SelectionCount-final.VerifiedCount)
	if unverified <= 0 {
		return ""
	}
	verb := "remain"
	if unverified == 1 {
		verb = "remains"
	}
	return fmt.Sprintf("verification verified %d of %d selected objects; %d %s unverified",
		final.VerifiedCount, final.SelectionCount, unverified, verb)
}

func resolveVerificationRunError(runErr error, outcome autoResultsOutcome, received bool, params scenario.Params) error {
	if !scenario.IsIntegrityWorkload(params) {
		return resolveOrdinaryRunError(runErr, outcome)
	}
	corrupt := int64(0)
	if outcome.ObservedCorruptCount != nil {
		corrupt = *outcome.ObservedCorruptCount
	}
	// The files of a READ whose live count was never observed are not a corruption count.
	if outcome.Finalization != nil && !outcome.LiveCorruptionUnobserved && outcome.Finalization.CorruptCount > corrupt {
		corrupt = outcome.Finalization.CorruptCount
	}
	primary := ""
	if outcome.Tracker != nil && outcome.Tracker.FinalState == constants.StateFailed {
		primary = fmt.Sprintf("step %s failed (%s): %s", outcome.Tracker.FailureStepID, outcome.Tracker.FailureCategory, outcome.Tracker.FailureMessage)
	}
	if corrupt > 0 {
		message := fmt.Sprintf("integrity verification detected %d corrupt object(s)", corrupt)
		if primary != "" {
			message += "; primary terminal cause: " + primary
		}
		if outcome.FinalizationErr != nil {
			message += "; result finalization also failed: " + outcome.FinalizationErr.Error()
		}
		if runErr != nil {
			message += "; run also failed: " + runErr.Error()
		}
		return &ExitCodeError{
			Code: constants.ExitCodeIntegrityCorruption, Msg: message,
			Cause: errors.Join(runErr, outcome.FinalizationErr),
		}
	}

	var reasons []string
	var causes []error
	if runErr != nil {
		reasons = append(reasons, runErr.Error())
		causes = append(causes, runErr)
	}
	if !received {
		reasons = append(reasons, "automatic verification results did not complete")
	}
	if outcome.TrackerErr != nil {
		reasons = append(reasons, "completion tracking: "+outcome.TrackerErr.Error())
		causes = append(causes, outcome.TrackerErr)
	}
	if outcome.Tracker == nil {
		reasons = append(reasons, "terminal engine status was not captured")
	} else if outcome.Tracker.FinalState != constants.StateCompleted {
		if primary != "" {
			reasons = append(reasons, primary)
		} else {
			reasons = append(reasons, fmt.Sprintf("engine terminal state is %s", outcome.Tracker.FinalState))
		}
	}
	if outcome.CorruptionMetricsErr != nil {
		reasons = append(reasons, "live corruption metrics: "+outcome.CorruptionMetricsErr.Error())
		causes = append(causes, outcome.CorruptionMetricsErr)
	}
	if outcome.ArtifactErr != nil {
		reasons = append(reasons, "artifact retrieval: "+oneLineError(outcome.ArtifactErr))
		causes = append(causes, outcome.ArtifactErr)
	}
	if outcome.ShutdownErr != nil {
		reasons = append(reasons, "graceful shutdown: "+outcome.ShutdownErr.Error())
		causes = append(causes, outcome.ShutdownErr)
	}
	if finalizationErr := errors.Join(
		outcome.Lifecycle.Diagnostics.Err, outcome.Lifecycle.Removal.Err); finalizationErr != nil {
		reasons = append(reasons, "resource finalization: "+finalizationErr.Error())
		causes = append(causes, finalizationErr)
	}
	if outcome.Lifecycle.Resources == runcontrol.ResourceDispositionRetained {
		reasons = append(reasons, "resources remain managed for cleanup retry")
	}
	if outcome.Lifecycle.PreparedInputs.Err != nil {
		reasons = append(reasons, "prepared input cleanup: "+outcome.Lifecycle.PreparedInputs.Err.Error())
		causes = append(causes, outcome.Lifecycle.PreparedInputs.Err)
	}
	if outcome.FinalizationErr != nil {
		reasons = append(reasons, "integrity result finalization: "+outcome.FinalizationErr.Error())
		causes = append(causes, outcome.FinalizationErr)
	}
	if outcome.Finalization == nil {
		reasons = append(reasons, "integrity result finalization did not produce an outcome")
	} else {
		if params.DeferVerification != outcome.Finalization.VerificationDeferred {
			reasons = append(reasons, "integrity finalization mode does not match the requested deferred-verification mode")
		}

		if !outcome.Finalization.Complete {
			reasons = append(reasons, "integrity result finalization is incomplete")
		}
		if reason := unverifiedSelectionReason(outcome.Finalization); reason != "" {
			reasons = append(reasons, reason)
		}
		if outcome.Finalization.EmptySelection && !outcome.Finalization.EmptyAllowed {
			if params.WorkloadType == workload.ReadVerify {
				reasons = append(reasons, "verification selected zero objects; read-verify requires --allow-empty-selection for a clean empty set")
			} else {
				reasons = append(reasons, "write-verify produced no objects eligible for verification")
			}
		}
	}
	if outcome.SummaryErr != nil {
		reasons = append(reasons, "summary generation: "+outcome.SummaryErr.Error())
		causes = append(causes, outcome.SummaryErr)
	}
	if len(reasons) > 0 {
		return &ExitCodeError{
			Code: constants.ExitCodeWorkloadFailure, Msg: strings.Join(reasons, "; "),
			Cause: errors.Join(causes...),
		}
	}
	return nil
}

func resolveRunCompletionError(
	runErr error, outcome autoResultsOutcome, received bool, params scenario.Params,
) error {
	if stopErr := autoTerminateStopError(runErr, outcome); stopErr != nil {
		return stopErr
	}
	if params.WorkloadType == scenario.WorkloadTypeDelete {
		var reasons []string
		var causes []error
		cleanupOnlyFailure := outcome.Tracker != nil &&
			params.Cleanup &&
			outcome.Tracker.FinalState == constants.StateFailed &&
			scenario.IsSeededDeleteCleanupStepID(outcome.Tracker.FailureStepID)
		stepFailureReported := outcome.Tracker != nil &&
			outcome.Tracker.FinalState == constants.StateFailed && !cleanupOnlyFailure
		// A failed step is the cause, and the incomplete metrics below are usually its consequence.
		if stepFailureReported {
			reasons = append(reasons, fmt.Sprintf(
				"step %s failed (%s): %s",
				outcome.Tracker.FailureStepID,
				outcome.Tracker.FailureCategory,
				outcome.Tracker.FailureMessage))
		}
		if outcome.DeleteMetricsErr != nil {
			reasons = append(reasons, "terminal DELETE metrics are incomplete: "+outcome.DeleteMetricsErr.Error())
			causes = append(causes, outcome.DeleteMetricsErr)
		}
		if outcome.DeleteTerminalErr != nil {
			reasons = append(reasons, outcome.DeleteTerminalErr.Error())
			causes = append(causes, outcome.DeleteTerminalErr)
		}
		if outcome.TrackerErr != nil {
			reasons = append(reasons, "completion tracking: "+outcome.TrackerErr.Error())
			causes = append(causes, outcome.TrackerErr)
		}
		if outcome.Tracker != nil && outcome.Tracker.FinalState != constants.StateCompleted &&
			outcome.Tracker.FinalState != constants.StateFailed {
			reasons = append(reasons, fmt.Sprintf(
				"engine terminal state is %s", outcome.Tracker.FinalState))
		} else if received && outcome.Tracker == nil {
			reasons = append(reasons, "terminal engine status was not captured")
		}
		if len(reasons) == 0 {
			// A failed seeded cleanup doesn't decide the DELETE verdict, but its summary still must
			// be produced. Any other run error keeps its own message. A DELETE has no deadline
			// exemption: one the deadline stopped exits 1 on its STOPPED state above, and one whose
			// stop was accepted as it completed on its own is judged as complete.
			if runErr == nil || (cleanupOnlyFailure && runcontrol.IsOnlyOwnedEngineTerminalFailure(runErr)) {
				return summaryFailureError(outcome, false)
			}
			return runErr
		}
		if runErr != nil {
			if unreported := unreportedDeletePresenterFailures(
				runErr, stepFailureReported, outcome.DeleteTerminalErr != nil,
			); unreported != "" {
				reasons = append(reasons, "run also failed: "+unreported)
			}
			causes = append(causes, runErr)
		}
		return &ExitCodeError{
			Code: constants.ExitCodeWorkloadFailure, Msg: strings.Join(reasons, "; "),
			Cause: errors.Join(causes...),
		}
	}
	return resolveVerificationRunError(runErr, outcome, received, params)
}

// unreportedDeletePresenterFailures returns, on one line, the presenter failures in runErr that a
// DELETE run's reasons don't already state. Whichever completion signal arrives first, the
// presenter can restate two of them: its reflection of the engine's FAILED status repeats the
// failed step the tracker reported, and its live DELETE verdict repeats the verdict auto-results
// read from the stored DELETE metrics. Only leaves are matched, by exact type, so every other
// failure a join holds is kept.
func unreportedDeletePresenterFailures(runErr error, stepFailureReported, verdictReported bool) string {
	leaves := joinedErrorLeaves(runErr)
	unreported := make([]string, 0, len(leaves))
	for _, leaf := range leaves {
		if stepFailureReported && isExactly[*runcontrol.OwnedEngineTerminalFailure](leaf) ||
			verdictReported && isExactly[*runcontrol.DeleteTerminalPolicyFailure](leaf) {
			continue
		}
		unreported = append(unreported, leaf.Error())
	}
	return strings.Join(unreported, "; ")
}

// isExactly reports whether err is itself a T. A wrapper's text adds to the T it wraps, and it may
// wrap other failures with it, so it does not count.
func isExactly[T error](err error) bool {
	_, wraps := err.(interface{ Unwrap() error })
	_, joins := err.(interface{ Unwrap() []error })
	var target T
	return !wraps && !joins && errors.As(err, &target)
}

// joinedErrorLeaves flattens the errors.Join tree in err, in order. Any other error is one leaf,
// because its text adds to what it wraps; that includes fmt.Errorf with more than one %w, whose
// text is not just its children's.
func joinedErrorLeaves(err error) []error {
	if err == nil {
		return nil
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return []error{err}
	}
	children := joined.Unwrap()
	texts := make([]string, 0, len(children))
	for _, child := range children {
		if child == nil {
			return []error{err}
		}
		texts = append(texts, child.Error())
	}
	if len(children) == 0 || strings.Join(texts, "\n") != err.Error() {
		return []error{err}
	}
	var leaves []error
	for _, child := range children {
		leaves = append(leaves, joinedErrorLeaves(child)...)
	}
	return leaves
}

// uniqueStepIDs merges ordered slices of step IDs, removing duplicates and empty entries.
// The order of the first occurrence of each ID is preserved across the provided lists.
func uniqueStepIDs(lists ...[]string) []string {
	total := 0
	for _, ids := range lists {
		total += len(ids)
	}
	out := make([]string, 0, total)
	seen := make(map[string]struct{}, total)
	for _, ids := range lists {
		for _, id := range ids {
			if id == "" {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

// withFailureStep adds the step the run failed in to the steps to fetch, so that its errors.log is
// fetched: a step that fails before it publishes metrics is not in the discovered steps.
func withFailureStep(fetch []string, tracker *portcheck.RunResult) []string {
	if tracker == nil || tracker.FailureStepID == "" || slices.Contains(fetch, tracker.FailureStepID) {
		return fetch
	}
	return uniqueStepIDs(fetch, []string{tracker.FailureStepID})
}

func selectResultStepIDs(expected, fleet, node []string) (selected, runtime []string) {
	runtime = uniqueStepIDs(fleet, node)
	if len(runtime) > 0 {
		return append([]string(nil), runtime...), runtime
	}
	// Older engines may not expose current-run discovery. Preserve that
	// compatibility fallback without mixing planned aliases into a known
	// runtime set.
	return uniqueStepIDs(expected), nil
}

type traceOptions struct {
	Path   string
	Append bool
	Auto   bool
}

func buildHeadlessOptions(traceOpts traceOptions, verbose bool, apiPort string, autoTerminate int, delegateNormalShutdown bool, expectedStepIDs []string) headless.HeadlessOptions {
	return headless.HeadlessOptions{
		TraceFile:              traceOpts.Path,
		TraceAppend:            traceOpts.Append,
		Verbose:                verbose,
		APIPort:                apiPort,
		AutoTerminateSeconds:   autoTerminate,
		DelegateNormalShutdown: delegateNormalShutdown,
		ExpectedStepIDs:        append([]string(nil), expectedStepIDs...),
	}
}

func prepareTraceOptions(explicitPath string, explicitAppend bool, autoResults bool, plannedResultsRoot string, runToken string, warnOut io.Writer) (traceOptions, error) {
	path := strings.TrimSpace(explicitPath)
	if path != "" {
		if err := ensureTracePathWritable(path, explicitAppend); err != nil {
			return traceOptions{}, fmt.Errorf("failed to initialize trace file: %w", err)
		}
		return traceOptions{Path: path, Append: explicitAppend, Auto: false}, nil
	}
	if !autoResults || plannedResultsRoot == "" {
		return traceOptions{}, nil
	}

	name := fmt.Sprintf("spt-%s.trace.log", runToken)
	primaryPath := filepath.Join(plannedResultsRoot, name)
	primaryErr := ensureTracePathWritable(primaryPath, false)
	if primaryErr == nil {
		return traceOptions{Path: primaryPath, Append: false, Auto: true}, nil
	}

	fallbackPath := filepath.Join(".", name)
	if warnOut != nil {
		_, _ = fmt.Fprintf(
			warnOut,
			"Warning: could not initialize auto trace file at %s (%v); falling back to %s\n",
			primaryPath, primaryErr, fallbackPath,
		)
	}
	if fallbackErr := ensureTracePathWritable(fallbackPath, false); fallbackErr != nil {
		return traceOptions{}, fmt.Errorf("failed to initialize fallback trace file: %w", fallbackErr)
	}
	return traceOptions{Path: fallbackPath, Append: false, Auto: true}, nil
}

func ensureTracePathWritable(path string, appendMode bool) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	flags := os.O_CREATE | os.O_WRONLY
	if appendMode {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0o600) // #nosec G304 -- validated local output path
	if err != nil {
		return err
	}
	return f.Close()
}

func appendTraceToResultsManifest(resultsRoot string, tracePath string) error {
	if resultsRoot == "" || tracePath == "" {
		return nil
	}
	manifestPath := filepath.Join(resultsRoot, constants.ResultsManifestFileName)
	content, err := os.ReadFile(manifestPath) // #nosec G304 -- path derived from local results root
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read results manifest: %w", err)
	}
	manifest := &results.Manifest{}
	if err := json.Unmarshal(content, manifest); err != nil {
		return fmt.Errorf("decode results manifest: %w", err)
	}

	destName := filepath.Base(tracePath)
	destPath := filepath.Join(resultsRoot, destName)
	srcAbs, _ := filepath.Abs(tracePath)
	destAbs, _ := filepath.Abs(destPath)
	if srcAbs != destAbs {
		if err := copyFileAtomic(tracePath, destPath); err != nil {
			return fmt.Errorf("copy trace file into results root: %w", err)
		}
	}

	stat, err := os.Stat(destPath)
	if err != nil {
		return fmt.Errorf("stat results trace file: %w", err)
	}
	traceStatus := results.FileStatus{
		Name:        destName,
		Size:        stat.Size(),
		Status:      "ok",
		Modified:    stat.ModTime().UTC().Format(time.RFC3339),
		ContentType: "text/plain",
	}
	replaced := false
	for i := range manifest.RunFiles {
		if manifest.RunFiles[i].Name == destName {
			manifest.RunFiles[i] = traceStatus
			replaced = true
			break
		}
	}
	if !replaced {
		manifest.RunFiles = append(manifest.RunFiles, traceStatus)
	}

	updated, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal updated results manifest: %w", err)
	}
	tmp, err := os.CreateTemp(resultsRoot, ".index.json.trace-*")
	if err != nil {
		return fmt.Errorf("create temp manifest: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err = tmp.Write(updated); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp manifest: %w", err)
	}
	if err = tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp manifest: %w", err)
	}
	if err = os.Rename(tmpPath, manifestPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace results manifest: %w", err)
	}
	return nil
}

func copyFileAtomic(srcPath string, destPath string) error {
	src, err := os.Open(srcPath) // #nosec G304 -- validated local trace path
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	if err := os.MkdirAll(filepath.Dir(destPath), 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(destPath), ".trace-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err = io.Copy(tmp, src); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err = tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err = os.Rename(tmpPath, destPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// shutdownTargetHosts returns the hosts the end-of-run shutdown asks to stop.
// Attached workers run engines that spt did not start, and they stay running
// for the next attach run, so in attach mode only the entry node is asked.
// The entry still ends its own run first, which releases the workers' step
// services.
func shutdownTargetHosts(hosts []*hostparse.HostInfo, attachExisting bool) []*hostparse.HostInfo {
	if attachExisting && len(hosts) > 1 {
		return hosts[:1:1]
	}
	return hosts
}

// requestRunStop asks the entry node to stop the owned run, leaving every
// engine up. The entry owns the distributed step, so one request stops it.
// stopped is false when the entry had no matching active run.
func requestRunStop(ctx context.Context, baseURL string, expectedRunID int64) (stopped bool, err error) {
	client := portcheck.NewSptAPIClient(baseURL, portcheck.DefaultHTTPTimeout)
	return client.StopRun(ctx, expectedRunID)
}

// requestShutdownAll stops the entry node first and waits for its owned run to
// become terminal before stopping workers. The entry owns distributed RMI step
// clients, so worker services must remain available through entry cleanup.
func requestShutdownAll(ctx context.Context, hosts []*hostparse.HostInfo, apiPort string, linger time.Duration,
	expectedRunID int64, debug bool) error {
	if len(hosts) == 0 {
		// default to localhost
		hosts = []*hostparse.HostInfo{{Host: "localhost", Original: "localhost"}}
	}
	type target struct {
		host             *hostparse.HostInfo
		client           *portcheck.SptAPIClient
		shutdownAccepted bool
	}
	targets := make([]target, 0, len(hosts))
	for _, host := range hosts {
		base := fmt.Sprintf("http://%s:%s", host.Host, apiPort)
		client := portcheck.NewSptAPIClient(base, constants.APIPollingTimeout)
		client.SetExpectedRunID(expectedRunID)
		targets = append(targets, target{host: host, client: client})
	}

	type result struct {
		host string
		err  error
	}
	var errs []string
	entry := &targets[0]
	if err := entry.client.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Sprintf("%s: shutdown error: %v", entry.host.Original, err))
	} else {
		entry.shutdownAccepted = true
		if debug {
			logging.LogDebug("auto-results", "entry shutdown requested", "host", entry.host.Original)
		}
		terminalCtx, cancelTerminal := context.WithTimeout(ctx, constants.AutoResultsEntryTerminalTimeout)
		terminalErr := entry.client.WaitForTerminal(terminalCtx)
		cancelTerminal()
		if terminalErr != nil {
			errs = append(errs, fmt.Sprintf(
				"%s: entry terminal wait error: %v", entry.host.Original, terminalErr))
		} else if debug {
			logging.LogDebug("auto-results", "entry run reached terminal shutdown", "host", entry.host.Original)
		}
	}

	ch := make(chan result, len(targets))
	pending := 0
	for index := range targets {
		shutdownTarget := &targets[index]
		if index == 0 && !shutdownTarget.shutdownAccepted {
			continue
		}
		pending++
		go func(current *target) {
			if !current.shutdownAccepted {
				if err := current.client.Shutdown(ctx); err != nil {
					ch <- result{host: current.host.Original, err: fmt.Errorf("shutdown error: %w", err)}
					return
				}
				if debug {
					logging.LogDebug("auto-results", "worker shutdown requested", "host", current.host.Original)
				}
			}
			if err := current.client.WaitForLinger(ctx, linger); err != nil {
				ch <- result{host: current.host.Original, err: fmt.Errorf("linger wait error: %w", err)}
				return
			}
			ch <- result{host: current.host.Original, err: nil}
		}(shutdownTarget)
	}
	for i := 0; i < pending; i++ {
		select {
		case <-ctx.Done():
			if len(errs) == 0 {
				return ctx.Err()
			}
			return fmt.Errorf(
				"some hosts failed shutdown: %s: %w", strings.Join(errs, "; "), ctx.Err())
		case shutdownResult := <-ch:
			if shutdownResult.err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", shutdownResult.host, shutdownResult.err))
				logging.LogError(
					"auto-results", "shutdown host error", shutdownResult.err, "host", shutdownResult.host)
			} else if debug {
				logging.LogDebug("auto-results", "shutdown host ok", "host", shutdownResult.host)
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("some hosts failed shutdown: %s", strings.Join(errs, "; "))
	}
	return nil
}

// validatePortFlag rejects a TCP port flag value outside 1-65535.
func validatePortFlag(flag string, port int) error {
	if port < 1 || port > 65535 {
		return argumentError(fmt.Errorf("--%s must be between 1 and 65535, got %d", flag, port))
	}
	return nil
}

// normalizeAPIPortFlag checks --api-port and returns it. An unset flag is the Spt standard port.
// A set value must be plain decimal digits, after trimming, from 1 to 65535: a sign, an inner space
// or any other character is refused, so a value such as +20041 cannot reach the engine and the API
// URLs in two different forms. The canonical decimal is written back to the flag, so every later
// reader (getAPIPort, the port check, each route and the run metadata) sees 9999 for 09999.
func normalizeAPIPortFlag(cmd *cobra.Command) (int, error) {
	raw, _ := cmd.Flags().GetString(flagAPIPort)
	if raw == "" {
		return constants.DefaultSptAPIPort, nil
	}
	value := strings.TrimSpace(raw)
	if value == "" || strings.TrimLeft(value, "0123456789") != "" {
		return 0, argumentError(fmt.Errorf("--%s must be between 1 and 65535, got %q", flagAPIPort, raw))
	}
	port, err := strconv.Atoi(value)
	if err != nil || port < 1 || port > 65535 {
		return 0, argumentError(fmt.Errorf("--%s must be between 1 and 65535, got %s", flagAPIPort, value))
	}
	if canonical := strconv.Itoa(port); canonical != raw {
		if err := cmd.Flags().Set(flagAPIPort, canonical); err != nil {
			return 0, err
		}
	}
	return port, nil
}

// validateDistinctEnginePorts refuses an API port equal to the RMI registry port. Every engine
// serves both, so its second bind would fail and the run would end on a readiness timeout.
func validateDistinctEnginePorts(apiPort, registryPort int) error {
	if apiPort != registryPort {
		return nil
	}
	return argumentError(fmt.Errorf("--%s and --%s are both %d; every engine serves both ports, so they must differ",
		flagAPIPort, flagRMIRegistryPort, apiPort))
}

// checkPortConflicts checks for and resolves port conflicts before launching
// Spt. headless is the command's effective headless mode: with it, or without
// a terminal on stdin, nobody is asked, and a conflict is left alone unless
// --force is set.
func checkPortConflicts(cmd *cobra.Command, headless bool) error {
	// Get force mode setting
	forceMode, _ := cmd.Flags().GetBool("force")
	interactive := !headless && portConflictStdinIsTerminal()

	// Get API port
	sptPort := getAPIPort(cmd)

	logger := logging.GetLogger()
	logger.Debug("Checking for port conflicts before launching Spt",
		"port", sptPort,
		"force_mode", forceMode,
		"interactive", interactive)

	// The resolver bounds each phase itself, so time at its prompt uses no budget.
	// The command context lets Ctrl-C end a wait for an engine to shut down.
	result, err := resolvePortConflictFunc(commandContext(cmd), sptPort,
		portcheck.ResolveOptions{Force: forceMode, Interactive: interactive})
	// Ctrl-C during detection or at the prompt is reported as an interruption.
	if err != nil && result != nil && result.Message != "" &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return errors.New(result.Message)
	}
	if err != nil {
		logger.Error("Port conflict resolution failed", "error", err.Error())
		return fmt.Errorf("failed to resolve port conflict on %s: %w", sptPort, err)
	}

	// Handle resolution result
	if !result.Success {
		switch result.Strategy {
		case portcheck.StrategyAbort:
			if errors.Is(result.Error, portcheck.ErrPortConflictUnattended) {
				logger.Info("Port conflict left unresolved without an operator decision", "port", sptPort)
				return errors.New(result.Message)
			}
			logger.Info("User chose to abort due to port conflict")
			fmt.Printf("\n❌ Operation cancelled - port %s conflict not resolved\n", sptPort)
			return fmt.Errorf("operation cancelled by user")

		case portcheck.StrategyRetry:
			// An interrupted recheck shows nothing about the port.
			if errors.Is(result.Error, context.Canceled) || errors.Is(result.Error, context.DeadlineExceeded) {
				return errors.New(result.Message)
			}
			// For retry failures, show retry information
			if result.RetryAfter > 0 {
				fmt.Printf("\n⏳ Port %s still in use - you may retry after resolving the conflict\n", sptPort)
				fmt.Printf("Suggested retry delay: %v\n", result.RetryAfter)
			}
			return fmt.Errorf("port %s is still in use: %s", sptPort, result.Message)

		default:
			logger.Error("Port conflict resolution unsuccessful",
				"strategy", string(result.Strategy),
				"message", result.Message)
			fmt.Printf("\n❌ Failed to resolve port %s conflict: %s\n", sptPort, result.Message)
			return fmt.Errorf("port %s conflict resolution failed", sptPort)
		}
	}

	// Success - log and continue
	if result.Strategy != "" {
		logger.Info("Port conflict resolved successfully",
			"port", sptPort,
			"strategy", string(result.Strategy),
			"message", result.Message)

		// Only show success message if there was actually a conflict to resolve
		if result.Strategy != "retry" || !strings.Contains(result.Message, "available") {
			fmt.Printf("✅ Port %s conflict resolved via %s\n", sptPort, result.Strategy)
		}
	} else {
		logger.Debug("No port conflicts detected", "port", sptPort)
	}

	return nil
}

func joinFallbackPreparedCleanup(
	parent context.Context, runErr error, prepared *runcontrol.PreparedRun,
) error {
	if prepared == nil {
		return runErr
	}
	if parent == nil {
		parent = context.Background()
	}
	cleanupCtx, cancel := context.WithTimeout(
		context.WithoutCancel(parent), constants.ContainerCleanupTimeout)
	defer cancel()
	if cleanupErr := prepared.Cleanup(cleanupCtx); cleanupErr != nil {
		return errors.Join(runErr, fmt.Errorf("cleanup prepared run: %w", cleanupErr))
	}
	return runErr
}

// runCmd represents the run command
var runCmd = &cobra.Command{
	Use:   "run <type>",
	Short: "Executes a benchmark test with a specified workload type.",
	Long: fmt.Sprintf(`The 'run' command executes a benchmark test. The <type> argument specifies the workload.

Available workload types:
  write: Perform a write-only test, creating new objects.
  list: Benchmark object listing throughput against a bucket.
  read: Perform a read-only test on pre-existing objects.
  write-verify: Write and verify every successful object, or defer readback for later campaigns.
  read-verify: Verify self-verifying objects from discovery or --items-file.
  mixed: Perform a test with a specified mix of read and write operations.
  delete: Measure DeleteObject or DeleteObjects performance against a frozen inventory.
  mock: Run a mock test using the dummy-mock driver (no S3 endpoint required).
  tables: Benchmark S3 Tables (Iceberg) operations: TPS, compaction, or catalog discovery.

DELETE is destructive. With no source flag it safely seeds a run-owned namespace, then deletes
that frozen inventory. --items-file selects an explicit canonical manifest, or the items.csv an
S3 write --save-items saved, for current-key deletes (--validate-inventory checks that its rows
name real objects; --verify does not catch wrong keys). Existing data is
eligible only with --delete-existing plus an exact --bucket and explicitly supplied --prefix;
whole-bucket selection additionally requires --allow-empty-prefix. DELETE defaults to %d
seeded %s objects, batches %d targets per logical request, and does not verify removal unless
--verify or --validate-inventory enables verification.`, constants.DefaultSeedObjectCount,
		scenario.DefaultDeleteObjectSize, scenario.DefaultDeleteBatchSize),
	Args:         argumentArgs(cobra.ExactArgs(1)), // Enforce that exactly one argument (workload type) is provided
	SilenceUsage: true,                             // Suppress usage on runtime errors; validation will re-enable
	PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
		// Ensure .env and logger are initialized at the subcommand level.
		_ = config.LoadDotEnv()
		if err := initializeLogger(); err != nil { // idempotent
			return err
		}
		// Allow .env/OS env to populate flags before validation.
		return argumentError(applyEnvDefaultsToRunFlags(cmd))
	},
	PreRunE: ValidateRunCommand,
	RunE: func(cmd *cobra.Command, args []string) (runErr error) {
		workloadType := args[0]

		// Validate workload type
		if err := validateRunWorkloadTypeFunc(workloadType); err != nil {
			return argumentError(err)
		}
		// Refuse a --network-mode typo, and normalise an accepted spelling for every route, before the
		// scenario file, any port check or host connection.
		if err := normalizeNetworkModeFlag(cmd); err != nil {
			return argumentError(err)
		}

		// Build scenario parameters
		params, err := buildScenarioParams(workloadType, cmd)
		if err != nil {
			return argumentError(err)
		}

		// Every public run emits schema-v4 metrics, whose distributed identity contract
		// requires a run and cluster ID. Preserve an identity supplied by a replay or
		// imported caller and allocate only when this command created fresh parameters.
		if params.RunID <= 0 {
			params.RunID = time.Now().UnixMilli()
		}
		recordEffectiveDedupe(&params)
		writeDeleteSeedConcurrencyWarning(cmd.ErrOrStderr(), params)
		writeDeleteExistingSafetyWarning(cmd.ErrOrStderr(), params)

		// Seed size warning for read workloads
		if workloadType == WorkloadTypeRead {
			warnSeedSize(params)
		}

		// Parse and validate test hosts before the bundle is written, so --generate-only refuses them too.
		testHostsStr, _ := cmd.Flags().GetString("test-hosts")
		minHosts, _ := cmd.Flags().GetInt("min-hosts")
		attachExisting, _ := cmd.Flags().GetBool(flagAttachExistingWorkers)

		hostInfos, err := hostparse.ParseTestHosts(testHostsStr)
		if err != nil {
			return argumentError(fmt.Errorf("invalid test hosts: %w", err))
		}

		// Set default min-hosts to total host count if not specified
		if minHosts == 0 {
			minHosts = len(hostInfos)
		}

		if minHosts < 1 {
			return argumentError(fmt.Errorf("min-hosts must be at least 1"))
		}

		// Validate min-hosts doesn't exceed total hosts
		if minHosts > len(hostInfos) {
			return argumentError(fmt.Errorf("min-hosts (%d) cannot exceed total hosts (%d)", minHosts, len(hostInfos)))
		}

		if attachExisting && len(hostInfos) < 2 {
			return argumentError(fmt.Errorf("--%s requires at least two hosts (entry + worker)", flagAttachExistingWorkers))
		}

		// Lock the base timestamp so every generator used during preparation
		// observes one run identity.
		params.BaseTimestamp = scenario.BaseTimestamp()
		if _, err := scenario.BuildEngineStartupArgs(params); err != nil {
			return argumentError(err)
		}
		generateOnly, _ := cmd.Flags().GetBool("generate-only")
		scenarioFile := fmt.Sprintf("spt-scenario-%d.js", time.Now().Unix())
		scenarioPath := filepath.Join(".", scenarioFile)
		prepared, err := prepareRunBundle(params, scenarioPath, generateOnly || params.KeepScenario)
		if err != nil {
			return err
		}
		preparedCleanupDelegated := false
		defer func() {
			if !preparedCleanupDelegated {
				runErr = joinFallbackPreparedCleanup(commandContext(cmd), runErr, prepared)
			}
		}()
		params = prepared.Params()
		scenarioContent := string(prepared.ScenarioJS())
		expectedStepIDs := prepared.ExpectedStepIDs()
		verificationRun := scenario.IsIntegrityWorkload(params)
		if params.WorkloadType == WorkloadTypeDelete && params.SelectionOrder == scenario.SelectionOrderCanonical {
			fmt.Println("DELETE selection order: canonical. Cross-tool comparisons may be affected by input ordering.")
		}
		if params.WorkloadType == WorkloadTypeDelete && params.DeleteSavedItems != nil {
			fmt.Println(savedItemsSourceLine(params.DeleteSavedItems))
		}
		for _, notice := range integrityCostNotices(params) {
			fmt.Println(notice)
		}

		// Log scenario identity without retaining potentially sensitive content.
		logger := logging.GetLogger()
		scenarioDigest := sha256.Sum256(prepared.ScenarioJS())
		logger.Debug("Generated scenario file",
			"file", scenarioPath,
			"bytes", len(prepared.ScenarioJS()),
			"sha256", fmt.Sprintf("%x", scenarioDigest))

		// Phase 1: Parse results options (flags) and log them for visibility
		resultsOpts := buildResultsOptions(cmd)
		logger.Debug("Results options parsed",
			"auto_results", resultsOpts.AutoResults,
			"results_dir", resultsOpts.ResultsDir,
			"label", resultsOpts.Label,
			"debug", resultsOpts.Debug)

		// Check if generate-only flag is set
		if generateOnly {
			writeIgnoredFlagWarnings(cmd.ErrOrStderr(), cmd, workloadType)
			writeDedupePartSizeWarning(cmd.ErrOrStderr(), params)
			writeDedupeOverrideWarning(cmd.ErrOrStderr(), params)
			writeDedupeEnvNotice(cmd.ErrOrStderr(), cmd)
			fmt.Printf("Generated scenario file: %s\n", scenarioPath)
			fmt.Printf("\nSelected Options:\n%s\n", formatScenarioParams(params))
			fmt.Printf("\nScenario content:\n%s\n", scenarioContent)
			return nil
		}

		skipImagePull, _ := cmd.Flags().GetBool(flagSkipImagePull)
		if skipImagePull {
			_ = os.Setenv(constants.EnvSkipImagePull, "true")
			fmt.Println(skipImagePullMessage)
		} else {
			_ = os.Unsetenv(constants.EnvSkipImagePull)
		}

		// --spt-image overrides the engine image (precedence: flag > SPT_IMAGE env >
		// version-matched default). Set the env so constants.EffectiveSptImage picks it up.
		if sptImageFlag, _ := cmd.Flags().GetString(flagSptImage); strings.TrimSpace(sptImageFlag) != "" {
			_ = os.Setenv(constants.EnvSptImage, strings.TrimSpace(sptImageFlag))
		}

		if params.S3Driver == scenario.S3DriverRdma && workloadType != WorkloadTypeMock && workloadType != WorkloadTypeTables {
			_ = os.Setenv(constants.EnvRdmaEnabled, "true")
			fmt.Println("RDMA mode enabled: using s3-rdma driver with device passthrough.")
		} else {
			_ = os.Unsetenv(constants.EnvRdmaEnabled)
		}
		if params.S3Driver == scenario.S3DriverAws {
			fmt.Println("Using AWS SDK S3 driver (s3-aws).")
		}

		integrityIdentityTier, _ := cmd.Flags().GetString(flagIntegrityRuntimeIdentityTier)

		logger.Debug("Parsed test hosts",
			"total_hosts", len(hostInfos),
			"min_hosts", minHosts,
			"hosts", testHostsStr,
			"attach_existing", attachExisting)
		useMultiHostOrchestrator := shouldUseMultiHostOrchestrator(hostInfos)

		// The port check asks an operator only outside headless mode, so the
		// mode is settled before it.
		headlessMode := shouldRunHeadlessForRun(cmd)

		// The local single-host runner owns Docker on the controller, so it
		// needs the controller port check. Remote and multi-host runs perform
		// port preflight on each configured Docker host instead.
		if !useMultiHostOrchestrator {
			if err := checkPortConflicts(cmd, headlessMode); err != nil {
				return err
			}
		}

		sptImage := constants.EffectiveSptImage()
		networkMode, _ := cmd.Flags().GetString("network-mode")
		rmiPortStart, _ := cmd.Flags().GetInt("rmi-port-start")
		rmiPortCount, _ := cmd.Flags().GetInt("rmi-port-count")
		autoTerminate, _ := cmd.Flags().GetInt("auto-terminate-seconds")
		apiPort := getAPIPort(cmd)
		baseURL := deriveBaseURL(apiPort, hostInfos)
		traceFileFlag, _ := cmd.Flags().GetString("trace-file")
		traceAppendFlag, _ := cmd.Flags().GetBool("trace-append")
		runToken := time.Now().UTC().Format("20060102.150405.000")
		plannedResultsRoot := ""
		if resultsOpts.AutoResults {
			plannedResultsRoot = filepath.Join(resultsOpts.ResultsDir, fmt.Sprintf("%s-%s", resultsOpts.Label, runToken))
		}
		traceOpts, err := prepareTraceOptions(traceFileFlag, traceAppendFlag, resultsOpts.AutoResults, plannedResultsRoot, runToken, os.Stdout)
		if err != nil {
			return err
		}
		poolSizing, err := planPoolSizing(commandContext(cmd), params, prepared.Plan().Steps, hostInfos, sptImage, attachExisting)
		if err != nil {
			return err
		}
		metadata := buildRunMetadata(runMetadataInput{
			WorkloadType:         workloadType,
			Params:               params,
			ScenarioPath:         scenarioPath,
			ResultsOptions:       resultsOpts,
			HostInfos:            hostInfos,
			TestHostsRaw:         testHostsStr,
			MinHosts:             minHosts,
			AttachExisting:       attachExisting,
			NetworkMode:          networkMode,
			RMIPortStart:         rmiPortStart,
			RMIPortCount:         rmiPortCount,
			APIPort:              apiPort,
			BaseURL:              baseURL,
			ExpectedStepIDs:      expectedStepIDs,
			SptImage:             sptImage,
			Command:              cmd,
			AutoTerminateSeconds: autoTerminate,
		})
		metadata.PoolSizing = poolSizing
		metadata.preparedInputs = true
		metadata.preparedCleanup = prepared.Cleanup
		metadata.preparedScenarioJS = prepared.ScenarioJS()
		metadata.preparedDefaultsYAML = prepared.DefaultsYAML()
		metadata.TraceFile = traceOpts.Path
		metadata.TraceAuto = traceOpts.Auto
		if plannedResultsRoot != "" {
			metadata.ResultsRoot = plannedResultsRoot
		}
		if verificationRun && !useMultiHostOrchestrator && len(hostInfos) == 1 {
			localHost := hostInfos[0]
			metadata.runtimeIdentityProvider = func() (*tui.DistributedRuntimeIdentityEvidence, error) {
				identity, err := preflight.NewDefaultChecker().InspectImageIdentity(
					context.Background(), localHost, sptImage)
				if err != nil {
					return nil, err
				}
				return &tui.DistributedRuntimeIdentityEvidence{
					Tier:           tui.RuntimeIdentityTierAvailableImage,
					ImageReference: sptImage,
					ImageID:        identity.ID,
					Participants: []tui.DistributedRuntimeIdentityParticipant{{
						Host:        localHost.Original,
						ImageID:     identity.ID,
						RepoDigests: append([]string(nil), identity.RepoDigests...),
					}},
				}, nil
			}
		}

		var summaryWriter *summaryMessageWriter
		var setSummarySink func(func(string))
		progressOut := io.Writer(os.Stdout)
		if resultsOpts.AutoResults {
			summaryWriter = newSummaryMessageWriter()
			if headlessMode {
				summaryWriter.SetSink(func(line string) {
					fmt.Println(line)
				})
			} else {
				progressOut = summaryWriter
			}
			setSummarySink = summaryWriter.SetSink
		}

		// Construct the host orchestrator now (before starting the
		// auto-results background tracker below) so FinalizeDiagnosticsAndCleanup
		// can run as startAutoResults' pre-summary hook. Construction itself is
		// cheap (no I/O) — ConnectHosts and everything else that actually talks
		// to the hosts still happens later, in its original place.
		var multiHostOrchestrator *tui.MultiHostOrchestrator
		if useMultiHostOrchestrator {
			rmiConfig := tui.RMIConfig{
				NetworkMode: networkMode,
				PortStart:   rmiPortStart,
				PortCount:   rmiPortCount,
			}
			multiHostOrchestrator = tui.NewMultiHostOrchestratorWithRMI(hostInfos, minHosts, rmiConfig)
			multiHostOrchestrator.SetAPIPort(apiPort)
			multiHostOrchestrator.SetRMIRegistryPort(params.RMIRegistryPort)
			// Provide image to orchestrator for preflight image checks
			multiHostOrchestrator.SetImage(sptImage)
			multiHostOrchestrator.SetAttachExistingWorkers(attachExisting)
			multiHostOrchestrator.SetResultsRoot(plannedResultsRoot)
			multiHostOrchestrator.SetRuntimeIdentityRecorder(func(evidence tui.DistributedRuntimeIdentityEvidence) {
				metadata.RuntimeIdentity = &evidence
			})
			multiHostOrchestrator.SetIntegrityRuntimeIdentityTier(integrityIdentityTier)
			metadata.metricContributors = multiHostOrchestrator.MetricContributorIDs
			metadata.executionHosts = lockedExecutionHosts(multiHostOrchestrator)
		}
		var runSession *runcontrol.Session
		if resultsOpts.AutoResults {
			runSession = runcontrol.NewSession()
		}
		finalizeRunSession := func(ctx context.Context) {
			if runSession == nil {
				return
			}
			finalization := runSession.FinalizeResources(ctx)
			if metadata != nil {
				metadata.resourceFinalization = &finalization
			}
			if err := finalization.Error(); err != nil {
				logger.Warn("Diagnostics collection/cleanup completed with warnings", "error", err.Error())
			}
		}

		// Start background auto-results tracker/fetcher if enabled.
		runContext := commandContext(cmd)
		var integrityOptions *integrity.FinalizeOptions
		if verificationRun {
			verifyPlan, ok := prepared.VerificationPlan()
			if !ok {
				return fmt.Errorf("prepared verification run is missing its typed plan")
			}
			integrityOptions = buildIntegrityFinalizeOptions(params, verifyPlan)
		}
		var autoMonitor *autoResultsMonitor
		onSubmitted := func() {
			if autoMonitor != nil {
				autoMonitor.Arm()
			}
		}
		launchHooks := tui.NewLaunchHooks(onSubmitted)
		if runSession != nil {
			launchHooks = tui.NewSessionLaunchHooks(runSession, onSubmitted)
		}
		forceMode, _ := cmd.Flags().GetBool("force")
		verbose, _ := cmd.Flags().GetBool("verbose")
		participantPlan := func() ([]engineinfo.ParticipantDescriptor, error) {
			if useMultiHostOrchestrator {
				return distributedRunEnginePlan(
					multiHostOrchestrator,
					apiPort,
					strings.EqualFold(params.WorkloadType, scenario.WorkloadTypeList),
				)
			}
			return localRunEnginePlan(apiPort)
		}
		launchHooks = attachEngineIdentityGate(
			launchHooks,
			engineinfo.NewCollector(engineinfo.NewClient()),
			engineIdentityGateOptions{
				force: forceMode, verbose: verbose,
				autoResults: resultsOpts.AutoResults, resultsRoot: plannedResultsRoot,
				runID: params.RunID, metadata: metadata, descriptors: participantPlan,
			},
		)
		startAutoResultsMonitoring := func() {
			if resultsOpts.AutoResults && autoMonitor == nil {
				autoMonitor = startAutoResultsFunc(runContext, baseURL, resultsOpts.Label, resultsOpts.ResultsDir, expectedStepIDs, params.RunID, resultsOpts.Debug, shutdownTargetHosts(hostInfos, attachExisting), apiPort, resultsOpts.ShutdownOnComplete, resultsOpts.ShutdownLingerSec, scenarioPath, metadata, progressOut, summaryWriter, traceOpts.Path, finalizeRunSession, integrityOptions)
				if autoMonitor != nil {
					autoMonitor.BindSession(runSession)
					preparedCleanupDelegated = true
				}
			}
		}
		var autoOutcome autoResultsOutcome
		autoOutcomeReceived := false
		waitForAutoResults := func() {
			if autoMonitor == nil {
				return
			}
			// The coordinator's phases are independently bounded. Joining it here
			// prevents Cobra/root os.Exit from abandoning mandatory cleanup.
			autoOutcome = <-autoMonitor.done
			autoOutcomeReceived = true
		}
		finalizeTraceArtifact := func() {
			if err := appendTraceToResultsManifest(plannedResultsRoot, traceOpts.Path); err != nil {
				logger.Debug("Failed to finalize trace artifact in results manifest",
					"results_root", plannedResultsRoot,
					"trace_file", traceOpts.Path,
					"error", err.Error())
			}
		}
		// finishRun joins auto-results and resolves the exit status. A run the
		// auto-terminate deadline stopped while healthy exits 0, once the stop
		// is confirmed.
		finishRun := func(err error, cleaner replayContainerCleaner) error {
			autoTerminated, normalizedErr := normalizeHeadlessAutoTerminate(err, cleaner, 30*time.Second)
			waitForAutoResults()
			finalizeTraceArtifact()
			writeAutoTerminateClosing(runClosingOut, autoTerminate, autoTerminated, err, autoMonitor != nil, autoOutcome)
			return resolveRunCompletionError(normalizedErr, autoOutcome, autoOutcomeReceived, params)
		}

		// Get endpoint for display
		endpoint, _ := cmd.Flags().GetString("endpoint")
		if workloadType == WorkloadTypeMock {
			endpoint = "dummy-mock"
		}

		writeIgnoredFlagWarnings(cmd.ErrOrStderr(), cmd, workloadType)
		writeDedupePartSizeWarning(cmd.ErrOrStderr(), params)
		writeDedupeOverrideWarning(cmd.ErrOrStderr(), params)
		writeDedupeEnvNotice(cmd.ErrOrStderr(), cmd)
		fmt.Printf("Launching %s workload against %s...\n", workloadType, endpoint)
		fmt.Printf("Container: %s\n", sptImage)

		// The host orchestrator also handles a single remote host. The legacy
		// single-host runner owns local Docker and is appropriate only when the
		// one configured host is local.
		if useMultiHostOrchestrator {
			// Warn if using bridge mode with multiple hosts (distributed testing)
			if networkMode == constants.BridgeNetworkMode {
				fmt.Println("⚠️  WARNING: Bridge networking may not work for distributed testing.")
				fmt.Println("   Java RMI requires host networking for inter-node communication.")
				fmt.Println("   Consider using --network-mode host (the default).")
				fmt.Println()
			}

			if len(hostInfos) == 1 {
				fmt.Printf("Remote-host mode: %s\n", hostInfos[0].Original)
			} else {
				fmt.Printf("Multi-host mode: %d hosts, minimum required: %d\n", len(hostInfos), minHosts)
			}
			if attachExisting {
				fmt.Println("Attach mode enabled: expecting worker nodes prestarted with --run-node; spt will launch the entry node.")
			}

			// Already constructed above (before startAutoResults) so its
			// FinalizeDiagnosticsAndCleanup could be wired in as a pre-summary hook.
			orchestrator := multiHostOrchestrator
			ctx := runContext

			// Respect force cleanup for preflight conflicts
			orchestrator.SetForceCleanup(forceMode)

			// Connect to all hosts
			err := connectMultiHostOrchestratorFunc(ctx, orchestrator)
			if err != nil {
				return fmt.Errorf("failed to connect to required hosts: %w", err)
			}
			if scenario.RequiresIntegrityRuntimeIdentity(params) {
				if _, err := prepareDistributedIntegrityRuntimeIdentityFunc(ctx, orchestrator, sptImage); err != nil {
					return err
				}
			}
			metadata.readyHosts = readyHostCountFunc(orchestrator)
			startAutoResultsMonitoring()

			// Check if we should run in headless mode
			if headlessMode {
				verbose, _ := cmd.Flags().GetBool("verbose")

				delegateShutdownToAutoResults := resultsOpts.AutoResults && resultsOpts.ShutdownOnComplete
				options := buildHeadlessOptions(traceOpts, verbose, "", autoTerminate, delegateShutdownToAutoResults, expectedStepIDs)
				options.ShutdownLingerSec = resultsOpts.ShutdownLingerSec
				options.Context = runContext
				options.LaunchHooks = launchHooks
				options.ScenarioContent = prepared.ScenarioJS()
				options.DefaultsContent = prepared.DefaultsYAML()

				if autoTerminate > 0 {
					fmt.Printf("Auto-terminate: will stop after %d seconds\n", autoTerminate)
				}

				err := startMultiHostHeadlessRunFunc(orchestrator, sptImage, scenarioPath, params, options)
				if err != nil && autoMonitor != nil && !launchHooks.NormalEvidencePermitted() {
					autoMonitor.Cancel()
				}
				return finishRun(err, orchestrator)
			}

			fmt.Printf("Starting multi-host TUI...\n\n")
			if autoTerminate > 0 {
				fmt.Printf("Auto-terminate: will stop after %d seconds\n", autoTerminate)
			}
			verbose, _ := cmd.Flags().GetBool("verbose")
			err = startMultiHostTUIRunFunc(
				orchestrator, sptImage, scenarioPath, params, tui.RunOptions{
					Context:              runContext,
					Verbose:              verbose,
					AutoTerminateSeconds: autoTerminate,
					SetSummarySink:       setSummarySink,
					TracePath:            traceOpts.Path,
					TraceAppend:          traceOpts.Append,
					LaunchHooks:          launchHooks,
					ScenarioContent:      prepared.ScenarioJS(),
					DefaultsContent:      prepared.DefaultsYAML(),
				})
			if err != nil && autoMonitor != nil && !launchHooks.NormalEvidencePermitted() {
				autoMonitor.Cancel()
			}
			return finishRun(err, nil)
		}

		// Single host mode (existing logic)
		startAutoResultsMonitoring()
		// Check if we should run in headless mode
		if headlessMode {
			verbose, _ := cmd.Flags().GetBool("verbose")

			options := buildHeadlessOptions(traceOpts, verbose, apiPort, autoTerminate, false, nil)
			options.ShutdownLingerSec = resultsOpts.ShutdownLingerSec
			options.Context = runContext
			options.NetworkMode = networkMode
			options.ResultsRoot = plannedResultsRoot
			options.LaunchHooks = launchHooks
			options.ScenarioContent = prepared.ScenarioJS()
			options.DefaultsContent = prepared.DefaultsYAML()
			// KeepScenario is now passed via params, not options.
			if autoTerminate > 0 {
				fmt.Printf("Auto-terminate: will stop after %d seconds\n", autoTerminate)
			}

			err := startLocalHeadlessRunFunc(sptImage, scenarioPath, params, options)
			if err != nil && autoMonitor != nil && !launchHooks.NormalEvidencePermitted() {
				autoMonitor.Cancel()
			}
			return finishRun(err, nil)
		}

		fmt.Printf("Starting TUI...\n\n")
		// Launch TUI with the scenario file
		if autoTerminate > 0 {
			fmt.Printf("Auto-terminate: will stop after %d seconds\n", autoTerminate)
		}
		err = startLocalTUIRunFunc(
			sptImage, scenarioPath, params, tui.RunOptions{
				Context:              runContext,
				Verbose:              verbose,
				APIPort:              apiPort,
				NetworkMode:          networkMode,
				ResultsRoot:          plannedResultsRoot,
				AutoTerminateSeconds: autoTerminate,
				SetSummarySink:       setSummarySink,
				TracePath:            traceOpts.Path,
				TraceAppend:          traceOpts.Append,
				LaunchHooks:          launchHooks,
				ScenarioContent:      prepared.ScenarioJS(),
				DefaultsContent:      prepared.DefaultsYAML(),
			})
		if err != nil && autoMonitor != nil && !launchHooks.NormalEvidencePermitted() {
			autoMonitor.Cancel()
		}
		return finishRun(err, nil)
	},
}

func init() {
	rootCmd.AddCommand(runCmd)

	// Target Connection Options (Required for S3, optional for mock)
	runCmd.Flags().StringSliceP("endpoints", "e", []string{}, "One or more S3 endpoint URLs (comma-separated or repeatable)")
	runCmd.Flags().String("endpoint", "", "Deprecated: alias for --endpoints (single value)")
	_ = runCmd.Flags().MarkHidden("endpoint")
	runCmd.Flags().Bool("slice-endpoints", false, "Partition endpoints across nodes in distributed runs")
	runCmd.Flags().StringP("access-key", "a", "", "The S3 access key credential")
	runCmd.Flags().StringP("secret-key", "s", "", "The S3 secret key credential")
	registerBucketSetFlags(runCmd.Flags())
	runCmd.Flags().String("prefix", "", "Write/write-verify: generated-key prefix (literal, include trailing / for a directory); seeded DELETE: owned namespace root; guarded existing DELETE: exact S3 prefix without a leading slash; list/read-verify: listing constraint")
	runCmd.Flags().String("region", "", "AWS region for S3 requests (env S3_REGION); empty uses the region of a standard AWS endpoint, else us-east-1")
	runCmd.Flags().Bool(flagProvisionTargetBucket, true, "Create a missing target bucket before the phase that writes the run's objects; false still checks that every target bucket exists and is accessible. Never clears or deletes a bucket")
	runCmd.Flags().Bool(flagBucketMetrics, true, "Record per-bucket counts and timings for a step with more than one target bucket, in metrics.bucket.total.csv and metrics.bucket.steady.total.csv; false records and writes none of them")
	registerEndpointSelectionFlags(runCmd.Flags())
	runCmd.Flags().Int("auth-version", 4, "S3 authentication signature version (2 or 4; default 4)")

	// Workload Definition Options
	runCmd.Flags().IntP("threads", "t", 1, "Number of parallel client threads to run (e.g., 16)")
	runCmd.Flags().String("range-size", "", "Partial READ length in bytes or binary units (e.g. 64KiB); Netty S3 only")
	runCmd.Flags().String("range-offset", "", "Fixed partial READ offset; omitted selects a random aligned offset")
	runCmd.Flags().String("range-align", "", "Partial READ alignment in bytes or binary units; 0 and 1 mean byte alignment")
	runCmd.Flags().StringP("object-size", "o", "", fmt.Sprintf("Object size (e.g., 1MiB, 256KiB, 4GiB); seeded DELETE defaults to %s", scenario.DefaultDeleteObjectSize))
	runCmd.Flags().Float64("object-data-compressibility", 0.0, "Compressibility percentage of object payloads (0.0 to 100.0, default 0.0)")
	runCmd.Flags().Bool("object-data-dedupable", true, "Allow object payloads to be deduplicated by the storage array (default true)")
	runCmd.Flags().String(flagObjectDataDedupeRatio, "", "Target dedupe ratio N or N:1 (1 to 10000); 0 is off and cancels an env ratio; not with --object-data-dedupable or file payload input")
	runCmd.Flags().String(flagObjectDataDedupeUnit, "", "Dedupe block unit: a power of two from 4KiB, e.g. 128KiB (default 128KiB); needs an active ratio")
	runCmd.Flags().String(flagObjectDataDedupeSalt, "", "Run salt for the target ratio, unsigned 64-bit decimal or 0x hex (default: drawn at random); needs an active ratio")
	runCmd.Flags().IntP("object-count", "n", 0, "Fixed object count; seeded DELETE creates this many identities, while manifest/existing-prefix DELETE caps the canonical selection")
	runCmd.Flags().Int(flagDeleteBatchSize, scenario.DefaultDeleteBatchSize, fmt.Sprintf("Standalone DELETE logical request size (the minimum %d uses DeleteObject; larger values up to %d use DeleteObjects)", scenario.MinDeleteBatchSize, scenario.MaxDeleteBatchSize))
	runCmd.Flags().Bool(flagDeleteExisting, false, "Destructive DELETE opt-in: discover and freeze current keys under the exact --bucket/--prefix before timing")
	runCmd.Flags().Bool(flagAllowEmptyPrefix, false, "Second destructive DELETE opt-in required with --delete-existing --prefix='' to select an entire bucket")
	runCmd.Flags().Int64(flagMaxFailedObjects, scenario.DefaultMaxFailedObjects, "Maximum operational DELETE object failures permitted; the budget trips only above this object count")
	runCmd.Flags().Float64(flagMaxFailurePercent, 0, "Maximum cumulative operational DELETE object failure percentage (0-100); mutually exclusive with --max-failed-objects")
	runCmd.Flags().Duration(flagFailureBudgetGrace, scenario.DefaultFailureBudgetGrace, "Measured-phase grace before evaluating a positive DELETE failure percentage")
	runCmd.Flags().Bool(flagValidateInventory, false, "Strictly require every selected DELETE identity to exist before the timed phase; enables post-verification unless --verify is explicitly false")
	runCmd.Flags().Bool(flagVerifyDelete, false, "Verify the full applicable DELETE inventory after timing (default false)")
	runCmd.Flags().Duration(flagVerificationTimeout, scenario.DefaultDeleteVerificationTimeout, "Independent timeout for each enabled DELETE pre-validation or post-verification phase")
	runCmd.Flags().StringP("duration", "d", "", "Defines the workload by a fixed time duration (e.g., 5m, 1h)")
	runCmd.Flags().Int(flagPrefixShards, prefixShardsAuto, "Generated-key prefix directories (-1 = auto from configured aggregate concurrency, 0 = disabled)")

	// Multipart Upload Options
	runCmd.Flags().String("part-size", "", "Enable multipart upload with the given part size (e.g., 5MiB, 64MiB, 256MiB; legacy MB also accepted)")
	runCmd.Flags().Int("mpu-concurrent-objects", 0, "Max multipart uploads in flight, or split reads being started (0 = derived from --threads)")
	runCmd.Flags().Int("mpu-concurrent-parts", 0, "Max concurrent parts or ranges in flight per multipart upload or split read (0 = derived from --threads)")

	// Test Behavior Options
	runCmd.Flags().Int("seed-objects", constants.DefaultSeedObjectCount, "Number of objects to pre-create for read benchmarks and duration-based standalone DELETE")
	runCmd.Flags().Bool("cleanup", false, "Best-effort deletion of SPT-created objects after the benchmark; DELETE permits this only for seeded mode")
	runCmd.Flags().Bool(flagDeferVerification, false, "Write-verify only: stop after durable nonempty CREATE evidence and defer readback (env: SPT_DEFER_VERIFICATION)")
	runCmd.Flags().String(flagVersions, scenario.VersionsCurrent, "Read-verify prefix discovery: current or all object versions")
	runCmd.Flags().Bool(flagCreatePrefix, false, "Deprecated: has no effect")
	_ = runCmd.Flags().MarkDeprecated(flagCreatePrefix, createPrefixDeprecation)
	runCmd.Flags().StringP(flagOutputDir, "O", "", "Deprecated: has no effect; use --results-dir")
	_ = runCmd.Flags().MarkDeprecated(flagOutputDir, outputDirDeprecation)
	runCmd.Flags().Bool("generate-only", false, "Generate the scenario file without running Docker or Spt")
	// Headless auto-termination
	runCmd.Flags().Int("auto-terminate-seconds", 0, "Stop the run N seconds after the CLI has connected to the hosts, covering engine start-up, launch and the run; exits 0 if the run was healthy up to the deadline and the stop is confirmed, while a DELETE or verification workload stopped there exits 1 because it did not complete (0 = unlimited)")
	runCmd.Flags().Bool("keep-scenario", false, "Keep the scenario file after the test completes (default: delete on success)")
	runCmd.Flags().Bool("save-items", false, "Save items.csv to the results directory (write workloads only; can be large for high-throughput runs)")
	runCmd.Flags().String("items-file", "", "Path to a local items.csv for read, a canonical manifest for read-verify, or for explicit-manifest DELETE a canonical manifest or an S3 write's saved items.csv (current-key deletes); mutually exclusive with --delete-existing")
	runCmd.Flags().Bool("allow-empty-selection", false, "Allow a clean empty read-verify selection to succeed")
	runCmd.Flags().Int("integrity-max-console-failures", 20, "Maximum integrity failures sampled on the console (0 suppresses samples; env: SPT_INTEGRITY_MAX_CONSOLE_FAILURES)")
	runCmd.Flags().String(flagIntegrityRuntimeIdentityTier, constants.IntegrityRuntimeIdentityTierImage, "Distributed verification or guarded-prefix DELETE identity tier: image or payload (env: SPT_INTEGRITY_RUNTIME_IDENTITY_TIER)")
	runCmd.Flags().Bool(flagReadShuffle, false, "Read workload: shuffle items within each fetched batch before issuing reads (widens randomness, increases engine buffer usage, and does not guarantee storage-cache avoidance)")
	runCmd.Flags().Int(flagReadShuffleBatchSize, 0, fmt.Sprintf("Read workload: batch size to use with --shuffle (0 = use the bounded default, max %d)", constants.ReadShuffleMaxBatchSize))
	runCmd.Flags().Bool(flagRandomObjects, false, "Read workload: pick each read's object uniformly at random, with replacement, from the engine's share of the item list instead of reading the list in order (each engine holds its share in memory; unlike --shuffle, which only reorders each batch)")
	runCmd.Flags().Int(flagReadPhasePauseSeconds, scenario.DefaultReadPhasePauseSeconds, "Read workload: seconds to settle between seed, read, and cleanup phases")
	runCmd.Flags().Bool("force", false, "Resolve port conflicts and permit known engine build mismatches; does not override invalid build information or collection failures")

	// Mixed Workload Distribution Options (defaults: GET 45 / STAT 30 / PUT 15 / DELETE 10)
	runCmd.Flags().Int("get-distrib", scenario.MixedDefaultGetDistrib, "Percentage of GET (read) operations for mixed workload (default: 45)")
	runCmd.Flags().Int("stat-distrib", scenario.MixedDefaultStatDistrib, "Percentage of STAT (HEAD) operations for mixed workload (default: 30)")
	runCmd.Flags().Int("put-distrib", scenario.MixedDefaultPutDistrib, "Percentage of PUT (write) operations for mixed workload (default: 15)")
	runCmd.Flags().Int("delete-distrib", scenario.MixedDefaultDeleteDistrib, "Percentage of DELETE operations for mixed workload (default: 10)")
	runCmd.Flags().String("read-items-file", "", "Items file for mixed workload READ pool (skips seed phase; --cleanup not allowed)")
	runCmd.Flags().String("delete-items-file", "", "Items file to pre-populate mixed workload DELETE queue (relaxes delete<=put constraint; --cleanup not allowed)")
	runCmd.Flags().Int("service-threads", 0, "Engine virtual-thread carrier parallelism (0 = JVM default, env: SPT_SERVICE_THREADS)")
	runCmd.Flags().StringArray(flagEngineOverride, []string{}, "Advanced engine defaults override as path=value; repeat for multiple overrides (for example: storage.driver.threads=6, env: SPT_ENGINE_OVERRIDES). The value is read as YAML; a URI argument or header entry such as storage.net.http.uri.args.tid=0012 is sent as typed, and in a map literal quote the values: storage.net.http.uri.args={tid: \"0012\"}")
	runCmd.Flags().String("api-port", "", "Spt API port for every engine in the run (defaults to 9999, legacy: 43234)")
	runCmd.Flags().Bool(flagSkipImagePull, false, skipImagePullFlagHelp)
	runCmd.Flags().String(flagSptImage, "", "Override the engine image ref (default: matches the CLI version, e.g. ...:v5.10.3; dev builds use ...:spt_dev; env: SPT_IMAGE)")

	// Results Retrieval Options (Phase 1: flags + parsing only)
	runCmd.Flags().Bool("auto-results", true, "Automatically retrieve results artifacts at end of run")
	runCmd.Flags().String("results-dir", "./results", "Directory to write retrieved results artifacts")
	runCmd.Flags().String("label", "", "Optional label used for output directory naming and as the step ID prefix (default: mt)")
	runCmd.Flags().Bool("auto-results-debug", false, "Enable verbose debug logs for auto-results completion detection")
	// Phase 5 shutdown controls
	runCmd.Flags().Bool("shutdown-on-complete", true, "After fetching results, request /shutdown on all Spt hosts; with --attach-existing, on the entry node only")
	runCmd.Flags().Int("shutdown-linger", 5, "Seconds to wait for /status linger after /shutdown")

	// Multi-Host Options
	runCmd.Flags().String("test-hosts", "127.0.0.1",
		`Comma-separated list of Docker hosts for distributed testing.
Format: [user@]host[,[user@]host...]
Examples:
  - Single local: "127.0.0.1" (default)
  - Multiple remote: "root@node1,root@node2"
  - Mixed: "127.0.0.1,admin@worker1,root@worker2"

Requirements:
  - SSH key-based authentication must be configured for remote hosts
  - Docker must be accessible to the SSH user on remote hosts
  - No password prompts are supported (use ssh-agent or passwordless keys)

For remote hosts, spt will connect via SSH to manage Docker containers.
Ensure your SSH keys are configured: ssh-add ~/.ssh/id_rsa`)

	runCmd.Flags().Int("min-hosts", 0,
		`Minimum number of hosts that must connect successfully.
Default: All hosts specified in --test-hosts must connect.
Example: --test-hosts "host1,host2,host3" --min-hosts 2
         (continues if at least 2 hosts connect)`)
	runCmd.Flags().Bool(flagAttachExistingWorkers, false, "Attach to prestarted worker nodes, which must serve the run's --api-port and --rmi-registry-port; spt still launches the entry node")

	// RMI Configuration Options (for distributed testing)
	runCmd.Flags().String("network-mode", "host", "Docker network mode: 'host' (default, required for RMI) or 'bridge'")
	runCmd.Flags().String(flagInterfaces, "", "Spread each engine's connections over a NIC set: auto, or interface names, IPv4 addresses or RDMA devices (comma-separated; default S3 driver, host networking; env: SPT_INTERFACES)")
	runCmd.Flags().StringArray(flagHostInterfaces, nil, "Replace --interfaces on one host: <host>=<value>, with <value> auto, a comma-separated list, or none to turn NICs off there; repeat for more hosts")
	runCmd.Flags().Int("rmi-port-start", 40000, rmiPortStartUsage)
	runCmd.Flags().Int("rmi-port-count", 10, rmiPortCountUsage)
	runCmd.Flags().Int(flagRMIRegistryPort, constants.DefaultRMIRegistryPort, rmiRegistryPortUsage)

	// RDMA Acceleration Options
	runCmd.Flags().String("s3-driver", "default",
		`S3 storage driver backend: "default" (Netty), "aws" (AWS SDK), "rdma" (RDMA-accelerated).
Shorthand: --use-rdma is equivalent to --s3-driver rdma. (env: SPT_S3_DRIVER)`)
	runCmd.Flags().Bool("use-rdma", false, "Use S3-RDMA; DELETE requests use HTTP, but driver startup still requires RDMA or --rdma-fallback")
	runCmd.Flags().String("rdma-local-ip", "", "Local RDMA interface IP address (env: RDMA_LOCAL_IP)")
	runCmd.Flags().String("rdma-threshold", "1MB", "Minimum object size for RDMA transfer, e.g. 0, 256KB, 1MB (env: RDMA_THRESHOLD_BYTES)")
	runCmd.Flags().Bool("rdma-fallback", false, "Fall back to HTTP if RDMA initialization fails (env: RDMA_FALLBACK_ENABLED)")
	runCmd.Flags().String("rdma-device", "auto", "RDMA device name or 'auto' for auto-detection (env: RDMA_DEVICE)")
	runCmd.Flags().String("rdma-log-level", "WARN", "RDMA native library log level (env: RDMA_LOG_LEVEL)")
	runCmd.Flags().Int64("rdma-timeout-ms", 30000, "RDMA operation timeout in milliseconds (env: RDMA_TIMEOUT_MS)")
	runCmd.Flags().Bool("rdma-allow-missing-bytes-header", false,
		"Legacy servers: accept RDMA GET successes without x-amz-rdma-bytes-transferred and count the requested size (env: RDMA_ALLOW_MISSING_BYTES_HEADER)")
	runCmd.Flags().Bool("rdma-buffer-pool", true,
		"Reuse registered RDMA buffers across operations; false registers a buffer per operation (env: RDMA_BUFFER_POOL)")
	runCmd.Flags().Int("rdma-copy-threads", 1,
		"Threads copying one RDMA PUT payload into its buffer, per NIC with --interfaces; 1 copies on the dispatcher thread alone (env: RDMA_COPY_THREADS)")
	runCmd.Flags().String(flagRdmaPoolShortfall, poolsizing.ShortfallFail,
		"With --interfaces, what a short RDMA pool does: fail stops the run, warn runs on with per-operation buffers (env: RDMA_POOL_SHORTFALL)")

	// Checksum Options
	runCmd.Flags().String("checksum", "",
		`Enable checksum validation with the specified algorithm: crc32, crc32c, sha1, sha256, crc64-nvme.
Omit to disable checksums. (env: SPT_CHECKSUM)`)

	// S3 Tables Options
	runCmd.Flags().String("test-vector", "tps", "Tables test vector: tps | compaction | catalog")
	runCmd.Flags().String("table-bucket", "spt-tables", "S3 Table bucket name")
	runCmd.Flags().String("namespace", "default", "Namespace within the table bucket")
	runCmd.Flags().String("table-name", "spt-bench", "Table name (auto-suffixed with timestamp if default)")
	runCmd.Flags().Int("concurrent-writers", 10, "Concurrent Iceberg commit threads")
	runCmd.Flags().Int("commit-freq-ms", 500, "Target ms between commits per writer")
	runCmd.Flags().String("target-file-size", "64MB", "Target Parquet file size (e.g. 64MB)")
	runCmd.Flags().String("ingest-file-size", "100KB", "Small Parquet file size for compaction seed")
	runCmd.Flags().String("total-ingest", "1GB", "Total data volume to ingest for compaction seed")
	runCmd.Flags().Int("namespace-count", 100, "Namespaces to create for catalog test")
	runCmd.Flags().Int("tables-per-ns", 100, "Tables per namespace for catalog test")
	runCmd.Flags().Int("read-concurrency", 10, "Concurrent catalog readers for catalog test")
	runCmd.Flags().String("compaction-timeout", "4h", "Max wait for compaction to complete")
	runCmd.Flags().Bool("no-provision", false, "Skip table bucket/namespace/table creation (reuse existing)")

	// Headless Mode Options
	// TUI Layout Options
	runCmd.Flags().Bool("minimal", false, "Start TUI with only the live stats panel visible (graphs and messages collapsed)")

	// Headless Mode Options
	runCmd.Flags().Bool("headless", false, "Force headless (non-interactive) mode")
	runCmd.Flags().String("trace-file", "", "Save all output to specified trace file")
	runCmd.Flags().Bool("trace-append", false, "Append to existing trace file (default: overwrite)")
	runCmd.Flags().Bool("verbose", false, "Show detailed Docker API calls, debug information, and textual live metrics")
}

// buildScenarioParams builds scenario parameters from command flags
func buildScenarioParams(workloadType string, cmd *cobra.Command) (scenario.Params, error) {
	params := scenario.Params{
		WorkloadType:        workloadType,
		ObjectDataDedupable: true,
	}
	targetBuckets, err := resolveBucketSet(cmd)
	if err != nil {
		return scenario.Params{}, err
	}

	rawLabel, _ := cmd.Flags().GetString("label")
	params.Label = sanitizeLabel(rawLabel)

	// Get connection parameters (not required for mock)
	if workloadType != WorkloadTypeMock {
		endpoint, _ := cmd.Flags().GetString("endpoint")
		// Multi-endpoint support
		var endpoints []string
		if f := cmd.Flags().Lookup("endpoints"); f != nil {
			endpoints, _ = cmd.Flags().GetStringSlice("endpoints")
		}
		if f := cmd.Flags().Lookup("slice-endpoints"); f != nil {
			se, _ := cmd.Flags().GetBool("slice-endpoints")
			params.SliceEndpoints = se
		}

		combined := make([]string, 0, len(endpoints)+1)
		seen := make(map[string]struct{}, len(endpoints)+1)
		appendEndpoint := func(val string) {
			trimmed := strings.TrimSpace(val)
			if trimmed == "" {
				return
			}
			if _, ok := seen[trimmed]; ok {
				return
			}
			seen[trimmed] = struct{}{}
			combined = append(combined, trimmed)
		}

		appendEndpoint(endpoint)
		for _, ep := range endpoints {
			appendEndpoint(ep)
		}

		if len(combined) > 0 {
			params.Endpoints = combined
			if len(combined) == 1 {
				params.Endpoint = combined[0]
			}
		} else {
			params.Endpoint = strings.TrimSpace(endpoint)
		}

		accessKey, _ := cmd.Flags().GetString("access-key")
		params.AccessKey = accessKey
		params.Region, _ = cmd.Flags().GetString("region")
		if cmd.Flags().Lookup(flagProvisionTargetBucket) != nil {
			provision, _ := cmd.Flags().GetBool(flagProvisionTargetBucket)
			params.TargetBucketProvisionDisabled = !provision
		}
		if cmd.Flags().Lookup(flagBucketMetrics) != nil {
			bucketMetrics, _ := cmd.Flags().GetBool(flagBucketMetrics)
			params.BucketMetricsDisabled = !bucketMetrics
		}
		selection, err := endpointSelectionFromFlags(cmd)
		if err != nil {
			return params, err
		}
		params.EndpointSelection = selection

		secretKey, _ := cmd.Flags().GetString("secret-key")
		params.SecretKey = secretKey

		params.Bucket = targetBuckets.Bucket

		prefixFlag := cmd.Flags().Lookup("prefix")
		if prefixFlag != nil {
			prefix, _ := cmd.Flags().GetString("prefix")
			params.Prefix = prefix
		}

		authVersionFlag := cmd.Flags().Lookup("auth-version")
		if authVersionFlag != nil {
			authVersion, _ := cmd.Flags().GetInt("auth-version")
			params.AuthVersion = authVersion
		}
	}

	// Get workload parameters
	threads, _ := cmd.Flags().GetInt("threads")
	params.Threads = threads

	objectSize, _ := cmd.Flags().GetString("object-size")
	params.ObjectSize = objectSize

	partSize, _ := cmd.Flags().GetString("part-size")
	params.PartSize = partSize

	mpuObjects, _ := cmd.Flags().GetInt("mpu-concurrent-objects")
	params.MpuObjects = mpuObjects

	mpuParts, _ := cmd.Flags().GetInt("mpu-concurrent-parts")
	params.MpuParts = mpuParts

	objectCount, _ := cmd.Flags().GetInt("object-count")
	params.ObjectCount = objectCount
	params.DeleteBatchSize, _ = cmd.Flags().GetInt(flagDeleteBatchSize)

	duration, _ := cmd.Flags().GetString("duration")
	params.Duration = duration

	// Get behavior flags
	cleanup, _ := cmd.Flags().GetBool("cleanup")
	params.Cleanup = cleanup
	params.Versions, _ = cmd.Flags().GetString(flagVersions)
	params.DeferVerification, _ = cmd.Flags().GetBool(flagDeferVerification)

	seedObjects, _ := cmd.Flags().GetInt("seed-objects")
	params.SeedCount = seedObjects

	keepScenario, _ := cmd.Flags().GetBool("keep-scenario")
	params.KeepScenario = keepScenario

	saveItems, _ := cmd.Flags().GetBool("save-items")
	params.SaveItems = saveItems

	itemsFile, _ := cmd.Flags().GetString("items-file")
	params.ItemsFile = itemsFile
	params.DeleteExisting, _ = cmd.Flags().GetBool(flagDeleteExisting)
	params.AllowEmptyPrefix, _ = cmd.Flags().GetBool(flagAllowEmptyPrefix)
	if workloadType == WorkloadTypeDelete {
		params.FailureBudgetMode = scenario.FailureBudgetModeFixed
		params.MaxFailedObjects = scenario.DefaultMaxFailedObjects
		params.FailureBudgetGrace = scenario.DefaultFailureBudgetGrace
		if cmd.Flags().Lookup(flagMaxFailedObjects) != nil {
			params.MaxFailedObjects, _ = cmd.Flags().GetInt64(flagMaxFailedObjects)
		}
		if flag := cmd.Flags().Lookup(flagMaxFailurePercent); flag != nil {
			params.MaxFailurePercent, _ = cmd.Flags().GetFloat64(flagMaxFailurePercent)
			if flag.Changed {
				params.FailureBudgetMode = scenario.FailureBudgetModePercentage
			}
		}
		if cmd.Flags().Lookup(flagFailureBudgetGrace) != nil {
			params.FailureBudgetGrace, _ = cmd.Flags().GetDuration(flagFailureBudgetGrace)
		}
		if flag := cmd.Flags().Lookup(flagValidateInventory); flag != nil {
			params.ValidateDeleteInventory, _ = cmd.Flags().GetBool(flagValidateInventory)
		}
		if flag := cmd.Flags().Lookup(flagVerifyDelete); flag != nil {
			params.VerifyDelete, _ = cmd.Flags().GetBool(flagVerifyDelete)
			params.VerifyDeleteExplicit = flag.Changed
		}
		if params.ValidateDeleteInventory && !params.VerifyDeleteExplicit {
			params.VerifyDelete = true
		}
		params.VerificationTimeout = scenario.DefaultDeleteVerificationTimeout
		if cmd.Flags().Lookup(flagVerificationTimeout) != nil {
			params.VerificationTimeout, _ = cmd.Flags().GetDuration(flagVerificationTimeout)
		}
	}
	params.AllowEmptySelection, _ = cmd.Flags().GetBool("allow-empty-selection")
	params.IntegrityMaxConsoleFailures, _ = cmd.Flags().GetInt("integrity-max-console-failures")

	readShuffle, _ := cmd.Flags().GetBool(flagReadShuffle)
	params.ReadShuffle = readShuffle

	readShuffleBatchSize, _ := cmd.Flags().GetInt(flagReadShuffleBatchSize)
	params.ReadShuffleBatchSize = readShuffleBatchSize

	params.ReadRandomObjects, _ = cmd.Flags().GetBool(flagRandomObjects)

	readPhasePauseSeconds, _ := cmd.Flags().GetInt(flagReadPhasePauseSeconds)
	params.ReadPhasePauseSeconds = readPhasePauseSeconds

	serviceThreads, _ := cmd.Flags().GetInt("service-threads")
	params.ServiceThreads = serviceThreads

	tablesTestVector, _ := cmd.Flags().GetString("test-vector")
	if err := validateEngineFormatFlags(params, tablesTestVector); err != nil {
		return scenario.Params{}, err
	}
	if registryPort, err := cmd.Flags().GetInt(flagRMIRegistryPort); err == nil {
		if err := validatePortFlag(flagRMIRegistryPort, registryPort); err != nil {
			return scenario.Params{}, err
		}
		apiPort, err := normalizeAPIPortFlag(cmd)
		if err != nil {
			return scenario.Params{}, err
		}
		if err := validateDistinctEnginePorts(apiPort, registryPort); err != nil {
			return scenario.Params{}, err
		}
		// The default leaves the engine command line unchanged.
		if registryPort != constants.DefaultRMIRegistryPort {
			params.RMIRegistryPort = registryPort
		}
	}

	engineOverrides, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	if len(engineOverrides) > 0 {
		params.EngineOverrides = engineOverrides
	}
	for _, override := range params.EngineOverrides {
		if err := scenario.RejectInterfacesOverride(override); err != nil {
			return scenario.Params{}, err
		}
	}
	prefixShards, err := resolvePrefixShardCount(cmd, params)
	if err != nil {
		return scenario.Params{}, err
	}
	if err := applyPrefixShards(&params, prefixShards); err != nil {
		return scenario.Params{}, err
	}
	if err := applyBucketCount(cmd, &params); err != nil {
		return scenario.Params{}, err
	}
	params.BucketMetricsDisabled = scenario.BucketMetricsDisabledAfterOverrides(params)
	if err := applyBucketList(cmd, &params, targetBuckets); err != nil {
		return scenario.Params{}, err
	}

	// S3 Tables parameters
	if workloadType == WorkloadTypeTables {
		testVector, _ := cmd.Flags().GetString("test-vector")
		tableBucket, _ := cmd.Flags().GetString("table-bucket")
		ns, _ := cmd.Flags().GetString("namespace")
		tableName, _ := cmd.Flags().GetString("table-name")
		concurrentWriters, _ := cmd.Flags().GetInt("concurrent-writers")
		commitFreqMs, _ := cmd.Flags().GetInt("commit-freq-ms")
		namespaceCount, _ := cmd.Flags().GetInt("namespace-count")
		tablesPerNs, _ := cmd.Flags().GetInt("tables-per-ns")
		readConcurrency, _ := cmd.Flags().GetInt("read-concurrency")
		noProvision, _ := cmd.Flags().GetBool("no-provision")

		targetFileSizeStr, _ := cmd.Flags().GetString("target-file-size")
		targetFileSizeBytes, err := sizeparse.Parse(targetFileSizeStr)
		if err != nil {
			return params, fmt.Errorf("invalid --target-file-size %q: %w", targetFileSizeStr, err)
		}

		ingestFileSizeStr, _ := cmd.Flags().GetString("ingest-file-size")
		ingestFileSizeBytes, err := sizeparse.Parse(ingestFileSizeStr)
		if err != nil {
			return params, fmt.Errorf("invalid --ingest-file-size %q: %w", ingestFileSizeStr, err)
		}

		totalIngestStr, _ := cmd.Flags().GetString("total-ingest")
		totalIngestBytes, err := sizeparse.Parse(totalIngestStr)
		if err != nil {
			return params, fmt.Errorf("invalid --total-ingest %q: %w", totalIngestStr, err)
		}

		compactionTimeoutStr, _ := cmd.Flags().GetString("compaction-timeout")
		compactionTimeoutMs, err := parseTablesTimeoutMs(compactionTimeoutStr)
		if err != nil {
			return params, fmt.Errorf("invalid --compaction-timeout %q: %w", compactionTimeoutStr, err)
		}

		params.Tables = scenario.TablesParams{
			TestVector:          testVector,
			TableBucket:         tableBucket,
			Namespace:           ns,
			TableName:           tableName,
			ConcurrentWriters:   concurrentWriters,
			CommitFreqMs:        commitFreqMs,
			TargetFileSizeBytes: targetFileSizeBytes,
			IngestFileSizeBytes: ingestFileSizeBytes,
			TotalIngestBytes:    totalIngestBytes,
			NamespaceCount:      namespaceCount,
			TablesPerNs:         tablesPerNs,
			ReadConcurrency:     readConcurrency,
			CompactionTimeoutMs: compactionTimeoutMs,
			NoProvision:         noProvision,
		}
	}

	// S3 driver selection: --s3-driver takes precedence, --use-rdma is a synonym for --s3-driver rdma
	s3Driver, _ := cmd.Flags().GetString("s3-driver")
	useRdma, _ := cmd.Flags().GetBool("use-rdma")

	s3DriverExplicit := cmd.Flags().Changed("s3-driver")
	useRdmaExplicit := cmd.Flags().Changed("use-rdma")

	if s3DriverExplicit && useRdmaExplicit && useRdma && s3Driver != scenario.S3DriverRdma {
		return params, fmt.Errorf("conflicting flags: --s3-driver %q and --use-rdma cannot be used together", s3Driver)
	}

	if useRdma && !s3DriverExplicit {
		s3Driver = scenario.S3DriverRdma
	}

	// Validate the driver value
	switch s3Driver {
	case scenario.S3DriverDefault, scenario.S3DriverNetty, scenario.S3DriverAws, scenario.S3DriverRdma, "":
		// valid ("" treated as default)
	default:
		return params, fmt.Errorf("invalid --s3-driver value %q: must be one of: default, netty, aws, rdma", s3Driver)
	}

	params.S3Driver = s3Driver
	if s3Driver == scenario.S3DriverRdma {
		params.RdmaLocalIP, _ = cmd.Flags().GetString("rdma-local-ip")
		thresholdStr, _ := cmd.Flags().GetString("rdma-threshold")
		thresholdBytes, err := sizeparse.Parse(thresholdStr)
		if err != nil {
			return params, fmt.Errorf("invalid --rdma-threshold value %q: %w", thresholdStr, err)
		}
		params.RdmaThresholdBytes = thresholdBytes
		params.RdmaFallback, _ = cmd.Flags().GetBool("rdma-fallback")
		params.RdmaDevice, _ = cmd.Flags().GetString("rdma-device")
		params.RdmaLogLevel, _ = cmd.Flags().GetString("rdma-log-level")
		params.RdmaTimeoutMs, _ = cmd.Flags().GetInt64("rdma-timeout-ms")
		params.RdmaAllowMissingBytesHeader, _ = cmd.Flags().GetBool("rdma-allow-missing-bytes-header")
		bufferPool, _ := cmd.Flags().GetBool("rdma-buffer-pool")
		params.RdmaDisableBufferPool = !bufferPool
		copyThreads, _ := cmd.Flags().GetInt("rdma-copy-threads")
		if copyThreads < 1 {
			return params, fmt.Errorf("invalid --rdma-copy-threads value %d: must be at least 1", copyThreads)
		}
		params.RdmaCopyThreads = copyThreads
	}

	// Checksum validation
	checksumAlgo, _ := cmd.Flags().GetString("checksum")
	if checksumAlgo != "" {
		checksumAlgo = strings.ToLower(strings.TrimSpace(checksumAlgo))
		switch checksumAlgo {
		case scenario.ChecksumCRC32, scenario.ChecksumCRC32C,
			scenario.ChecksumSHA1, scenario.ChecksumSHA256, scenario.ChecksumCRC64NVME:
			// valid
		default:
			return params, fmt.Errorf("invalid --checksum value %q: must be one of: crc32, crc32c, sha1, sha256, crc64-nvme", checksumAlgo)
		}
		params.Checksum = checksumAlgo
	}

	objectDataCompressibility, _ := cmd.Flags().GetFloat64("object-data-compressibility")
	if objectDataCompressibility < 0.0 || objectDataCompressibility > 100.0 {
		return params, fmt.Errorf("invalid --object-data-compressibility value %v: must be in range [0, 100]", objectDataCompressibility)
	}
	params.ObjectDataCompressibility = objectDataCompressibility
	if err := resolveRunDedupe(cmd, &params); err != nil {
		return params, err
	}

	// TUI layout
	minimalTUI, _ := cmd.Flags().GetBool("minimal")
	params.MinimalTUI = minimalTUI

	// Resolve source-specific defaults only after both selection and duration flags are known.
	deleteWorkload := params.WorkloadType == WorkloadTypeDelete
	if deleteWorkload {
		params.SelectionOrder = scenario.SelectionOrderCanonical
	}
	seededDelete := isSeededDelete(params)
	if seededDelete {
		if params.ObjectSize == "" {
			params.ObjectSize = scenario.DefaultDeleteObjectSize
		}
		if params.ObjectCount == 0 && strings.TrimSpace(params.Duration) == "" {
			params.ObjectCount = constants.DefaultSeedObjectCount
		}
	} else if params.ObjectSize == "" && params.WorkloadType != WorkloadTypeDelete &&
		params.WorkloadType != WorkloadTypeList && params.WorkloadType != WorkloadTypeReadVerify &&
		params.WorkloadType != WorkloadTypeTables && !readsFromItemsFile(params) {
		params.ObjectSize = scenario.DefaultObjectSize
	}

	// Mixed workload distribution and seed file parameters
	if workloadType == WorkloadTypeMixed {
		params.GetDistrib, _ = cmd.Flags().GetInt("get-distrib")
		params.PutDistrib, _ = cmd.Flags().GetInt("put-distrib")
		params.DeleteDistrib, _ = cmd.Flags().GetInt("delete-distrib")
		params.StatDistrib, _ = cmd.Flags().GetInt("stat-distrib")
		params.ReadItemsFile, _ = cmd.Flags().GetString("read-items-file")
		params.DeleteItemsFile, _ = cmd.Flags().GetString("delete-items-file")
	}

	for _, flag := range []string{"range-size", "range-offset", "range-align"} {
		if cmd.Flags().Changed(flag) {
			value, _ := cmd.Flags().GetString(flag)
			if strings.TrimSpace(value) == "" {
				return params, fmt.Errorf("--%s must not be empty", flag)
			}
		}
	}
	params.RangeSize, _ = cmd.Flags().GetString("range-size")
	params.RangeOffset, _ = cmd.Flags().GetString("range-offset")
	params.RangeAlign, _ = cmd.Flags().GetString("range-align")
	// An ignored SPT_PART_SIZE does not conflict with --range-size; a typed --part-size still does.
	partSizeSource := ignoredPartSizeSource(cmd, workloadType)
	if partSizeSource == constants.EnvPartSize {
		params.PartSize = ""
	}
	if _, err := scenario.ParseRangePolicy(params); err != nil {
		return params, err
	}
	dropIgnoredRunFlags(&params, partSizeSource)
	if err := scenario.ValidateEndpointSelection(params.EndpointSelection, scenario.EndpointSelectionTarget{
		RawEndpoints:   rawEndpointFlags(cmd),
		S3Driver:       params.S3Driver,
		SliceEndpoints: params.SliceEndpoints,
		WorkloadType:   workloadType,
	}); err != nil {
		return params, err
	}
	interfaces, source, err := readInterfaces(cmd)
	if err != nil {
		return params, err
	}
	if err := scenario.ValidateInterfaces(interfaces, scenario.InterfacesTarget{
		Source:            source,
		S3Driver:          params.S3Driver,
		WorkloadType:      workloadType,
		EndpointSelection: params.EndpointSelection,
	}); err != nil {
		return params, err
	}
	if len(interfaces) > 0 {
		if err := rejectSingleNicRdmaSettings(cmd, source); err != nil {
			return params, err
		}
	}
	params.Interfaces = interfaces
	overrides, overridesSource, err := readHostInterfaces(cmd)
	if err != nil {
		return params, err
	}
	if entries := nicplan.AnyNicSet(overrides); len(entries) > 0 {
		if err := scenario.ValidateInterfaces(entries, scenario.InterfacesTarget{
			Source:            overridesSource,
			S3Driver:          params.S3Driver,
			WorkloadType:      workloadType,
			EndpointSelection: params.EndpointSelection,
		}); err != nil {
			return params, err
		}
		if err := rejectSingleNicRdmaSettings(cmd, overridesSource); err != nil {
			return params, err
		}
	}
	params.HostInterfaces = overrides
	shortfall, err := readRdmaPoolShortfall(cmd)
	if err != nil {
		return params, err
	}
	params.RdmaPoolShortfall = shortfall
	return params, nil
}

// parseTablesTimeoutMs parses a Go duration string to milliseconds for the tables compaction timeout.
func parseTablesTimeoutMs(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, err
	}
	return d.Milliseconds(), nil
}

// ResultsOptions captures Phase 1 results-related CLI settings.
type ResultsOptions struct {
	AutoResults        bool
	ResultsDir         string
	Label              string // sanitized label used for output root and step ID prefix
	Debug              bool
	ShutdownOnComplete bool
	ShutdownLingerSec  int
}

// buildResultsOptions reads results-related flags and returns sanitized options.
// Phase 1: parsing/validation only; no retrieval wiring yet.
func buildResultsOptions(cmd *cobra.Command) ResultsOptions {
	auto, _ := cmd.Flags().GetBool("auto-results")
	dir, _ := cmd.Flags().GetString("results-dir")
	rawLabel, _ := cmd.Flags().GetString("label")
	dbg, _ := cmd.Flags().GetBool("auto-results-debug")
	shutOn, _ := cmd.Flags().GetBool("shutdown-on-complete")
	shutLinger, _ := cmd.Flags().GetInt("shutdown-linger")

	return ResultsOptions{
		AutoResults:        auto,
		ResultsDir:         dir,
		Label:              sanitizeLabel(rawLabel),
		Debug:              dbg,
		ShutdownOnComplete: shutOn,
		ShutdownLingerSec:  shutLinger,
	}
}

// sanitizeLabel shares the step-ID label rules with scenario generation.
func sanitizeLabel(s string) string {
	return scenario.SanitizeLabel(s)
}

func applyPrefixShards(params *scenario.Params, shardCount int) error {
	if shardCount < 0 {
		return fmt.Errorf("--%s must be non-negative", flagPrefixShards)
	}
	if shardCount == 0 {
		return nil
	}
	if params.WorkloadType != WorkloadTypeWrite && params.WorkloadType != WorkloadTypeWriteVerify &&
		params.WorkloadType != WorkloadTypeRead &&
		params.WorkloadType != WorkloadTypeMixed {
		return fmt.Errorf("--%s is not supported for %s workload", flagPrefixShards, params.WorkloadType)
	}
	if params.WorkloadType == WorkloadTypeRead && params.ItemsFile != "" {
		return fmt.Errorf("--%s cannot change object names supplied by --items-file", flagPrefixShards)
	}
	for _, override := range params.EngineOverrides {
		path, _, _ := strings.Cut(override, "=")
		path = strings.TrimSpace(path)
		if path == itemNamingShardsPath || path == strings.ReplaceAll(itemNamingShardsPath, ".", "-") {
			return fmt.Errorf(
				"--%s conflicts with engine override %q",
				flagPrefixShards, secretmask.EngineOverride(override))
		}
	}
	params.PrefixShards = shardCount
	params.EngineOverrides = append(
		params.EngineOverrides,
		fmt.Sprintf("%s=%d", itemNamingShardsPath, shardCount),
	)
	return nil
}

// applyBucketCount validates --bucket-count for the workload and records a bucket set of more
// than one bucket. The flag is the only CLI source of the count: an engine override of
// storage.targetBucket.count is rejected so validation, scenario policy and run metadata always
// see the count the engine uses.
func applyBucketCount(cmd *cobra.Command, params *scenario.Params) error {
	for _, override := range params.EngineOverrides {
		if scenario.EngineOverrideSets(override, strings.Split(targetBucketCountPath, ".")...) {
			return fmt.Errorf("engine override %q sets %s, which is not supported; use --%s",
				secretmask.EngineOverride(override), targetBucketCountPath, flagBucketCount)
		}
	}
	flag := cmd.Flags().Lookup(flagBucketCount)
	if flag == nil {
		return nil
	}
	count, err := cmd.Flags().GetInt(flagBucketCount)
	if err != nil {
		return err
	}
	if count < 1 || count > scenario.MaxBucketCount {
		return fmt.Errorf("--%s must be between 1 and %d, got %d", flagBucketCount, scenario.MaxBucketCount, count)
	}
	if count == 1 {
		return nil
	}
	if reason := bucketCountUnsupportedReason(*params); reason != "" {
		return fmt.Errorf("--%s %d is not supported for %s", flagBucketCount, count, reason)
	}
	if params.WorkloadType == WorkloadTypeDelete {
		// Seeded DELETE then deletes from a multi-bucket manifest, and standalone DELETE does not batch
		// across buckets, the same rule as a multi-bucket --items-file.
		if seededDeleteBatchSize(cmd) > scenario.MinDeleteBatchSize {
			return fmt.Errorf("--%s %d with seeded delete requires --%s=1: each DELETE request covers one bucket, "+
				"and batching across buckets is not supported", flagBucketCount, count, flagDeleteBatchSize)
		}
	}
	if _, err := scenario.TargetBucketMemberNames(params.Bucket, count); err != nil {
		return fmt.Errorf("--%s: %w", flagBucketCount, err)
	}
	params.BucketCount = count
	return nil
}

// bucketCountUnsupportedReason names why a workload cannot spread its new objects over a bucket
// set, or returns "" when it can.
func bucketCountUnsupportedReason(params scenario.Params) string {
	switch params.WorkloadType {
	case WorkloadTypeWrite, WorkloadTypeWriteVerify, WorkloadTypeMixed:
		return ""
	case WorkloadTypeRead:
		if strings.TrimSpace(params.ItemsFile) != "" {
			return "read --items-file: the items file records each object's bucket"
		}
		return ""
	case WorkloadTypeDelete:
		if strings.TrimSpace(params.ItemsFile) != "" {
			return "delete --items-file: the items file records each object's bucket"
		}
		if params.DeleteExisting {
			return "delete --delete-existing, which discovers objects in a single bucket"
		}
		return ""
	case WorkloadTypeReadVerify:
		return "read-verify, which lists a single bucket"
	case WorkloadTypeList:
		return "list, which lists a single bucket"
	default:
		return params.WorkloadType + " workload"
	}
}

func resolvePrefixShardCount(cmd *cobra.Command, params scenario.Params) (int, error) {
	flag := cmd.Flags().Lookup(flagPrefixShards)
	if flag == nil {
		return 0, nil
	}
	shardCount, err := cmd.Flags().GetInt(flagPrefixShards)
	if err != nil || shardCount != prefixShardsAuto {
		return shardCount, err
	}
	if params.WorkloadType != WorkloadTypeWrite && params.WorkloadType != WorkloadTypeWriteVerify &&
		params.WorkloadType != WorkloadTypeMixed &&
		(params.WorkloadType != WorkloadTypeRead || params.ItemsFile != "") {
		return 0, nil
	}
	if params.Threads <= 0 {
		return 0, nil
	}
	hostCount := 1
	if cmd.Flags().Lookup("test-hosts") != nil {
		testHosts, getErr := cmd.Flags().GetString("test-hosts")
		if getErr != nil {
			return 0, getErr
		}
		hosts, parseErr := hostparse.ParseTestHosts(testHosts)
		if parseErr != nil {
			return 0, fmt.Errorf("resolve automatic prefix shards: %w", parseErr)
		}
		if len(hosts) > 0 {
			hostCount = len(hosts)
		}
	}
	maxInt := int(^uint(0) >> 1)
	if params.Threads > maxInt/hostCount {
		return 0, fmt.Errorf("automatic prefix shard count exceeds integer range")
	}
	return params.Threads * hostCount, nil
}

// readsFromItemsFile reports whether params select a read of the objects an items file lists. The
// engine takes each object's size from the file, so such a run has no object size of its own
// unless --object-size gives one.
func readsFromItemsFile(params scenario.Params) bool {
	return params.WorkloadType == WorkloadTypeRead && params.ItemsFile != ""
}

// formatScenarioParams formats scenario parameters for display
func formatScenarioParams(params scenario.Params) string {
	var lines []string
	lines = append(lines, fmt.Sprintf("Workload Type: %s", params.WorkloadType))

	// Always show endpoint info, even if empty (except for mock)
	if params.WorkloadType != WorkloadTypeMock {
		lines = appendS3DisplayLines(lines, params)
	}

	// Always show all workload parameters
	lines = append(lines, fmt.Sprintf("Threads: %d", params.Threads))
	if params.PrefixShards > 0 {
		lines = append(lines, fmt.Sprintf("Prefix Shards: %d", params.PrefixShards))
	}
	if params.BucketCount > 1 {
		if names, err := scenario.TargetBucketMemberNames(params.Bucket, params.BucketCount); err == nil {
			lines = append(lines, fmt.Sprintf("Bucket Count: %d (%s ... %s)", params.BucketCount, names[0], names[len(names)-1]))
		}
	}
	if (params.WorkloadType == WorkloadTypeDelete &&
		(strings.TrimSpace(params.ItemsFile) != "" || params.DeleteExisting)) ||
		params.WorkloadType == WorkloadTypeList || params.WorkloadType == WorkloadTypeReadVerify {
		lines = append(lines, "Object Size: (not applicable)")
	} else if params.ObjectSize == "" && readsFromItemsFile(params) {
		lines = append(lines, "Object Size: (from items file)")
	} else {
		lines = append(lines, fmt.Sprintf("Object Size: %s", params.ObjectSize))
	}

	// Show part size if multipart upload is enabled
	if params.PartSize != "" {
		lines = append(lines, fmt.Sprintf("Part Size: %s (multipart upload)", params.PartSize))
	}

	if params.ObjectDataDedupeRatio > 0 {
		lines = append(lines, fmt.Sprintf("Dedupe Ratio: %g (unit %s, salt %s)",
			params.ObjectDataDedupeRatio, params.ObjectDataDedupeUnit, params.ObjectDataDedupeSalt))
	}
	if params.ObjectDataDedupeEffective != nil {
		lines = append(lines, "Dedupe after --engine-override: "+describeDedupe(*params.ObjectDataDedupeEffective))
	}

	// Existing-prefix DELETE interprets an omitted cap as the full discovered selection.
	if params.WorkloadType == WorkloadTypeDelete && params.DeleteExisting && params.ObjectCount <= 0 {
		lines = append(lines, "Object Count: "+deleteAllDiscoveredLabel)
	} else if params.ObjectCount > 0 {
		lines = append(lines, fmt.Sprintf("Object Count: %d", params.ObjectCount))
	} else {
		lines = append(lines, "Object Count: (not set)")
	}

	// Always show duration
	if params.Duration != "" {
		lines = append(lines, fmt.Sprintf("Duration: %s", params.Duration))
	} else {
		lines = append(lines, "Duration: (not set)")
	}

	// Show seed count for read workloads
	if params.WorkloadType == WorkloadTypeRead {
		seedCount := params.SeedCount
		if seedCount <= 0 {
			seedCount = constants.DefaultSeedObjectCount
		}
		lines = append(lines, fmt.Sprintf("Seed Objects: %d", seedCount))
	}
	if params.WorkloadType == WorkloadTypeDelete && params.Duration != "" &&
		!params.DeleteExisting && strings.TrimSpace(params.ItemsFile) == "" {
		seedCount := params.SeedCount
		if seedCount <= 0 {
			seedCount = constants.DefaultSeedObjectCount
		}
		lines = append(lines, fmt.Sprintf("Seed Objects: %d", seedCount))
	}

	// Always show cleanup status
	if params.Cleanup {
		if params.WorkloadType == WorkloadTypeDelete {
			lines = append(lines, "Cleanup: Yes (best-effort seeded residual after measurement)")
		} else {
			lines = append(lines, "Cleanup: Yes (delete objects after test)")
		}
	} else {
		lines = append(lines, "Cleanup: No")
	}
	if params.WorkloadType == WorkloadTypeWriteVerify {
		readback := "Immediate"
		if params.DeferVerification {
			readback = "Deferred"
		}
		lines = append(lines, "Verification Readback: "+readback)
	}
	if params.WorkloadType == WorkloadTypeDelete {
		lines = append(lines, fmt.Sprintf("DELETE Batch Size: %d", params.DeleteBatchSize))
		if params.DeleteExisting {
			prefix := params.Prefix
			if prefix == "" {
				prefix = "(empty; entire bucket)"
			}
			danger := "DANGER: deletes the frozen current-key selection from an existing namespace."
			if params.ObjectCount <= 0 {
				danger = "DANGER: deletes all discovered current-key identities from an existing namespace (unbounded)."
			}
			lines = append(lines,
				"DELETE Source: existing current-key prefix",
				fmt.Sprintf("DELETE Scope: bucket=%s prefix=%s", params.Bucket, prefix),
				danger,
				"Quiescence required: concurrent writers can replace a frozen identity before deletion.",
				"Discovery Phase: setup only; excluded from DELETE request timing.",
			)
		} else if strings.TrimSpace(params.ItemsFile) == "" {
			lines = append(lines, "DELETE Source: seeded owned inventory")
		} else if params.DeleteSavedItems != nil {
			lines = append(lines, savedItemsSourceLine(params.DeleteSavedItems))
		} else {
			lines = append(lines, "DELETE Source: explicit canonical manifest")
		}
		if params.SelectionOrder != "" {
			lines = append(lines, "Selection Order: "+params.SelectionOrder)
			if params.SelectionSHA256 != "" {
				lines = append(lines, fmt.Sprintf(
					"Selection Records: source=%d unique=%d selected=%d sha256=%s",
					params.SelectionSourceCount,
					params.SelectionUniqueCount,
					params.SelectionSelectedCount,
					params.SelectionSHA256,
				))
			}
			lines = append(lines, "Warning: canonical key order can affect cross-tool DELETE comparisons.")
		}
	}
	if params.KeepScenario {
		lines = append(lines, "Keep Scenario: Yes")
	} else {
		lines = append(lines, "Keep Scenario: No")
	}

	return strings.Join(lines, "\n")
}

// savedItemsSourceLine describes a DELETE --items-file read as a saved S3 items file: its format,
// the rows converted and its distinct buckets.
func savedItemsSourceLine(source *scenario.SavedItemsSource) string {
	names := make([]string, 0, len(source.Buckets))
	for _, bucket := range source.Buckets {
		names = append(names, consoleBucketName(bucket))
	}
	buckets := strings.Join(names, ", ")
	switch {
	case source.MoreBuckets:
		buckets += fmt.Sprintf(", ... (more than %d buckets)", source.BucketCount)
	case source.BucketCount > len(source.Buckets):
		buckets += fmt.Sprintf(", ... (%d buckets)", source.BucketCount)
	}
	rows := "rows"
	if source.Rows == 1 {
		rows = "row"
	}
	return fmt.Sprintf(
		"DELETE Source: saved S3 items file (write --save-items), %d %s converted to current-key deletes; buckets: %s",
		source.Rows, rows, buckets)
}

// maxConsoleBucketBytes bounds a bucket name from an items file on the console.
const maxConsoleBucketBytes = 64

// consoleBucketName quotes a bucket name read from a file, so control bytes cannot reach the
// terminal, and cuts a long one at a rune boundary to maxConsoleBucketBytes, marked with "…".
func consoleBucketName(bucket string) string {
	if len(bucket) <= maxConsoleBucketBytes {
		return fmt.Sprintf("%q", bucket)
	}
	cut := maxConsoleBucketBytes
	for cut > 0 && !utf8.RuneStart(bucket[cut]) {
		cut--
	}
	return fmt.Sprintf("%q…", bucket[:cut])
}

func writeDeleteSeedConcurrencyWarning(output io.Writer, params scenario.Params) {
	if output == nil || params.WorkloadType != WorkloadTypeDelete ||
		params.DeleteExisting || strings.TrimSpace(params.ItemsFile) != "" ||
		params.Threads <= 0 || params.DeleteBatchSize <= 0 {
		return
	}
	inventoryCount := params.ObjectCount
	if strings.TrimSpace(params.Duration) != "" {
		inventoryCount = params.SeedCount
	}
	if inventoryCount <= 0 {
		return
	}
	capacity := int64(params.Threads) * int64(params.DeleteBatchSize)
	if int64(inventoryCount) >= capacity {
		return
	}
	fullWaves := int64(inventoryCount) / capacity
	_, _ = fmt.Fprintf(
		output,
		"Warning: seeded DELETE inventory (%d objects) is smaller than --threads * --delete-batch-size (%d * %d = %d); maximum full request waves: %d. The run continues without automatic inventory calibration.\n",
		inventoryCount, params.Threads, params.DeleteBatchSize, capacity, fullWaves,
	)
}

func writeDeleteExistingSafetyWarning(output io.Writer, params scenario.Params) {
	if output == nil || params.WorkloadType != WorkloadTypeDelete || !params.DeleteExisting {
		return
	}
	prefix := params.Prefix
	if prefix == "" {
		prefix = "(empty; entire bucket)"
	}
	selection := "the frozen current-key selection"
	if params.ObjectCount <= 0 {
		selection = deleteAllDiscoveredLabel
	}
	_, _ = fmt.Fprintf(
		output,
		"DANGER: --delete-existing will delete %s under bucket %q prefix %q. Keep the namespace quiescent; concurrent writers can replace a frozen identity before deletion. Discovery is setup and is excluded from DELETE request timing.\n",
		selection,
		params.Bucket, prefix,
	)
}

// seedSizeWarnBytes is 50 GB — warn if the total seed footprint exceeds this.
const seedSizeWarnBytes = 50 * 1024 * 1024 * 1024

// warnSeedSize emits a warning if seed phase will write more than 50 GB.
func warnSeedSize(params scenario.Params) {
	if params.ObjectSize == "" {
		return
	}
	objBytes, err := sizeparse.Parse(params.ObjectSize)
	if err != nil || objBytes <= 0 {
		return // skip warning if we can't parse
	}
	seedCount := params.SeedCount
	if seedCount <= 0 {
		seedCount = constants.DefaultSeedObjectCount
	}
	totalBytes := objBytes * int64(seedCount)
	if totalBytes > seedSizeWarnBytes {
		totalGB := float64(totalBytes) / float64(1024*1024*1024)
		fmt.Printf("Warning: seed phase will write ~%.0fGB (%d x %s).\n", totalGB, seedCount, params.ObjectSize)
		fmt.Println("This may take significant time before the read benchmark begins.")
		fmt.Println("Consider reducing --seed-objects or --object-size for faster test startup.")
	}
}

// appendS3DisplayLines appends S3-related display lines for non-mock workloads.
func appendS3DisplayLines(lines []string, params scenario.Params) []string {
	// Prefer multi-endpoint summary when provided
	if len(params.Endpoints) > 0 && params.Endpoint == "" {
		shown := params.Endpoints
		if len(shown) > 3 {
			shown = shown[:3]
		}
		more := ""
		if len(params.Endpoints) > len(shown) {
			more = fmt.Sprintf(" (+%d more)", len(params.Endpoints)-len(shown))
		}
		lines = append(lines, fmt.Sprintf("Endpoints: %d total %s", len(params.Endpoints), more))
	} else {
		if params.Endpoint != "" {
			lines = append(lines, fmt.Sprintf("Endpoint: %s", params.Endpoint))
		} else {
			lines = append(lines, "Endpoint: (not set)")
		}
	}

	if len(params.BucketNames) > 1 {
		lines = append(lines, fmt.Sprintf("Buckets: %d (%s ... %s)",
			len(params.BucketNames), params.BucketNames[0], params.BucketNames[len(params.BucketNames)-1]))
	} else if params.Bucket != "" {
		lines = append(lines, fmt.Sprintf("Bucket: %s", params.Bucket))
	} else {
		lines = append(lines, "Bucket: (not set)")
	}

	if params.WorkloadType == WorkloadTypeList ||
		params.WorkloadType == WorkloadTypeReadVerify ||
		params.WorkloadType == WorkloadTypeWriteVerify {
		if params.Prefix != "" {
			lines = append(lines, fmt.Sprintf("Prefix: %s", params.Prefix))
		} else {
			lines = append(lines, "Prefix: (not set)")
		}
	}

	authVersion := params.AuthVersion
	if authVersion == 0 {
		authVersion = 4
	}
	lines = append(lines, fmt.Sprintf("Auth Version: %d", authVersion))

	// Always show access key status
	if params.AccessKey != "" {
		masked := maskedPlaceholder
		if len(params.AccessKey) > 3 {
			masked = params.AccessKey[:3] + maskedPlaceholder
		}
		lines = append(lines, fmt.Sprintf("Access Key: %s", masked))
	} else {
		lines = append(lines, "Access Key: (not set)")
	}

	// Always show secret key status
	if params.SecretKey != "" {
		masked := maskedPlaceholder
		if len(params.SecretKey) > 3 {
			masked = params.SecretKey[:3] + maskedPlaceholder
		}
		lines = append(lines, fmt.Sprintf("Secret Key: %s", masked))
	} else {
		lines = append(lines, "Secret Key: (not set)")
	}

	return lines
}

func integrityCostNotices(params scenario.Params) []string {
	if params.WorkloadType != WorkloadTypeWriteVerify {
		return nil
	}
	var notices []string
	if params.DeferVerification {
		notices = append(notices,
			"Integrity notice: verification readback is deferred; preserve written.csv for later read-verify campaigns.")
	}
	if params.PartSize != "" {
		notices = append(notices,
			"Integrity notice: each multipart object is fully pre-hashed before multipart initiation.")
	}
	if params.Checksum != "" &&
		(params.PartSize != "" || !strings.EqualFold(params.Checksum, scenario.ChecksumSHA256)) {
		notices = append(notices,
			"Integrity notice: the selected transport checksum requires an additional payload digest pass; see integrity.performance.csv.")
	}
	return notices
}

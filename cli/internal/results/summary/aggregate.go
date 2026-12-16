package summary

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/deletemetrics"
	"github.com/dell/storage-performance-tool/cli/internal/driverstats"
	"github.com/dell/storage-performance-tool/cli/internal/engineinfo"
	"github.com/dell/storage-performance-tool/cli/internal/results"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	workloadreg "github.com/dell/storage-performance-tool/cli/internal/workload"
)

// RunSummary represents the aggregated data set used when rendering result summaries.
type RunSummary struct {
	RunID             string
	GeneratedAt       time.Time
	ManifestPath      string
	MetadataPath      string
	Environment       EnvironmentSummary
	Workload          WorkloadSummary
	Integrity         *results.IntegritySummary
	Steps             []StepSummary
	Totals            RunTotals
	MissingExpected   []string
	ActualStepIDs     []string
	DiscoveredStepIDs []string
	Warnings          []string
	Rejected          bool
	RejectionReason   string
}

// EnvironmentSummary captures host, image, and runtime metadata for the run.
type EnvironmentSummary struct {
	BaseURL            string
	APIPort            string
	SptImage           string
	Label              string
	ResultsDir         string
	ResultsRoot        string
	ScenarioFile       string
	ScenarioStoredPath string
	Hosts              []HostSummary
	AutoResults        bool
	ShutdownOnComplete bool
	ShutdownLingerSec  int
	DebugEnabled       bool
	CLIIdentity        CLIIdentitySummary
	EngineIdentity     EngineIdentitySummary
}

// CLIIdentitySummary is the CLI build identity stored separately from engine identity.
type CLIIdentitySummary struct {
	Available bool
	Version   string
	Revision  string
}

// EngineIdentitySummary is the compact human projection of engine.info.json.
type EngineIdentitySummary struct {
	Available         bool
	UnavailableReason string
	Status            engineinfo.ConsistencyStatus
	Forced            bool
	ParticipantCount  int
	Builds            []EngineBuildGroupSummary
	Affected          []EngineParticipantIssue
}

// EngineBuildGroupSummary reports one version/revision and its participant count.
type EngineBuildGroupSummary struct {
	Version   string
	Revision  string
	NodeCount int
}

// EngineParticipantIssue is concise compatibility or collection evidence.
type EngineParticipantIssue struct {
	NodeID string
	Status engineinfo.CollectionStatus
	Reason string
}

// HostSummary describes a single orchestrated host.
type HostSummary struct {
	Host       string
	User       string
	IsLocal    bool
	Original   string
	DockerHost string
}

// WorkloadSummary records key scenario parameters.
type WorkloadSummary struct {
	Type            string
	ObjectSizeBytes int64
	ObjectSizeMiB   float64
	ObjectSizeGiB   float64
	ObjectSizeHuman string
	ObjectCount     int64
	Threads         int
	Endpoints       []string
	Bucket          string
	// BucketSet lists the members of a target bucket set of more than one bucket, in order; nil
	// for a single bucket. Bucket is then the set's base or the list's placeholder.
	BucketSet       []string
	Prefix          string
	DurationRequest string
	CleanupEnabled  bool
	KeepScenario    bool
	SliceEndpoints  bool
	// Interfaces is the run's --interfaces value; HostInterfaces its --host-interfaces values;
	// EventLoops describes its NIC-set reports, or else its event-loop reports.
	Interfaces        []string
	HostInterfaces    string
	EventLoops        string
	MixedDistribution MixedDistribution
	// S3Driver is the stored S3 driver selection; empty for a custom scenario and for results
	// stored before the selection was kept.
	S3Driver string
}

// StepSummary aggregates per-step metrics and artifact health.
type StepSummary struct {
	RangeRead          *RangeReadEvidence
	Ordinal            int
	StepID             string
	PhaseLabel         string
	Operation          string
	SuccessUnit        string
	Status             StepStatus
	Metrics            *PhaseMetrics
	IsMixed            bool
	OperationBreakdown []OperationBreakdown
	MixedLatencyNote   string
	MissingRequired    []string
	MissingOptional    []string
	Notes              []string
	Delete             *deletemetrics.Metrics
	DeleteEvidence     *DeleteArtifactEvidence
	DriverStats        *driverstats.Stats
	NicPaths           *NicPathsEvidence
	NicSetMissing      []results.NicNodeFile
	EventLoopsMissing  []results.NicNodeFile
	// MetricsMissing marks a step that is in the results index but has no totals: its
	// metrics.total.csv was not fetched, or holds no rows. A MetricsSuppressed step is never
	// missing.
	MetricsMissing bool
}

// MixedDistribution stores the configured mixed-workload share for each known operation.
type MixedDistribution struct {
	Available     bool
	ReadPercent   int
	StatPercent   int
	CreatePercent int
	DeletePercent int
}

// OperationBreakdown holds one operation-specific row within a mixed step summary.
type OperationBreakdown struct {
	Operation       string
	ConfiguredShare *float64
	ActualShare     *float64
	ActualOps       int64
	Metrics         PhaseMetrics
}

// PhaseMetrics holds derived statistics for a single run phase.
type PhaseMetrics struct {
	SuccessCount       int64
	FailureCount       int64
	CorruptCount       int64
	HasCorruptCount    bool
	DataBytes          int64
	DataMiB            float64
	DataGiB            float64
	HasDataTransfer    bool
	DurationSeconds    float64
	DurationHuman      string
	ThroughputAvgOps   float64
	ThroughputLastOps  float64
	BandwidthAvgMiBps  float64
	BandwidthLastMiBps float64
	LatencyHeadlineMs  float64
	LatencyMedianMs    float64
	LatencyP90Ms       float64
	LatencyP99Ms       float64
	LatencyP999Ms      float64
	TTFBMedianMs       float64
	TTFBP90Ms          float64
	TTFBP99Ms          float64
	TTFBP999Ms         float64
	ObjectSizeBytes    int64
	ObjectSizeMiB      float64
	ObjectSizeGiB      float64
	ObjectSizeHuman    string
	Concurrency        float64
	ConcurrencyMean    float64
	NodeCount          int64
	SampleTimestamp    string
	Steady             SteadyRates
}

// RunTotals aggregates run-wide duration and data transfer metrics.
type RunTotals struct {
	DurationSeconds float64
	DurationHuman   string
	DataBytes       int64
	DataMiB         float64
	DataGiB         float64
	FailureCount    int64
	// StepsCounted is the number of steps whose metrics are in the sums above.
	StepsCounted int
	// MissingPhases names, in step order, the indexed steps that should have counted but have
	// no metrics. A MetricsSuppressed step is never listed.
	MissingPhases []string
	// AbsentPhases names the expected steps that are not in the results index at all, in
	// step ID order. An absent step does not always mean a missing phase (a mock pipeline
	// runs its planned steps as one, runtime step IDs can differ from the planned ones, and a
	// no-work cleanup can end unseen), so it decides only the case where nothing is counted.
	AbsentPhases []string
}

// Unavailable reports that no step was counted while some expected step is missing or
// absent, so the sums are not measurements.
func (t RunTotals) Unavailable() bool {
	return t.StepsCounted == 0 && len(t.MissingPhases)+len(t.AbsentPhases) > 0
}

// Partial reports that some steps were counted and some indexed steps have no metrics, so
// the sums cover only part of the run. Absent steps never make the totals partial.
func (t RunTotals) Partial() bool {
	return t.StepsCounted > 0 && len(t.MissingPhases) > 0
}

const (
	bytesInKiB            = constants.BytesPerKiB
	bytesInMiB            = constants.BytesPerMiB
	bytesInGiB            = constants.BytesPerGiB
	reportOperationRead   = "READ"
	reportOperationStat   = "STAT"
	reportOperationCreate = "CREATE"
	reportOperationDelete = "DELETE"
)

var mixedOperationOrder = []string{
	reportOperationRead,
	reportOperationStat,
	reportOperationCreate,
	reportOperationDelete,
}

// Aggregate builds a RunSummary from Loader output.
func Aggregate(data *RunData) (*RunSummary, error) {
	if data == nil {
		return nil, errors.New("run data not provided")
	}
	if data.Params == nil {
		return nil, errors.New("run parameters not loaded")
	}
	summary := &RunSummary{
		RunID:             data.RunID,
		GeneratedAt:       data.Params.GeneratedAt,
		ManifestPath:      data.ManifestPath,
		MetadataPath:      data.MetadataPath,
		MissingExpected:   append([]string(nil), data.MissingExpectedSteps...),
		ActualStepIDs:     append([]string(nil), data.Params.ActualStepIDs...),
		DiscoveredStepIDs: append([]string(nil), data.Params.DiscoveredStepIDs...),
	}
	if data.Manifest != nil {
		summary.Integrity = data.Manifest.Integrity
	}

	summary.Environment = buildEnvironmentSummary(data)
	if data.Params.Lifecycle != nil && data.Params.Lifecycle.Workload.State == "rejected" {
		summary.Rejected = true
		summary.RejectionReason = data.Params.Lifecycle.Workload.Error
	}
	workload, workloadWarnings := buildWorkloadSummary(data)
	summary.Workload = workload
	summary.Warnings = append(summary.Warnings, workloadWarnings...)

	steps, totals, stepWarnings := buildStepSummaries(data, workload, summary.Integrity)
	summary.Steps = steps
	summary.Totals = totals
	summary.Warnings = append(summary.Warnings, stepWarnings...)
	if !summary.Rejected {
		// A rejected run submitted no scenario: no driver ran, so nothing is missing.
		summary.Warnings = append(summary.Warnings, rdmaDataPathWarnings(steps, workload, data.Params.DriverStatsError)...)
	}
	summary.Warnings = append(summary.Warnings, nicEnginesWarnings(data.Params.NicEnginesError)...)
	summary.Warnings = append(summary.Warnings, eventLoopEnginesWarnings(data.Params.EventLoopEnginesError)...)

	if len(summary.MissingExpected) > 1 {
		sort.Strings(summary.MissingExpected)
	}
	if len(summary.Warnings) > 1 {
		summary.Warnings = dedupeStrings(summary.Warnings)
		sort.Strings(summary.Warnings)
	}
	return summary, nil
}

func buildEnvironmentSummary(data *RunData) EnvironmentSummary {
	params := data.Params
	env := EnvironmentSummary{
		BaseURL:            params.BaseURL,
		APIPort:            params.APIPort,
		SptImage:           params.SptImage,
		Label:              params.Label,
		ResultsDir:         params.ResultsDir,
		ResultsRoot:        params.ResultsRoot,
		ScenarioFile:       params.ScenarioFile,
		ScenarioStoredPath: params.ScenarioStoredPath,
		AutoResults:        params.ResultsOptions.AutoResults,
		ShutdownOnComplete: params.ResultsOptions.ShutdownOnComplete,
		ShutdownLingerSec:  params.ResultsOptions.ShutdownLingerSeconds,
		DebugEnabled:       params.ResultsOptions.Debug,
		CLIIdentity: CLIIdentitySummary{
			Available: strings.TrimSpace(params.CLI.Version) != "" || strings.TrimSpace(params.CLI.Revision) != "",
			Version:   strings.TrimSpace(params.CLI.Version),
			Revision:  strings.TrimSpace(params.CLI.Revision),
		},
	}
	hosts := make([]HostSummary, 0, len(params.Hosts))
	for _, h := range params.Hosts {
		hosts = append(hosts, HostSummary(h))
	}
	env.Hosts = hosts
	env.EngineIdentity = buildEngineIdentitySummary(data.EngineInfo, data.EngineInfoUnavailableReason)
	return env
}

func buildEngineIdentitySummary(manifest *engineinfo.Manifest, unavailableReason string) EngineIdentitySummary {
	if manifest == nil {
		return EngineIdentitySummary{UnavailableReason: strings.TrimSpace(unavailableReason)}
	}
	identity := EngineIdentitySummary{
		Available:        true,
		Status:           manifest.Consistency.Status,
		Forced:           manifest.Consistency.Forced,
		ParticipantCount: len(manifest.Participants),
	}
	participantCounts := make(map[string]int, len(manifest.Builds))
	for _, participant := range manifest.Participants {
		if participant.BuildID != "" {
			participantCounts[participant.BuildID]++
		}
		if participant.CollectionStatus != engineinfo.StatusCollected {
			identity.Affected = append(identity.Affected, EngineParticipantIssue{
				NodeID: participant.NodeID, Status: participant.CollectionStatus, Reason: participant.Reason,
			})
		}
	}
	for _, build := range manifest.Builds {
		identity.Builds = append(identity.Builds, EngineBuildGroupSummary{
			Version: build.Version, Revision: build.Revision, NodeCount: participantCounts[build.BuildID],
		})
	}
	return identity
}

const (
	workloadTypeList        = workloadreg.List
	workloadTypeRead        = workloadreg.Read
	workloadTypeReadVerify  = workloadreg.ReadVerify
	objectSizeAverageSuffix = " avg"
)

// workloadBucketSet returns the members of a run's target bucket set in order when it has more
// than one bucket: the listed names, or the names generated from the base bucket and the count.
func workloadBucketSet(params ScenarioParams) []string {
	if len(params.BucketNames) > 1 {
		return append([]string(nil), params.BucketNames...)
	}
	if params.BucketCount > 1 {
		if names, err := scenario.TargetBucketMemberNames(params.Bucket, params.BucketCount); err == nil {
			return names
		}
	}
	return nil
}

func buildWorkloadSummary(data *RunData) (WorkloadSummary, []string) {
	params := data.Params.ScenarioParams
	warnings := make([]string, 0, 1)
	sizeBytes, sizeWarn := parseSizeString(params.ObjectSize)
	if sizeWarn != nil {
		warnings = append(warnings, fmt.Sprintf("object size parse error: %v", sizeWarn))
	}
	workloadType := strings.ToLower(strings.TrimSpace(data.Params.WorkloadType))
	if workloadType == "" {
		workloadType = strings.ToLower(strings.TrimSpace(params.WorkloadType))
	}
	isList := strings.EqualFold(workloadType, workloadreg.List)
	objectSizeHuman := ""
	if trimmedSize := strings.TrimSpace(params.ObjectSize); trimmedSize != "" {
		objectSizeHuman = formatBytes(sizeBytes)
		if sizeWarn != nil {
			// A size range such as 16KiB-256KiB is not one size: show it as given, not as 0 B.
			objectSizeHuman = trimmedSize
		}
	}
	summary := WorkloadSummary{
		Type:              workloadType,
		ObjectSizeBytes:   sizeBytes,
		ObjectSizeMiB:     bytesToMiB(sizeBytes),
		ObjectSizeGiB:     bytesToGiB(sizeBytes),
		ObjectSizeHuman:   objectSizeHuman,
		ObjectCount:       params.ObjectCount,
		Threads:           params.Threads,
		Endpoints:         append([]string(nil), params.Endpoints...),
		Bucket:            params.Bucket,
		BucketSet:         workloadBucketSet(params),
		Prefix:            params.Prefix,
		DurationRequest:   params.Duration,
		CleanupEnabled:    params.Cleanup,
		KeepScenario:      params.KeepScenario,
		SliceEndpoints:    params.SliceEndpoints,
		Interfaces:        append([]string(nil), params.Interfaces...),
		HostInterfaces:    hostInterfacesLine(data.Params.HostInterfaces),
		EventLoops:        runEventLoops(data),
		MixedDistribution: mixedDistributionFromParams(workloadType, params),
		S3Driver:          params.S3Driver,
	}
	if isList {
		summary.ObjectSizeHuman = ""
	}
	return summary, warnings
}

func buildStepSummaries(data *RunData, workload WorkloadSummary, integrity *results.IntegritySummary) ([]StepSummary, RunTotals, []string) {
	steps := make([]StepSummary, 0, len(data.StepOrder))
	totals := RunTotals{}
	warnings := make([]string, 0)
	steadyAbsent := steadyAbsentReason(data.EngineInfo)
	labelUses := stepLabelUses(data)

	for idx, stepID := range data.StepOrder {
		stepData := data.Steps[stepID]
		if stepData == nil {
			continue
		}
		summary := StepSummary{
			RangeRead:         stepData.RangeRead,
			Ordinal:           idx + 1,
			StepID:            stepData.StepID,
			PhaseLabel:        phaseLabelFromStep(stepData.StepID),
			Operation:         operationFromStep(stepData.StepID, stepData.Metrics),
			Status:            stepData.Status,
			MissingRequired:   append([]string(nil), stepData.MissingRequired...),
			MissingOptional:   append([]string(nil), stepData.MissingOptional...),
			Notes:             append([]string(nil), stepData.Notes...),
			Delete:            stepData.Delete,
			DeleteEvidence:    stepData.DeleteEvidence,
			DriverStats:       stepData.DriverStats,
			NicPaths:          stepData.NicPaths,
			NicSetMissing:     append([]results.NicNodeFile(nil), stepData.NicSetMissing...),
			EventLoopsMissing: append([]results.NicNodeFile(nil), stepData.EventLoopsMissing...),
		}

		var metrics *PhaseMetrics
		if isMixedStep(stepData.StepID, workload, stepData.Metrics) {
			var mixedWarnings []string
			metrics, summary.OperationBreakdown, mixedWarnings = deriveMixedMetrics(stepData, workload, workload.ObjectSizeBytes)
			summary.IsMixed = metrics != nil
			if summary.IsMixed {
				summary.Operation = "MIXED"
				summary.MixedLatencyNote = "Mixed latency is shown per operation; no combined p50 is derived from per-op quantiles."
			}
			warnings = append(warnings, mixedWarnings...)
		} else {
			metrics = deriveMetrics(stepData, workload.ObjectSizeBytes)
		}
		summary.SuccessUnit = successUnitForOperation(summary.Operation)
		if metrics != nil {
			metrics.Steady = deriveSteadyRates(stepData, summary.IsMixed, steadyAbsent)
			if warning := steadyInstabilityWarning(summary.PhaseLabel, metrics.Steady.Unsteady); warning != "" {
				warnings = append(warnings, warning)
			}
		}
		if metrics != nil && strings.EqualFold(summary.Operation, workloadreg.List) {
			normalizeListMetrics(metrics, integrity)
		}
		if metrics != nil {
			summary.Metrics = metrics
			totals.DurationSeconds += metrics.DurationSeconds
			totals.DataBytes += metrics.DataBytes
			totals.FailureCount += metrics.FailureCount
			totals.StepsCounted++
			// A warning wraps in the narrow TUI, which clips the Failed column.
			if metrics.FailureCount > 0 {
				warnings = append(warnings, fmt.Sprintf("%s: %s %s failed", summary.PhaseLabel, formatInt(metrics.FailureCount), requestWord(metrics.FailureCount)))
			}
		} else if !stepData.MetricsSuppressed {
			statusLabel := string(stepData.Status)
			if statusLabel == "" {
				statusLabel = string(StepStatusUnknown)
			}
			label := summary.PhaseLabel
			if label == "" {
				label = stepData.StepID
			}
			summary.MetricsMissing = true
			totals.MissingPhases = append(totals.MissingPhases, label)
			warnings = append(warnings, fmt.Sprintf("%s metrics unavailable (status: %s)", label, statusLabel))
		}
		label := stepWarningLabel(stepData.StepID)
		if labelUses[label] > 1 {
			// Identical warnings are merged later, and a shared label does not say which step it is.
			label = fmt.Sprintf("%s (%s)", label, stepData.StepID)
		}
		if warning := unresolvedOperationsWarning(label, stepData); warning != "" {
			warnings = append(warnings, warning)
		}
		if warning := seedShortfallWarning(label, data.End, stepData, idx < len(data.StepOrder)-1); warning != "" {
			warnings = append(warnings, warning)
		}
		if warning := failureLimitStopWarning(label, data.End, workload.Type, stepData, summary.Operation, summary.Metrics); warning != "" {
			warnings = append(warnings, warning)
		}
		if warning := savedItemsWarning(label, data.Params, stepData, summary.Operation, summary.Metrics); warning != "" {
			warnings = append(warnings, warning)
		}

		steps = append(steps, summary)
	}
	appendSeededDeleteCleanupPhase(steps, workload)
	// An expected step absent from the index has no fetched config, so whether it would have
	// been MetricsSuppressed is unknown (a generated read or mixed seed step is suppressed by
	// the engine's default). Absent steps therefore only make an uncounted run unavailable.
	for _, stepID := range data.MissingExpectedSteps {
		totals.AbsentPhases = append(totals.AbsentPhases, nonEmpty(phaseLabelFromStep(stepID), stepID))
	}

	totals.DurationHuman = formatSeconds(totals.DurationSeconds)
	totals.DataMiB = bytesToMiB(totals.DataBytes)
	totals.DataGiB = bytesToGiB(totals.DataBytes)
	return steps, totals, warnings
}

func stepWarningLabel(stepID string) string {
	return nonEmpty(phaseLabelFromStep(stepID), stepID)
}

// stepLabelUses counts the steps that each warning label would name.
func stepLabelUses(data *RunData) map[string]int {
	uses := make(map[string]int, len(data.StepOrder))
	for _, stepID := range data.StepOrder {
		if stepData := data.Steps[stepID]; stepData != nil {
			uses[stepWarningLabel(stepData.StepID)]++
		}
	}
	return uses
}

// AllFailedPhase is a phase, or one operation of a mixed phase, that measured nothing because its
// requests failed.
type AllFailedPhase struct {
	Label        string
	Operation    string
	FailureCount int64
	// EmptyListing marks a LIST phase, which counts objects as successes rather than requests.
	EmptyListing bool
}

func requestWord(count int64) string {
	if count == 1 {
		return "request"
	}
	return "requests"
}

// String gives the reason a run exits 1.
func (p AllFailedPhase) String() string {
	switch {
	case p.EmptyListing:
		return fmt.Sprintf("phase %s found no objects and %d %s failed", p.Label, p.FailureCount, requestWord(p.FailureCount))
	case p.Operation != "":
		return fmt.Sprintf("every %s request of phase %s failed (%d failed, 0 succeeded)", p.Operation, p.Label, p.FailureCount)
	}
	return fmt.Sprintf("every request of phase %s failed (%d failed, 0 succeeded)", p.Label, p.FailureCount)
}

// AllFailedPhases lists what has failures and no successes: each ordinary phase, and each operation
// of a mixed phase. In an ordinary workload a DELETE phase is its --cleanup, which is best-effort.
// A LIST phase with no objects and a failed request can't show that a listing was empty, so it's here.
func (s *RunSummary) AllFailedPhases() []AllFailedPhase {
	if s == nil {
		return nil
	}
	var phases []AllFailedPhase
	for _, step := range s.Steps {
		label := step.PhaseLabel
		if label == "" {
			label = step.StepID
		}
		if step.IsMixed {
			for _, op := range step.OperationBreakdown {
				if op.Metrics.SuccessCount == 0 && op.Metrics.FailureCount > 0 {
					phases = append(phases, AllFailedPhase{Label: label, Operation: op.Operation, FailureCount: op.Metrics.FailureCount})
				}
			}
			continue
		}
		if step.Metrics == nil || step.Metrics.SuccessCount != 0 || step.Metrics.FailureCount <= 0 ||
			strings.EqualFold(step.Operation, reportOperationDelete) {
			continue
		}
		phases = append(phases, AllFailedPhase{
			Label:        label,
			FailureCount: step.Metrics.FailureCount,
			EmptyListing: strings.EqualFold(step.Operation, workloadTypeList),
		})
	}
	return phases
}

func successUnitForOperation(operation string) string {
	switch {
	case strings.EqualFold(operation, workloadTypeList):
		return deletemetrics.ObjectUnit
	case strings.EqualFold(operation, reportOperationDelete):
		return deletemetrics.RequestUnit
	default:
		return ""
	}
}

func appendSeededDeleteCleanupPhase(steps []StepSummary, workload WorkloadSummary) {
	if !workload.CleanupEnabled || !strings.EqualFold(workload.Type, workloadreg.Delete) {
		return
	}
	deleteIndex := -1
	cleanupSeconds := 0.0
	cleanupFound := false
	for i := range steps {
		if steps[i].Delete != nil {
			deleteIndex = i
		}
		if scenario.IsSeededDeleteCleanupStepID(steps[i].StepID) &&
			steps[i].Metrics != nil {
			cleanupSeconds = steps[i].Metrics.DurationSeconds
			cleanupFound = true
		}
	}
	if deleteIndex < 0 || !cleanupFound || steps[deleteIndex].Delete.Phases.CleanupSeconds != nil {
		return
	}

	deleteMetrics := *steps[deleteIndex].Delete
	phases := deleteMetrics.Phases
	phases.CleanupSeconds = &cleanupSeconds
	if phases.TotalWallSeconds != nil {
		totalWallSeconds := *phases.TotalWallSeconds + cleanupSeconds
		phases.TotalWallSeconds = &totalWallSeconds
	}
	deleteMetrics.Phases = phases
	steps[deleteIndex].Delete = &deleteMetrics
}

func mixedDistributionFromParams(workloadType string, params ScenarioParams) MixedDistribution {
	if !strings.EqualFold(workloadType, workloadreg.Mixed) && !strings.EqualFold(params.WorkloadType, workloadreg.Mixed) {
		return MixedDistribution{}
	}
	if params.GetDistrib == 0 && params.StatDistrib == 0 && params.PutDistrib == 0 && params.DeleteDistrib == 0 {
		return MixedDistribution{}
	}
	return MixedDistribution{
		Available:     true,
		ReadPercent:   params.GetDistrib,
		StatPercent:   params.StatDistrib,
		CreatePercent: params.PutDistrib,
		DeletePercent: params.DeleteDistrib,
	}
}

func isMixedStep(stepID string, workload WorkloadSummary, totals *MetricsTotals) bool {
	if totals == nil || len(totals.Rows) < 2 {
		return false
	}
	seen, allKnown := mixedOperationSet(totals.Rows)
	if len(seen) < 2 {
		return false
	}
	if strings.HasSuffix(strings.ToLower(stepID), "-mixed") {
		return true
	}
	if strings.EqualFold(workload.Type, workloadreg.Mixed) {
		return true
	}
	return allKnown
}

func deriveMixedMetrics(stepData *StepData, workload WorkloadSummary, objectSizeBytes int64) (*PhaseMetrics, []OperationBreakdown, []string) {
	if stepData == nil || stepData.Metrics == nil || len(stepData.Metrics.Rows) == 0 {
		return nil, nil, nil
	}
	groups := make(map[string][]MetricsTotalsRow, len(stepData.Metrics.Rows))
	for _, row := range stepData.Metrics.Rows {
		op := normalizeReportOperation(row.Operation)
		if op == "" {
			continue
		}
		groups[op] = append(groups[op], row)
	}
	if len(groups) == 0 {
		return nil, nil, nil
	}

	warnings := make([]string, 0, 1)
	if workload.MixedDistribution.Available {
		sum := workload.MixedDistribution.ReadPercent + workload.MixedDistribution.StatPercent + workload.MixedDistribution.CreatePercent + workload.MixedDistribution.DeletePercent
		if sum != 100 {
			warnings = append(warnings, fmt.Sprintf("mixed configured distribution sums to %d%%, expected 100%%", sum))
		}
	}

	orderedOps := orderedOperationKeys(groups)
	breakdown := make([]OperationBreakdown, 0, len(orderedOps))
	metrics := &PhaseMetrics{}
	var totalActualOps int64
	for _, op := range orderedOps {
		opMetrics := deriveOperationMetrics(groups[op], objectSizeBytes)
		actualOps := opMetrics.SuccessCount + opMetrics.FailureCount
		totalActualOps += actualOps
		breakdown = append(breakdown, OperationBreakdown{
			Operation:       op,
			ConfiguredShare: operationConfiguredShare(op, workload.MixedDistribution),
			ActualOps:       actualOps,
			Metrics:         opMetrics,
		})
		metrics.SuccessCount += opMetrics.SuccessCount
		metrics.FailureCount += opMetrics.FailureCount
		metrics.DataBytes += opMetrics.DataBytes
		metrics.ThroughputAvgOps += opMetrics.ThroughputAvgOps
		metrics.ThroughputLastOps += opMetrics.ThroughputLastOps
		metrics.BandwidthAvgMiBps += opMetrics.BandwidthAvgMiBps
		metrics.BandwidthLastMiBps += opMetrics.BandwidthLastMiBps
		if opMetrics.DurationSeconds > metrics.DurationSeconds {
			metrics.DurationSeconds = opMetrics.DurationSeconds
		}
		if opMetrics.Concurrency > metrics.Concurrency {
			metrics.Concurrency = opMetrics.Concurrency
		}
		if opMetrics.ConcurrencyMean > metrics.ConcurrencyMean {
			metrics.ConcurrencyMean = opMetrics.ConcurrencyMean
		}
		if opMetrics.NodeCount > metrics.NodeCount {
			metrics.NodeCount = opMetrics.NodeCount
		}
		if opMetrics.SampleTimestamp > metrics.SampleTimestamp {
			metrics.SampleTimestamp = opMetrics.SampleTimestamp
		}
	}
	metrics.DurationHuman = formatSeconds(metrics.DurationSeconds)
	metrics.DataMiB = bytesToMiB(metrics.DataBytes)
	metrics.DataGiB = bytesToGiB(metrics.DataBytes)
	metrics.HasDataTransfer = metrics.DataBytes > 0
	if objectSizeBytes > 0 {
		metrics.ObjectSizeBytes = objectSizeBytes
		metrics.ObjectSizeMiB = bytesToMiB(objectSizeBytes)
		metrics.ObjectSizeGiB = bytesToGiB(objectSizeBytes)
		metrics.ObjectSizeHuman = formatBytes(objectSizeBytes)
	}
	if totalActualOps > 0 {
		for i := range breakdown {
			share := float64(breakdown[i].ActualOps) * 100 / float64(totalActualOps)
			breakdown[i].ActualShare = &share
		}
	}
	return metrics, breakdown, warnings
}

func deriveOperationMetrics(rows []MetricsTotalsRow, objectSizeBytes int64) PhaseMetrics {
	if len(rows) == 0 {
		return PhaseMetrics{}
	}
	best := rows[0]
	metrics := PhaseMetrics{HasCorruptCount: true}
	for _, row := range rows {
		metrics.SuccessCount += row.SuccessCount
		metrics.FailureCount += row.FailureCount
		metrics.CorruptCount += row.CorruptCount
		metrics.HasCorruptCount = metrics.HasCorruptCount && row.HasCorruptCount
		metrics.DataBytes += row.SizeBytes
		metrics.ThroughputAvgOps += row.ThroughputAvgOps
		metrics.ThroughputLastOps += row.ThroughputLastOps
		metrics.BandwidthAvgMiBps += row.BandwidthAvgMiBps
		metrics.BandwidthLastMiBps += row.BandwidthLastMiBps
		if row.StepDurationSeconds > metrics.DurationSeconds {
			metrics.DurationSeconds = row.StepDurationSeconds
		}
		if row.Concurrency > metrics.Concurrency {
			metrics.Concurrency = row.Concurrency
		}
		if row.ConcurrencyMean > metrics.ConcurrencyMean {
			metrics.ConcurrencyMean = row.ConcurrencyMean
		}
		if row.NodeCount > metrics.NodeCount {
			metrics.NodeCount = row.NodeCount
		}
		if row.SampleTimestamp > metrics.SampleTimestamp {
			metrics.SampleTimestamp = row.SampleTimestamp
		}
		if row.SuccessCount+row.FailureCount > best.SuccessCount+best.FailureCount {
			best = row
		}
	}
	metrics.DataMiB = bytesToMiB(metrics.DataBytes)
	metrics.DataGiB = bytesToGiB(metrics.DataBytes)
	metrics.HasDataTransfer = metrics.DataBytes > 0
	metrics.DurationHuman = formatSeconds(metrics.DurationSeconds)
	metrics.LatencyHeadlineMs = preferredLatencyMicros(best) / 1000.0
	metrics.LatencyMedianMs = best.LatencyP50Micros / 1000.0
	metrics.LatencyP90Ms = best.LatencyP90Micros / 1000.0
	metrics.LatencyP99Ms = best.LatencyP99Micros / 1000.0
	metrics.LatencyP999Ms = best.LatencyP999Micros / 1000.0
	metrics.TTFBMedianMs = best.TTFBP50Micros / 1000.0
	metrics.TTFBP90Ms = best.TTFBP90Micros / 1000.0
	metrics.TTFBP99Ms = best.TTFBP99Micros / 1000.0
	metrics.TTFBP999Ms = best.TTFBP999Micros / 1000.0
	if objectSizeBytes > 0 {
		metrics.ObjectSizeBytes = objectSizeBytes
		metrics.ObjectSizeMiB = bytesToMiB(objectSizeBytes)
		metrics.ObjectSizeGiB = bytesToGiB(objectSizeBytes)
		metrics.ObjectSizeHuman = formatBytes(objectSizeBytes)
	}
	return metrics
}

func operationConfiguredShare(op string, dist MixedDistribution) *float64 {
	if !dist.Available {
		return nil
	}
	var value float64
	switch normalizeReportOperation(op) {
	case reportOperationRead:
		value = float64(dist.ReadPercent)
	case reportOperationStat:
		value = float64(dist.StatPercent)
	case reportOperationCreate:
		value = float64(dist.CreatePercent)
	case reportOperationDelete:
		value = float64(dist.DeletePercent)
	default:
		return nil
	}
	return &value
}

func orderedOperationKeys(groups map[string][]MetricsTotalsRow) []string {
	ordered := make([]string, 0, len(groups))
	for _, op := range mixedOperationOrder {
		if _, ok := groups[op]; ok {
			ordered = append(ordered, op)
		}
	}
	unknown := make([]string, 0, len(groups))
	for op := range groups {
		if !isKnownMixedOperation(op) {
			unknown = append(unknown, op)
		}
	}
	if len(unknown) > 1 {
		sort.Strings(unknown)
	}
	return append(ordered, unknown...)
}

func normalizeReportOperation(op string) string {
	switch strings.ToUpper(strings.TrimSpace(op)) {
	case "GET", reportOperationRead:
		return reportOperationRead
	case "HEAD", reportOperationStat:
		return reportOperationStat
	case "PUT", reportOperationCreate, "WRITE":
		return reportOperationCreate
	case reportOperationDelete:
		return reportOperationDelete
	default:
		return strings.ToUpper(strings.TrimSpace(op))
	}
}

func mixedOperationSet(rows []MetricsTotalsRow) (map[string]struct{}, bool) {
	seen := make(map[string]struct{}, len(rows))
	allKnown := true
	for _, row := range rows {
		op := normalizeReportOperation(row.Operation)
		if op == "" {
			continue
		}
		seen[op] = struct{}{}
		if !isKnownMixedOperation(op) {
			allKnown = false
		}
	}
	return seen, allKnown && len(seen) > 0
}

func isKnownMixedOperation(op string) bool {
	switch op {
	case reportOperationRead, reportOperationStat, reportOperationCreate, reportOperationDelete:
		return true
	default:
		return false
	}
}

func deriveMetrics(stepData *StepData, objectSizeBytes int64) *PhaseMetrics {
	if stepData == nil || stepData.Metrics == nil || len(stepData.Metrics.Rows) == 0 {
		return nil
	}
	operationHint := operationFromStep(stepData.StepID, stepData.Metrics)
	row := stepData.Metrics.Rows[selectMetricsRowIndex(stepData.Metrics, operationHint)]

	metrics := &PhaseMetrics{
		SuccessCount:       row.SuccessCount,
		FailureCount:       row.FailureCount,
		CorruptCount:       row.CorruptCount,
		HasCorruptCount:    row.HasCorruptCount,
		DataBytes:          row.SizeBytes,
		DataMiB:            bytesToMiB(row.SizeBytes),
		DataGiB:            bytesToGiB(row.SizeBytes),
		HasDataTransfer:    row.SizeBytes > 0,
		DurationSeconds:    row.StepDurationSeconds,
		DurationHuman:      formatSeconds(row.StepDurationSeconds),
		ThroughputAvgOps:   row.ThroughputAvgOps,
		ThroughputLastOps:  row.ThroughputLastOps,
		BandwidthAvgMiBps:  row.BandwidthAvgMiBps,
		BandwidthLastMiBps: row.BandwidthLastMiBps,
		LatencyHeadlineMs:  preferredLatencyMicros(row) / 1000.0,
		LatencyMedianMs:    row.LatencyP50Micros / 1000.0,
		LatencyP90Ms:       row.LatencyP90Micros / 1000.0,
		LatencyP99Ms:       row.LatencyP99Micros / 1000.0,
		LatencyP999Ms:      row.LatencyP999Micros / 1000.0,
		TTFBMedianMs:       row.TTFBP50Micros / 1000.0,
		TTFBP90Ms:          row.TTFBP90Micros / 1000.0,
		TTFBP99Ms:          row.TTFBP99Micros / 1000.0,
		TTFBP999Ms:         row.TTFBP999Micros / 1000.0,
		Concurrency:        row.Concurrency,
		ConcurrencyMean:    row.ConcurrencyMean,
		NodeCount:          row.NodeCount,
		SampleTimestamp:    row.SampleTimestamp,
	}

	if objectSizeBytes > 0 {
		metrics.ObjectSizeBytes = objectSizeBytes
		metrics.ObjectSizeMiB = bytesToMiB(objectSizeBytes)
		metrics.ObjectSizeGiB = bytesToGiB(objectSizeBytes)
		metrics.ObjectSizeHuman = formatBytes(objectSizeBytes)
	} else if strings.EqualFold(row.Operation, reportOperationRead) && row.SuccessCount > 0 && row.SizeBytes > 0 &&
		stepData.RangeRead == nil && !stepData.RangeReadExpected { // A partial READ averages its ranges, not its objects.
		averageSizeBytes := int64(math.Round(float64(row.SizeBytes) / float64(row.SuccessCount)))
		metrics.ObjectSizeBytes = averageSizeBytes
		metrics.ObjectSizeMiB = bytesToMiB(averageSizeBytes)
		metrics.ObjectSizeGiB = bytesToGiB(averageSizeBytes)
		metrics.ObjectSizeHuman = formatBytes(averageSizeBytes) + objectSizeAverageSuffix
	}
	return metrics
}

// normalizeListMetrics keeps discovery cardinality separate from payload-transfer accounting.
// Engine LIST totals count distributed object emissions; once canonical selection evidence is
// available, the run summary reports the deduplicated, post-cap candidate count instead.
func normalizeListMetrics(metrics *PhaseMetrics, integrity *results.IntegritySummary) {
	metrics.DataBytes = 0
	metrics.DataMiB = 0
	metrics.DataGiB = 0
	metrics.HasDataTransfer = false
	metrics.BandwidthAvgMiBps = 0
	metrics.BandwidthLastMiBps = 0
	if integrity == nil || !integrity.SelectionCountsValid {
		return
	}
	metrics.SuccessCount = integrity.SelectionCount
	metrics.ThroughputAvgOps = 0
	metrics.ThroughputLastOps = 0
	if metrics.DurationSeconds > 0 {
		metrics.ThroughputAvgOps = float64(integrity.SelectionCount) / metrics.DurationSeconds
	}
}

func preferredLatencyMicros(row MetricsTotalsRow) float64 {
	if row.LatencyP50Micros > 0 {
		return row.LatencyP50Micros
	}
	return row.LatencyAvgMicros
}

// selectMetricsRowIndex returns the position of the row a single-operation phase reports;
// totals must contain at least one row.
func selectMetricsRowIndex(totals *MetricsTotals, operationHint string) int {
	if operationHint != "" {
		upperHint := strings.ToUpper(operationHint)
		for i, row := range totals.Rows {
			if strings.ToUpper(strings.TrimSpace(row.Operation)) == upperHint {
				return i
			}
		}
	}
	// Fallback: choose the row with the highest success count, otherwise the first row.
	best := 0
	for i, row := range totals.Rows {
		if row.SuccessCount > totals.Rows[best].SuccessCount {
			best = i
		}
	}
	return best
}

func phaseLabelFromStep(stepID string) string {
	if stepID == "" {
		return ""
	}
	lowerStepID := strings.ToLower(stepID)
	switch {
	case strings.HasSuffix(lowerStepID, "-cleanup-seed"):
		return "Cleanup seed"
	case strings.HasSuffix(lowerStepID, "-cleanup-put"):
		return "Cleanup CREATE"
	case strings.HasSuffix(lowerStepID, "-mixed"):
		return "Mixed"
	}
	parts := strings.Split(stepID, "-")
	if len(parts) == 0 {
		return ""
	}
	label := parts[len(parts)-1]
	if label == "" && len(parts) > 1 {
		label = parts[len(parts)-2]
	}
	return titleize(label)
}

func operationFromStep(stepID string, totals *MetricsTotals) string {
	if strings.HasSuffix(strings.ToLower(stepID), "-mixed") {
		return "MIXED"
	}
	if totals != nil && len(totals.Rows) == 1 {
		op := normalizeReportOperation(totals.Rows[0].Operation)
		if op != "" {
			return op
		}
	}
	if stepID != "" {
		parts := strings.Split(stepID, "-")
		if len(parts) > 0 {
			op := parts[len(parts)-1]
			if op != "" {
				return normalizeReportOperation(op)
			}
		}
	}
	if totals != nil && len(totals.Rows) > 0 {
		return normalizeReportOperation(totals.Rows[0].Operation)
	}
	return ""
}

func parseSizeString(value string) (int64, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return 0, nil
	}
	upper := strings.ToUpper(trimmed)
	idx := strings.IndexFunc(upper, func(r rune) bool {
		return (r < '0' || r > '9') && r != '.'
	})
	var numPart, unitPart string
	if idx == -1 {
		numPart = upper
	} else {
		numPart = strings.TrimSpace(upper[:idx])
		unitPart = strings.TrimSpace(upper[idx:])
	}
	if numPart == "" {
		return 0, fmt.Errorf("size value %q missing numeric component", value)
	}
	f, err := strconv.ParseFloat(numPart, 64)
	if err != nil {
		return 0, fmt.Errorf("parse size %q: %w", value, err)
	}
	multiplier := sizeUnitMultiplier(unitPart)
	if multiplier == 0 {
		return 0, fmt.Errorf("unknown size unit %q", unitPart)
	}
	bytes := f * multiplier
	if math.IsNaN(bytes) || math.IsInf(bytes, 0) {
		return 0, fmt.Errorf("invalid size value %q", value)
	}
	return int64(bytes + 0.5), nil
}

func sizeUnitMultiplier(unit string) float64 {
	switch unit {
	case "", "B":
		return 1
	case "K", "KB", "KIB":
		return float64(bytesInKiB)
	case "M", "MB", "MIB":
		return float64(bytesInMiB)
	case "G", "GB", "GIB":
		return float64(bytesInGiB)
	case "T", "TB", "TIB":
		return float64(constants.BytesPerTiB)
	default:
		return 0
	}
}

func bytesToMiB(bytes int64) float64 {
	if bytes == 0 {
		return 0
	}
	return float64(bytes) / float64(bytesInMiB)
}

func bytesToGiB(bytes int64) float64 {
	if bytes == 0 {
		return 0
	}
	return float64(bytes) / float64(bytesInGiB)
}

func formatBytes(bytes int64) string {
	if bytes == 0 {
		return "0 B"
	}
	abs := math.Abs(float64(bytes))
	switch {
	case abs >= float64(constants.BytesPerTiB):
		return fmt.Sprintf("%.2f %s", float64(bytes)/float64(constants.BytesPerTiB), constants.UnitTiB)
	case abs >= float64(bytesInGiB):
		return fmt.Sprintf("%.2f %s", float64(bytes)/float64(bytesInGiB), constants.UnitGiB)
	case abs >= float64(bytesInMiB):
		return fmt.Sprintf("%.2f %s", float64(bytes)/float64(bytesInMiB), constants.UnitMiB)
	case abs >= float64(bytesInKiB):
		return fmt.Sprintf("%.2f %s", float64(bytes)/float64(bytesInKiB), constants.UnitKiB)
	default:
		return fmt.Sprintf("%d %s", bytes, constants.UnitByte)
	}
}

func formatSeconds(seconds float64) string {
	if seconds <= 0 {
		return "0s"
	}
	if seconds < 1 {
		return fmt.Sprintf("%dms", int(math.Round(seconds*1000)))
	}
	if seconds < 60 {
		return formatFloat(seconds, 2) + "s"
	}
	minutes := int(seconds / 60)
	remaining := seconds - float64(minutes*60)
	if minutes < 60 {
		if remaining < 0.01 {
			return fmt.Sprintf("%dm", minutes)
		}
		return fmt.Sprintf("%dm %ss", minutes, formatFloat(remaining, 2))
	}
	hours := minutes / 60
	minutes = minutes % 60
	if remaining < 0.01 {
		return fmt.Sprintf("%dh %dm", hours, minutes)
	}
	return fmt.Sprintf("%dh %dm %ss", hours, minutes, formatFloat(remaining, 2))
}

func dedupeStrings(values []string) []string {
	if len(values) == 0 {
		return values
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func titleize(value string) string {
	if value == "" {
		return ""
	}
	lower := strings.ToLower(value)
	return strings.ToUpper(lower[:1]) + lower[1:]
}

func formatFloat(value float64, precision int) string {
	format := fmt.Sprintf("%%.%df", precision)
	str := fmt.Sprintf(format, value)
	if strings.Contains(str, ".") {
		str = strings.TrimRight(str, "0")
		str = strings.TrimRight(str, ".")
	}
	if str == "" {
		return "0"
	}
	return str
}

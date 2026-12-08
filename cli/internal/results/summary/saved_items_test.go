package summary

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/results"
)

const savedItemsStepID = "mt-001-20261208.100000.000-write"

func savedItemsManifest(status, errText string) *results.StepManifest {
	return &results.StepManifest{StepID: savedItemsStepID, Files: []results.FileStatus{{
		Name: savedItemsStepID + "." + constants.ResultsArtifactSuffixItems, Status: status, Error: errText,
	}}}
}

func writeSavedItems(t *testing.T, dir, content string) {
	t.Helper()
	path := filepath.Join(dir, savedItemsStepID+"."+constants.ResultsArtifactSuffixItems)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadSavedItemsCountsOnlyCompleteRows(t *testing.T) {
	dir := t.TempDir()
	writeSavedItems(t, dir, "a,1\nb,2\nc,3\npartial")
	got := loadSavedItems(context.Background(), dir, savedItemsManifest(fileStatusOK, ""))
	if !got.Saved || got.Rows != 3 || got.ReadError != "" {
		t.Fatalf("loadSavedItems() = %+v, want 3 saved rows", got)
	}
}

func TestLoadSavedItemsCountsWithANilContext(t *testing.T) {
	dir := t.TempDir()
	writeSavedItems(t, dir, "a,1\nb,2\n")
	got := loadSavedItems(nil, dir, savedItemsManifest(fileStatusOK, ""))
	if !got.Saved || got.Rows != 2 || got.ReadError != "" {
		t.Fatalf("loadSavedItems() = %+v, want 2 saved rows", got)
	}
}

func TestLoadSavedItemsReportsAMissingOrFailedFetch(t *testing.T) {
	dir := t.TempDir()
	if got := loadSavedItems(context.Background(), dir, &results.StepManifest{StepID: savedItemsStepID}); got.Saved || got.FetchErr != "" {
		t.Fatalf("absent from index.json: %+v", got)
	}
	failed := loadSavedItems(context.Background(), dir,
		savedItemsManifest("error", "range 1-2 returned 1048576 bytes, want 2"))
	if failed.Saved || failed.FetchErr != "range 1-2 returned 1048576 bytes, want 2" {
		t.Fatalf("failed fetch: %+v", failed)
	}
	if got := loadSavedItems(context.Background(), dir, savedItemsManifest(fileStatusOK, "")); got.Saved {
		t.Fatalf("indexed ok but absent on disk: %+v", got)
	}
}

func TestLoadSavedItemsStopsOnACancelledContext(t *testing.T) {
	dir := t.TempDir()
	writeSavedItems(t, dir, "a\n")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := loadSavedItems(ctx, dir, savedItemsManifest(fileStatusOK, "")); !got.Saved || got.ReadError == "" {
		t.Fatalf("cancelled count: %+v, want a read error", got)
	}
}

func TestSavedItemsWarning(t *testing.T) {
	saveItems := &RunParams{ScenarioParams: ScenarioParams{SaveItems: true}}
	metrics := &PhaseMetrics{SuccessCount: 100}
	lifecycle := &OperationLifecycle{CountsKnown: true, Total: LifecycleCounts{Accepted: 100}}
	for _, tc := range []struct {
		name      string
		params    *RunParams
		step      *StepData
		operation string
		metrics   *PhaseMetrics
		want      string
	}{
		{"missing", saveItems, &StepData{SavedItems: &SavedItems{}}, "CREATE", metrics,
			"Write: --save-items was requested, but items.csv was not saved; the step had 100 successful CREATE operations"},
		{"failed fetch", saveItems, &StepData{SavedItems: &SavedItems{FetchErr: "range error"}}, "CREATE", metrics,
			"Write: --save-items was requested, but items.csv was not saved (range error); the step had 100 successful CREATE operations"},
		{"missing without a count", saveItems, &StepData{SavedItems: &SavedItems{}}, "CREATE", nil,
			"Write: --save-items was requested, but items.csv was not saved"},
		{"unreadable", saveItems, &StepData{SavedItems: &SavedItems{Saved: true, ReadError: "context canceled"}}, "CREATE", metrics,
			"Write: --save-items was requested, but items.csv could not be read: context canceled"},
		{"fewer rows", saveItems, &StepData{SavedItems: &SavedItems{Saved: true, Rows: 90}}, "CREATE", metrics,
			"Write: items.csv has 90 rows, fewer than the step's 100 successful CREATE operations (10 missing)"},
		{"equal rows", saveItems, &StepData{SavedItems: &SavedItems{Saved: true, Rows: 100}}, "CREATE", metrics, ""},
		{"more rows", saveItems, &StepData{SavedItems: &SavedItems{Saved: true, Rows: 101}}, "CREATE", metrics, ""},
		{"suppressed step counted from the lifecycle", saveItems, &StepData{
			MetricsSuppressed: true, Lifecycle: lifecycle, Limits: &StepLimits{OpType: seedOperationCreate},
			SavedItems: &SavedItems{Saved: true, Rows: 40}}, "", nil,
			"Write: items.csv has 40 rows, fewer than the step's 100 successful CREATE operations (60 missing)"},
		{"multipart suppressed step has no count", saveItems, &StepData{
			MetricsSuppressed: true, Lifecycle: lifecycle, Limits: &StepLimits{OpType: seedOperationCreate, Multipart: true},
			SavedItems: &SavedItems{Saved: true, Rows: 40}}, "", nil, ""},
		{"cleanup DELETE step", saveItems, &StepData{SavedItems: &SavedItems{}}, "DELETE", metrics, ""},
		{"save-items not requested", &RunParams{}, &StepData{SavedItems: &SavedItems{}}, "CREATE", metrics, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := savedItemsWarning("Write", tc.params, tc.step, tc.operation, tc.metrics); got != tc.want {
				t.Fatalf("savedItemsWarning() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLoaderLoadsSavedItemsOnlyForASaveItemsRun(t *testing.T) {
	for _, saveItems := range []bool{true, false} {
		runDir := t.TempDir()
		writeSavedItems(t, runDir, "a\nb\n")
		writeManifest(t, runDir, &results.Manifest{
			BaseURL: "http://example", OutputDir: runDir, GeneratedAt: time.Now().UTC(),
			Steps: []results.StepManifest{*savedItemsManifest(fileStatusOK, "")},
		})
		writeParams(t, runDir, &RunParams{
			ExpectedStepIDs: []string{savedItemsStepID}, ScenarioParams: ScenarioParams{SaveItems: saveItems},
		})
		data, _ := NewLoader().Load(context.Background(), runDir)
		if data == nil || data.Steps[savedItemsStepID] == nil {
			t.Fatal("step not loaded")
		}
		got := data.Steps[savedItemsStepID].SavedItems
		if saveItems && (got == nil || got.Rows != 2) || !saveItems && got != nil {
			t.Fatalf("save-items %v: SavedItems = %+v", saveItems, got)
		}
	}
}

func TestSavedItemsWarningIsLoadedAggregatedAndRendered(t *testing.T) {
	dir := t.TempDir()
	writeSavedItems(t, dir, strings.Repeat("item\n", 90))
	data := &RunData{
		RunID:     "mt-20261208.100000.000",
		StepOrder: []string{savedItemsStepID},
		End:       RunEndCompleted,
		Params: &RunParams{WorkloadType: "write", ScenarioParams: ScenarioParams{
			WorkloadType: "write", ObjectSize: "1KiB", Duration: "10s", SaveItems: true,
		}},
		Steps: map[string]*StepData{savedItemsStepID: {
			StepID: savedItemsStepID,
			Status: StepStatusComplete,
			Metrics: &MetricsTotals{StepID: savedItemsStepID, Rows: []MetricsTotalsRow{
				{Operation: "CREATE", SuccessCount: 100, SizeBytes: 102400, StepDurationSeconds: 10, ThroughputAvgOps: 10, NodeCount: 2},
			}},
			SavedItems: loadSavedItems(context.Background(), dir, savedItemsManifest(fileStatusOK, "")),
		}},
	}
	summary, err := Aggregate(data)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	const want = "items.csv has 90 rows, fewer than the step's 100 successful CREATE operations (10 missing)"
	found := false
	for _, warning := range summary.Warnings {
		found = found || strings.Contains(warning, want)
	}
	if !found {
		t.Fatalf("warnings = %q, want one containing %q", summary.Warnings, want)
	}
	for name, text := range map[string]string{
		"full":    NewRenderer(RenderOptions{MaxWidth: 110}).FullReport(summary),
		"compact": NewRenderer(RenderOptions{MaxWidth: 72}).CompactSnippet(summary),
	} {
		if flat := strings.Join(strings.Fields(text), " "); !strings.Contains(flat, want) {
			t.Fatalf("%s output omits the warning:\n%s", name, text)
		}
	}
}

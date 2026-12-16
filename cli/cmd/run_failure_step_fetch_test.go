package cmd

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/portcheck"
	"github.com/dell/storage-performance-tool/cli/internal/results"
)

func TestWithFailureStepAddsTheFailedStepOnce(t *testing.T) {
	for _, test := range []struct {
		name    string
		fetch   []string
		tracker *portcheck.RunResult
		want    []string
	}{
		{name: "no tracker", fetch: []string{"mt-001-create"}, want: []string{"mt-001-create"}},
		{
			name: "no failure", fetch: []string{"mt-001-create"},
			tracker: &portcheck.RunResult{FinalState: constants.StateCompleted},
			want:    []string{"mt-001-create"},
		},
		{
			name: "failed later step", fetch: []string{"mt-001-create"},
			tracker: &portcheck.RunResult{FinalState: constants.StateFailed, FailureStepID: "mt-002-read"},
			want:    []string{"mt-001-create", "mt-002-read"},
		},
		{
			name: "failed step already fetched", fetch: []string{"mt-001-create", "mt-002-read"},
			tracker: &portcheck.RunResult{FinalState: constants.StateFailed, FailureStepID: "mt-002-read"},
			want:    []string{"mt-001-create", "mt-002-read"},
		},
		{
			name:    "nothing discovered",
			tracker: &portcheck.RunResult{FinalState: constants.StateFailed, FailureStepID: "mt-001-create"},
			want:    []string{"mt-001-create"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := withFailureStep(test.fetch, test.tracker)
			if strings.Join(got, ",") != strings.Join(test.want, ",") {
				t.Fatalf("withFailureStep() = %v, want %v", got, test.want)
			}
		})
	}
}

// A step that fails before it publishes metrics is not among the discovered steps, but its
// errors.log names the failure, so the auto-results fetch asks for it too.
func TestAutoResultsFetchTheStepThatFailedBeforeItsMetrics(t *testing.T) {
	const createStep = "mt-001-20261206.120000.000-create"
	const readStep = "mt-002-20261206.120000.000-read"
	installAutoResultsFakes(t, []string{createStep})
	newRunTrackerFunc = func(string) autoResultsRunTracker {
		return &fakeRunTracker{result: &portcheck.RunResult{
			FinalState:      constants.StateFailed,
			FailureStepID:   readStep,
			FailureCategory: "configuration",
			FailureMessage:  "failed to open the target-bucket control client: storage.net.ssl.provider=OPENSSL is not supported",
		}}
	}
	fetcher := &fakeFetcher{manifest: &results.Manifest{}}
	newResultsFetcherFunc = func(_, output string, _ []string) autoResultsFetcher {
		fetcher.output = output
		return fetcher
	}
	root := t.TempDir()
	monitor := startAutoResultsMonitor(
		context.Background(), "http://127.0.0.1:1", "mt", root, []string{createStep, readStep}, 42, false, nil, "9999",
		false, 0, "", &runMetadata{ResultsRoot: root, WorkloadType: WorkloadTypeWrite},
		io.Discard, io.Discard, "", nil)
	monitor.Arm()
	<-monitor.done
	fetcher.mu.Lock()
	defer fetcher.mu.Unlock()
	if got := strings.Join(fetcher.stepIDs, ","); got != createStep+","+readStep {
		t.Fatalf("fetched steps = %s, want %s,%s", got, createStep, readStep)
	}
}

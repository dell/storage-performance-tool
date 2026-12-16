package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/results"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

// A healthy run whose step turns the metrics summary off writes no metrics.total.csv by design and
// exits 0, as before #519; the same step without the setting still exits 1 for its missing totals
// (summary-persist-false-exits-1 01). The run goes through the auto-results monitor and a real
// fetcher against an engine that 404s the totals.
func TestAHealthyRunWithTheSummaryOffExits0(t *testing.T) {
	const step = "w-001-20261207.120000.000-create"
	for _, tc := range []struct {
		name    string
		config  string
		wantMsg string
	}{
		{name: "persist false", config: "output:\n  metrics:\n    summary:\n      persist: false\n"},
		{name: "no persist key", config: "output:\n  metrics:\n    summary: {}\n",
			wantMsg: lostArtifactMsg + results.ErrNoStepTotals.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/logs/" + step + "/index.json":
					_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": []map[string]any{
						{"logger": "metrics.FileTotal", "size": 5},
						{"logger": "Config", "size": len(tc.config)},
					}})
				case "/logs/" + step + "/Config":
					_, _ = w.Write([]byte(tc.config))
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
			monitor := startAutoResultsMonitor(
				context.Background(), "http://127.0.0.1:1", "w", root, []string{step}, 42, false, nil, "9999",
				false, 0, "", &runMetadata{ResultsRoot: root, WorkloadType: WorkloadTypeWrite},
				io.Discard, io.Discard, "", nil)
			monitor.Arm()
			var outcome autoResultsOutcome
			select {
			case outcome = <-monitor.done:
			case <-time.After(10 * time.Second):
				t.Fatal("monitor did not complete")
			}
			err := resolveRunCompletionError(nil, outcome, true, scenario.Params{WorkloadType: WorkloadTypeWrite})
			if tc.wantMsg == "" {
				if err != nil || outcome.ArtifactErr != nil {
					t.Fatalf("err = %v, artifact err = %v, want exit 0", err, outcome.ArtifactErr)
				}
				return
			}
			var exit *ExitCodeError
			if !errors.As(err, &exit) || exit.Code != constants.ExitCodeWorkloadFailure || !strings.Contains(exit.Msg, tc.wantMsg) {
				t.Fatalf("err = %v, want exit %d with %q", err, constants.ExitCodeWorkloadFailure, tc.wantMsg)
			}
		})
	}
}

package results

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
)

func newTestServer(t *testing.T, handlers map[string]http.HandlerFunc) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	for p, h := range handlers {
		mux.HandleFunc(p, h)
	}
	return httptest.NewServer(mux)
}

func enginePagedArtifactHandler(content []byte, pageSize int, plainCalls, rangeCalls *int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprint(len(content)))
			return
		}
		rangeHeader := r.Header.Get("Range")
		if rangeHeader == "" {
			if plainCalls != nil {
				atomic.AddInt32(plainCalls, 1)
			}
			_, _ = w.Write(content[:min(len(content), pageSize-1)])
			return
		}
		if rangeCalls != nil {
			atomic.AddInt32(rangeCalls, 1)
		}
		var start, end int64
		if _, err := fmt.Sscanf(rangeHeader, "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if start < 0 || end < start || start >= int64(len(content)) {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		n := min(end+1, int64(pageSize), int64(len(content))-start)
		_, _ = w.Write(content[int(start):int(start+n)])
	}
}

func TestFetcher_HappyPath_AllArtifacts(t *testing.T) {
	step := "qs-write-001-20250101.000000.000-create"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3},
					{"logger": "Cli", "href": "/logs/" + step + "/Cli", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 4},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": 4},
					{"logger": "metrics.File", "href": "/logs/" + step + "/metrics.File", "size": 4},
					{"logger": "Scenario", "href": "/logs/" + step + "/Scenario", "size": 3},
					{"logger": "metrics.threshold.FileTotal", "href": "/logs/" + step + "/metrics.threshold.FileTotal", "size": 2},
					{"logger": "OpTraces", "href": "/logs/" + step + "/OpTraces", "size": 5},
					{"logger": "Multipart", "href": "/logs/" + step + "/Multipart", "size": 12},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal":           func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":                      func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cfg")) },
		"/logs/" + step + "/Cli":                         func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cli")) },
		"/logs/" + step + "/Messages":                    func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msgs")) },
		"/logs/" + step + "/Errors":                      func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("errs")) },
		"/logs/" + step + "/metrics.File":                func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("mavg")) },
		"/logs/" + step + "/Scenario":                    func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("scn")) },
		"/logs/" + step + "/metrics.threshold.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("th")) },
		"/logs/" + step + "/OpTraces":                    func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("trace")) },
		// multipart log under the engine's logger name
		"/logs/" + step + "/Multipart": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("part,ts\n1,2\n")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {} // no-op

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	// Verify files and manifest
	required := []string{
		step + ".metrics.total.csv",
		step + ".config.yaml",
		step + ".cli.args.log",
		step + ".messages.log",
		step + ".errors.log",
	}
	for _, name := range required {
		p := filepath.Join(out, name)
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("missing required file: %s: %v", name, err)
		}
	}

	// Verify multipart saved
	if _, err := os.Stat(filepath.Join(out, step+".multipart.csv")); err != nil {
		t.Fatalf("missing multipart file: %v", err)
	}

	// Manifest exists and contains our step
	data, err := os.ReadFile(filepath.Join(out, "index.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if !strings.Contains(string(data), step) {
		t.Fatalf("manifest does not reference step %s", step)
	}
	if man.BaseURL == "" || man.OutputDir == "" || len(man.Steps) != 1 {
		t.Fatalf("manifest fields not populated correctly: %#v", man)
	}
}

// multipartFetchServer serves a step index that lists the engine's multipart log under its logger
// name, Multipart, plus any extra index entries, and counts requests for the multipart log.
func multipartFetchServer(t *testing.T, step string, content []byte, listMultipart bool, extra []string, calls *int32) *httptest.Server {
	t.Helper()
	handlers := map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, _ *http.Request) {
			items := []map[string]any{{"logger": "metrics.FileTotal", "size": 5}}
			if listMultipart {
				items = append(items, map[string]any{"logger": "Multipart", "href": "/logs/" + step + "/Multipart", "size": len(content), "content_type": "text/csv"})
			}
			for _, name := range extra {
				items = append(items, map[string]any{"logger": name, "size": 2})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": items})
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Multipart": func(w http.ResponseWriter, _ *http.Request) {
			atomic.AddInt32(calls, 1)
			_, _ = w.Write(content)
		},
	}
	for _, name := range extra {
		handlers["/logs/"+step+"/"+name] = func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{}")) }
	}
	return newTestServer(t, handlers)
}

func multipartStatus(t *testing.T, manifest *Manifest, name string) FileStatus {
	t.Helper()
	for _, status := range manifest.Steps[0].Files {
		if status.Name == name {
			return status
		}
	}
	t.Fatalf("%s not recorded in manifest: %+v", name, manifest.Steps[0].Files)
	return FileStatus{}
}

func TestFetcherSavesMultipartLogListedUnderEngineLoggerName(t *testing.T) {
	step := "mt-001-20261116.120000.000-create"
	content := []byte("Phase,ItemPath,UploadId,PartNumber,StartTs,Duration[us],Latency[us],Bytes\n" +
		"INIT,b/o1,u1,-1,1763290000000,900,800,0\n")
	var calls int32
	// What a real single engine lists: its event loops and lifecycle under their logger names, and its
	// own node-000 lifecycle copy. Only a step of two or more slices lists event.loops.node-NNN.json.
	srv := multipartFetchServer(t, step, content, true,
		[]string{"EventLoops", "OperationLifecycle", "operation.lifecycle.node-000.csv"}, &calls)
	defer srv.Close()

	out := t.TempDir()
	manifest, err := NewFetcher(srv.URL, out).FetchArtifactsForSteps(context.Background(), []string{step})
	if err != nil {
		t.Fatal(err)
	}
	name := step + "." + constants.ResultsArtifactSuffixMultipart
	got, err := os.ReadFile(filepath.Join(out, name))
	if err != nil {
		t.Fatalf("multipart log not saved: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("multipart log = %q, want %q", got, content)
	}
	if st := multipartStatus(t, manifest, name); st.Status != fileStatusOK || st.Size != int64(len(content)) {
		t.Fatalf("multipart status = %+v, want ok with %d bytes", st, len(content))
	}
}

func TestFetcherRecordsMultipartLogMissingForDistributedStep(t *testing.T) {
	for _, nodeSource := range []string{"event.loops.node-001.json", "operation.lifecycle.node-001.csv", "nic.set.node-012.json"} {
		t.Run(nodeSource, func(t *testing.T) {
			step := "mt-001-20261116.120000.000-create"
			var calls int32
			srv := multipartFetchServer(t, step, []byte("Phase\nINIT\n"), true, []string{"event.loops.node-000.json", nodeSource}, &calls)
			defer srv.Close()

			out := t.TempDir()
			manifest, err := NewFetcher(srv.URL, out).FetchArtifactsForSteps(context.Background(), []string{step})
			if err != nil {
				t.Fatal(err)
			}
			name := step + "." + constants.ResultsArtifactSuffixMultipart
			if st := multipartStatus(t, manifest, name); st.Status != fileStatusMissing || st.Error != "" {
				t.Fatalf("multipart status = %+v, want missing without error", st)
			}
			if _, statErr := os.Stat(filepath.Join(out, name)); !os.IsNotExist(statErr) {
				t.Fatalf("distributed step saved a partial multipart log: %v", statErr)
			}
			if n := atomic.LoadInt32(&calls); n != 0 {
				t.Fatalf("multipart log requested %d times, want none", n)
			}
		})
	}
}

func TestFetcherRecordsMultipartLogMissingWhenNotListed(t *testing.T) {
	step := "mt-001-20261116.120000.000-read"
	var calls int32
	srv := multipartFetchServer(t, step, nil, false, nil, &calls)
	defer srv.Close()

	out := t.TempDir()
	manifest, err := NewFetcher(srv.URL, out).FetchArtifactsForSteps(context.Background(), []string{step})
	if err != nil {
		t.Fatal(err)
	}
	name := step + "." + constants.ResultsArtifactSuffixMultipart
	if st := multipartStatus(t, manifest, name); st.Status != fileStatusMissing || st.Error != "" {
		t.Fatalf("multipart status = %+v, want missing without error", st)
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Fatalf("multipart log requested %d times, want none", n)
	}
}

// TestDefaultArtifactLoggersExistInEngine checks every logger-name alias against Loggers.java, so a
// fetch row cannot ask for a logger no engine has. Aliases with a file extension name files that
// the step index lists by file name.
func TestDefaultArtifactLoggersExistInEngine(t *testing.T) {
	_, source, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(source),
		"../../../engine/core/spt-base/src/main/java/com/dell/spt/base/logging/Loggers.java"))
	if err != nil {
		t.Fatal(err)
	}
	prefixes := map[string]string{
		"BASE": "", "BASE_METRICS": "metrics.", "BASE_METRICS_THRESHOLD": "metrics.threshold.", "BASE_METRICS_STEADY": "metrics.steady.",
	}
	engine := map[string]bool{}
	for _, m := range regexp.MustCompile(`getLogger\((BASE\w*) \+ "([\w.]+)"\)`).FindAllStringSubmatch(string(raw), -1) {
		prefix, ok := prefixes[m[1]]
		if !ok {
			t.Fatalf("unknown logger base %s in Loggers.java", m[1])
		}
		engine[prefix+m[2]] = true
	}
	if !engine["Multipart"] || !engine["metrics.FileTotal"] {
		t.Fatalf("Loggers.java parse found too little: %v", engine)
	}
	for _, spec := range DefaultArtifacts {
		for _, alias := range spec.Loggers {
			if strings.HasSuffix(alias, ".csv") || strings.HasSuffix(alias, ".json") {
				continue
			}
			if !engine[alias] {
				t.Errorf("%s: logger %q is not in Loggers.java", spec.Suffix, alias)
			}
		}
	}
}

func TestDefaultArtifactsRegisterCompleteDeleteEvidence(t *testing.T) {
	want := map[string]string{
		"delete.metrics.total.csv":   "DeleteMetricsTotal",
		"delete.requests.csv":        "DeleteRequests",
		"delete.objects.csv":         "DeleteObjects",
		"delete.verification.csv":    "DeleteVerification",
		"items.csv":                  "DeleteResidual",
		"verify-input.csv":           "DeleteSelection",
		"verify-input.complete.json": "DeleteSelectionCompletion",
		"delete.complete.json":       "DeleteCompletion",
	}
	for suffix, logger := range want {
		found := false
		for _, spec := range DefaultArtifacts {
			if spec.Suffix != suffix {
				continue
			}
			for _, candidate := range spec.Loggers {
				found = found || candidate == logger
			}
		}
		if !found {
			t.Errorf("DELETE artifact %q is not registered with logger %q", suffix, logger)
		}
	}
}

func TestFetcherRetrievesOptionalSteadyTotalsFromEntryNode(t *testing.T) {
	const steadyLogger = "metrics.steady.FileTotal"
	registered := 0
	for _, spec := range DefaultArtifacts {
		if spec.Suffix == constants.ResultsArtifactSuffixMetricsSteady {
			registered++
			if spec.Required || len(spec.Loggers) != 1 || spec.Loggers[0] != steadyLogger {
				t.Fatalf("steady totals spec = %+v, want optional logger %q", spec, steadyLogger)
			}
		}
	}
	if registered != 1 {
		t.Fatalf("steady totals registered %d times, want once", registered)
	}

	const newStep, oldStep = "mt-001-20261024.120000.000-read", "mt-002-20261024.120000.000-delete"
	steady := "OpType,SteadyStatus\nREAD,valid\n"
	indexHandler := func(step string, steadyListed bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			items := []map[string]any{{"logger": "metrics.FileTotal", "size": 5}}
			if steadyListed {
				items = append(items, map[string]any{"logger": steadyLogger, "size": len(steady)})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": items})
		}
	}
	total := func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) }
	// An engine before 5.17 does not list the steady logger in its step index.
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + newStep + "/index.json":        indexHandler(newStep, true),
		"/logs/" + newStep + "/metrics.FileTotal": total,
		"/logs/" + newStep + "/" + steadyLogger:   func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(steady)) },
		"/logs/" + oldStep + "/index.json":        indexHandler(oldStep, false),
		"/logs/" + oldStep + "/metrics.FileTotal": total,
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	man, err := f.FetchArtifactsForSteps(context.Background(), []string{newStep, oldStep})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	statusOf := func(sm StepManifest) FileStatus {
		for _, file := range sm.Files {
			if file.Name == sm.StepID+"."+constants.ResultsArtifactSuffixMetricsSteady {
				return file
			}
		}
		t.Fatalf("step %s has no steady totals entry: %+v", sm.StepID, sm.Files)
		return FileStatus{}
	}
	if got := statusOf(man.Steps[0]); got.Status != fileStatusOK || got.Size != int64(len(steady)) {
		t.Fatalf("new engine steady totals entry = %+v", got)
	}
	content, err := os.ReadFile(filepath.Join(out, newStep+"."+constants.ResultsArtifactSuffixMetricsSteady))
	if err != nil || string(content) != steady {
		t.Fatalf("steady totals content = %q, %v", content, err)
	}
	if got := statusOf(man.Steps[1]); got.Status != fileStatusMissing || got.Error != "" {
		t.Fatalf("old engine steady totals entry = %+v, want missing without error", got)
	}
}

func TestSuccessfulDeleteTotalsDoesNotSubstituteForRequiredGenericTotals(t *testing.T) {
	sm := StepManifest{StepID: "mt-001-delete", Files: []FileStatus{
		{Name: "mt-001-delete.delete.metrics.total.csv", Status: fileStatusOK},
		{Name: "mt-001-delete.metrics.total.csv", Status: fileStatusMissing},
	}}
	if hasSuccessfulGenericTotals(sm) {
		t.Fatal("DELETE totals v1 must not satisfy the required generic totals gate")
	}
	sm.Files[1].Status = fileStatusOK
	if !hasSuccessfulGenericTotals(sm) {
		t.Fatal("exact step-scoped generic totals should satisfy the gate")
	}
}

func TestDeleteNodeSourcesAreDiscoveredAsRecoveryEvidence(t *testing.T) {
	for _, name := range []string{
		"delete.metrics.total.node-000.csv",
		"delete.requests.node-001.csv",
		"delete.objects.node-002.csv",
		"items.node-003.csv",
	} {
		if !integrityNodeSourcePattern.MatchString(name) {
			t.Fatalf("DELETE node source %q was not dynamically discoverable", name)
		}
	}
}

func TestFetcher_DownloadsLargeArtifactsWithRanges(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	const pageSize = 1024 * 1024
	largeContent := bytes.Repeat([]byte("0123456789abcdef"), (2*pageSize+123)/16+1)
	largeContent = largeContent[:2*pageSize+123]
	var rangeCalls int32
	var plainItemsCalls int32

	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "items.csv", "href": "/logs/" + step + "/items.csv", "size": len(largeContent)},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/items.csv":         enginePagedArtifactHandler(largeContent, pageSize, &plainItemsCalls, &rangeCalls),
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"items.csv"}, Suffix: "items.csv", Required: false},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := f.FetchArtifactsForSteps(ctx, []string{step}); err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(out, step+".items.csv"))
	if err != nil {
		t.Fatalf("read items artifact: %v", err)
	}
	if !bytes.Equal(got, largeContent) {
		t.Fatalf("downloaded items length/content mismatch: got %d bytes, want %d", len(got), len(largeContent))
	}
	if atomic.LoadInt32(&rangeCalls) == 0 {
		t.Fatal("expected range requests for large artifact")
	}
	if atomic.LoadInt32(&plainItemsCalls) != 0 {
		t.Fatal("large artifact should not be fetched with a plain GET")
	}
}

func TestFetcher_DownloadsPageSizedArtifactWithRanges(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	const pageSize = 1024 * 1024
	content := bytes.Repeat([]byte("x"), pageSize)
	var rangeCalls int32
	var plainCalls int32
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "items.csv", "href": "/logs/" + step + "/items.csv", "size": len(content)},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/items.csv":         enginePagedArtifactHandler(content, pageSize, &plainCalls, &rangeCalls),
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"items.csv"}, Suffix: "items.csv", Required: false},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := f.FetchArtifactsForSteps(ctx, []string{step}); err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(out, step+".items.csv"))
	if err != nil {
		t.Fatalf("read items artifact: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("downloaded items length/content mismatch: got %d bytes, want %d", len(got), len(content))
	}
	if atomic.LoadInt32(&rangeCalls) == 0 || atomic.LoadInt32(&plainCalls) != 0 {
		t.Fatalf("rangeCalls=%d plainCalls=%d, want ranged only", rangeCalls, plainCalls)
	}
}

func TestFetcher_UsesHeadSizeWhenIndexOmitsSize(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	const pageSize = 1024 * 1024
	content := bytes.Repeat([]byte("abcdef"), (pageSize+100)/6+1)
	content = content[:pageSize+100]
	var rangeCalls int32
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "items.csv", "href": "/logs/" + step + "/items.csv"},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/items.csv":         enginePagedArtifactHandler(content, pageSize, nil, &rangeCalls),
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"items.csv"}, Suffix: "items.csv", Required: false},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := f.FetchArtifactsForSteps(ctx, []string{step}); err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(out, step+".items.csv"))
	if err != nil {
		t.Fatalf("read items artifact: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("downloaded items length/content mismatch: got %d bytes, want %d", len(got), len(content))
	}
	if atomic.LoadInt32(&rangeCalls) == 0 {
		t.Fatal("expected range requests after resolving size with HEAD")
	}
}

func TestFetcher_SmallArtifactCanGrowAfterIndex(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 4},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Messages":          func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msgs\n")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"Messages"}, Suffix: "messages.log", Required: true},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	var messagesStatus *FileStatus
	for i := range man.Steps[0].Files {
		if man.Steps[0].Files[i].Name == step+".messages.log" {
			messagesStatus = &man.Steps[0].Files[i]
			break
		}
	}
	if messagesStatus == nil {
		t.Fatal("messages status not recorded")
	}
	if messagesStatus.Status != "ok" || messagesStatus.Size != 5 {
		t.Fatalf("messages status = %#v, want ok with fetched size 5", messagesStatus)
	}
}

func TestFetcher_SmallArtifactSizeMismatchMarksError(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "items.csv", "href": "/logs/" + step + "/items.csv", "size": 7},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/items.csv":         func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("short!")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"items.csv"}, Suffix: "items.csv", Required: false},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	var itemStatus *FileStatus
	for i := range man.Steps[0].Files {
		if man.Steps[0].Files[i].Name == step+".items.csv" {
			itemStatus = &man.Steps[0].Files[i]
			break
		}
	}
	if itemStatus == nil {
		t.Fatal("items.csv status not recorded")
	}
	if itemStatus.Status != "error" || !strings.Contains(itemStatus.Error, "downloaded size 6 is smaller than index size 7") {
		t.Fatalf("items.csv status = %#v, want short-read error", itemStatus)
	}
}

func TestFetcher_LargeArtifactRangeFailureMarksError(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	const pageSize = 1024 * 1024
	largeSize := int64(pageSize + 10)
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "items.csv", "href": "/logs/" + step + "/items.csv", "size": largeSize},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/items.csv": func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Range") == "bytes=0-1048575" {
				_, _ = w.Write(bytes.Repeat([]byte("a"), pageSize))
				return
			}
			http.Error(w, "chunk failed", http.StatusInternalServerError)
		},
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Retries = 1
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"items.csv"}, Suffix: "items.csv", Required: false},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error = %v", err)
	}
	var itemStatus *FileStatus
	for i := range man.Steps[0].Files {
		if man.Steps[0].Files[i].Name == step+".items.csv" {
			itemStatus = &man.Steps[0].Files[i]
			break
		}
	}
	if itemStatus == nil {
		t.Fatal("items.csv status not recorded")
	}
	if itemStatus.Status != "error" || !strings.Contains(itemStatus.Error, "chunk failed") {
		t.Fatalf("items.csv status = %#v, want error containing chunk failure", itemStatus)
	}
	if _, err := os.Stat(filepath.Join(out, step+".items.csv")); !os.IsNotExist(err) {
		t.Fatalf("partial items artifact should not exist, stat err = %v", err)
	}
}

func TestFetcher_MissingOptionalFiles(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	// Provide only required files; optional will 404
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3},
					{"logger": "Cli", "href": "/logs/" + step + "/Cli", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 4},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": 4},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cfg")) },
		"/logs/" + step + "/Cli":               func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cli")) },
		"/logs/" + step + "/Messages":          func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msgs")) },
		"/logs/" + step + "/Errors":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("errs")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	// Required files present
	for _, name := range []string{
		".metrics.total.csv", ".config.yaml", ".cli.args.log", ".messages.log", ".errors.log",
	} {
		if _, statErr := os.Stat(filepath.Join(out, step+name)); statErr != nil {
			t.Fatalf("required file missing: %s: %v", step+name, statErr)
		}
	}

	// Manifest should mark missing optional with status missing
	b, _ := os.ReadFile(filepath.Join(out, "index.json"))
	if strings.Count(string(b), "\"status\": \"missing\"") == 0 {
		t.Fatalf("expected some missing statuses for optional files in manifest: %s", string(b))
	}
	_ = man
}

func TestFetcher_SanitizesConfigArtifact(t *testing.T) {
	step := "replay-001-20260606.000000.000-create"
	configArtifact := []byte(`storage:
  auth:
    uid: LOCALACCESSKEY
    secret: LOCALSECRETKEY
  driver:
    type: s3
aws:
  accessKeyId: AWSACCESSKEY
  secretAccessKey: AWSSECRETKEY
`)
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": len(configArtifact)},
					{"logger": "Cli", "href": "/logs/" + step + "/Cli", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 4},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": 4},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config": func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(configArtifact)
		},
		"/logs/" + step + "/Cli":      func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cli")) },
		"/logs/" + step + "/Messages": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msgs")) },
		"/logs/" + step + "/Errors":   func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("errs")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := f.FetchArtifactsForSteps(ctx, []string{step}); err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(out, step+".config.yaml"))
	if err != nil {
		t.Fatalf("read sanitized config: %v", err)
	}
	got := string(data)
	for _, leaked := range []string{"LOCALACCESSKEY", "LOCALSECRETKEY", "AWSACCESSKEY", "AWSSECRETKEY"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("sanitized config leaked %q:\n%s", leaked, got)
		}
	}
	if strings.Count(got, "***") < 4 {
		t.Fatalf("sanitized config did not mask expected fields:\n%s", got)
	}
}

// A weighted step's Config, in the shape the engine writes it (the base config, then one document
// per sub-load), is saved with every document masked (weighted-config-fetch-first-document 01).
func TestFetcher_KeepsEveryConfigDocument(t *testing.T) {
	step := "replay-001-20261121.100000.000-weighted"
	configArtifact := []byte(`---
storage:
  auth:
    uid: BASEUID
    secret: BASESECRET
load:
  step:
    id: "` + step + `"
---
storage:
  auth:
    uid: SUB1UID
    secret: SUB1SECRET
load:
  op:
    weight: 50
    limit:
      count: 100
item:
  output:
    path: "/bkt/wl"
---
storage:
  auth:
    uid: SUB2UID
    secret: SUB2SECRET
load:
  op:
    type: "read"
    weight: 50
item:
  input:
    file: "items.csv"
`)
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": len(configArtifact)},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(configArtifact) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	configName := step + "." + constants.ResultsArtifactSuffixConfig
	data, err := os.ReadFile(filepath.Join(out, configName))
	if err != nil {
		t.Fatalf("read sanitized config: %v", err)
	}
	got := string(data)
	for _, leaked := range []string{"BASEUID", "BASESECRET", "SUB1UID", "SUB1SECRET", "SUB2UID", "SUB2SECRET"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("sanitized config leaked %q:\n%s", leaked, got)
		}
	}
	if n := strings.Count(got, "\n---\n"); n != 2 {
		t.Fatalf("sanitized config has %d document separators, want 2 (3 documents):\n%s", n, got)
	}
	for _, want := range []string{"weight: 50", "count: 100", `path: "/bkt/wl"`, `type: "read"`, `file: "items.csv"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("sanitized config lost %q:\n%s", want, got)
		}
	}
	if n := strings.Count(got, "***"); n != 6 {
		t.Fatalf("sanitized config masked %d values, want 6:\n%s", n, got)
	}

	// index.json, written to disk and returned, records the size of the whole masked file.
	manifestData, err := os.ReadFile(filepath.Join(out, constants.ResultsManifestFileName))
	if err != nil {
		t.Fatalf("read index.json: %v", err)
	}
	var persisted Manifest
	if err := json.Unmarshal(manifestData, &persisted); err != nil {
		t.Fatalf("parse index.json: %v", err)
	}
	for name, m := range map[string]*Manifest{"returned": man, "index.json": &persisted} {
		var size int64 = -1
		for _, sm := range m.Steps {
			for _, file := range sm.Files {
				if file.Name == configName {
					size = file.Size
				}
			}
		}
		if size != int64(len(data)) {
			t.Fatalf("%s manifest config size = %d, want the file's %d", name, size, len(data))
		}
	}
}

func TestFetcher_RetryOnServerError(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	var count int32
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3},
					{"logger": "Cli", "href": "/logs/" + step + "/Cli", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 4},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": 4},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) {
			c := atomic.AddInt32(&count, 1)
			if c < 3 {
				http.Error(w, "temporary", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte("total"))
		},
		// other required files OK
		"/logs/" + step + "/Config":   func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cfg")) },
		"/logs/" + step + "/Cli":      func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cli")) },
		"/logs/" + step + "/Messages": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msgs")) },
		"/logs/" + step + "/Errors":   func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("errs")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {} // avoid waiting between retries
	f.Retries = 5

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	// Verify the retried file exists
	if _, err := os.Stat(filepath.Join(out, step+".metrics.total.csv")); err != nil {
		t.Fatalf("metrics.total.csv not saved after retries: %v", err)
	}

	// Manifest JSON decodes
	data, err := os.ReadFile(filepath.Join(out, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsed Manifest
	if json.Unmarshal(data, &parsed) != nil {
		t.Fatalf("manifest not valid JSON: %s", string(data))
	}
	_ = man
}

func TestFetcher_IndexRetrySucceeds(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	var indexCalls int32
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			n := atomic.AddInt32(&indexCalls, 1)
			if n < 3 {
				// Return empty items array for first two attempts
				_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": []map[string]any{}})
				return
			}
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3},
					{"logger": "Cli", "href": "/logs/" + step + "/Cli", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 4},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": 4},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cfg")) },
		"/logs/" + step + "/Cli":               func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cli")) },
		"/logs/" + step + "/Messages":          func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msgs")) },
		"/logs/" + step + "/Errors":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("errs")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Retries = 5

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, step+".metrics.total.csv")); err != nil {
		t.Fatalf("metrics.total.csv not found after index retry: %v", err)
	}
	if atomic.LoadInt32(&indexCalls) < 3 {
		t.Fatalf("expected at least 3 index calls for retry, got %d", atomic.LoadInt32(&indexCalls))
	}
	_ = man
}

func TestFetcher_IndexRetryExhausted(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			// Always return empty items
			_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": []map[string]any{}})
		},
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.Retries = 3

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err == nil {
		t.Fatal("expected error when all retries exhausted with empty index, got nil")
	}
	// Manifest should still be returned with missing files
	if man == nil {
		t.Fatal("expected non-nil manifest even on error")
	}
}

func TestFetcher_UsesIndexJsonForDiscovery(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	// Provide index.json listing required artifacts; serve those endpoints; omit optionals
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5, "modified": time.Now().UTC().Format(time.RFC1123), "content_type": "text/csv"},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3, "modified": time.Now().UTC().Format(time.RFC1123), "content_type": "text/yaml"},
					{"logger": "Cli", "href": "/logs/" + step + "/Cli", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 3},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": 3},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cfg")) },
		"/logs/" + step + "/Cli":               func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("cli")) },
		"/logs/" + step + "/Messages":          func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msg")) },
		"/logs/" + step + "/Errors":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("err")) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}
	// All required files present
	for _, name := range []string{
		".metrics.total.csv", ".config.yaml", ".cli.args.log", ".messages.log", ".errors.log",
	} {
		if _, statErr := os.Stat(filepath.Join(out, step+name)); statErr != nil {
			t.Fatalf("required file missing via index.json path: %s: %v", step+name, statErr)
		}
	}
	_ = man
}

func TestNormalizeResultXML_BrokenHeaderFooterFirst(t *testing.T) {
	// Reproduces the real bug: log4j2 writes <result>\n</result>\n before the entries.
	input := "<result>\n</result>\n" +
		`<result id="step-1" operation="READ" tps="100" />` + "\n" +
		`<result id="step-1" operation="CREATE" tps="50" />` + "\n"
	want := "<result>\n" +
		`<result id="step-1" operation="READ" tps="100" />` + "\n" +
		`<result id="step-1" operation="CREATE" tps="50" />` + "\n" +
		"</result>\n"

	f := filepath.Join(t.TempDir(), "result.xml")
	if err := os.WriteFile(f, []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
	size := normalizeResultXML(f, "result")
	got, _ := os.ReadFile(f)
	if string(got) != want {
		t.Fatalf("normalizeResultXML mismatch:\ngot:  %q\nwant: %q", string(got), want)
	}
	if size != int64(len(want)) {
		t.Fatalf("size mismatch: got %d, want %d", size, len(want))
	}
}

func TestNormalizeResultXML_AlreadyCorrect(t *testing.T) {
	// Content that's already properly wrapped (e.g. from a future fixed engine).
	input := "<result>\n" +
		`<result id="step-1" operation="READ" tps="100" />` + "\n" +
		"</result>\n"
	want := input

	f := filepath.Join(t.TempDir(), "result.xml")
	if err := os.WriteFile(f, []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
	normalizeResultXML(f, "result")
	got, _ := os.ReadFile(f)
	if string(got) != want {
		t.Fatalf("normalizeResultXML changed correct input:\ngot:  %q\nwant: %q", string(got), want)
	}
}

func TestNormalizeResultXML_RawEntriesNoWrapper(t *testing.T) {
	// New engine: no header/footer at all, just bare entries.
	input := `<result id="step-1" operation="READ" tps="100" />` + "\n" +
		`<result id="step-1" operation="CREATE" tps="50" />` + "\n"
	want := "<result>\n" +
		`<result id="step-1" operation="READ" tps="100" />` + "\n" +
		`<result id="step-1" operation="CREATE" tps="50" />` + "\n" +
		"</result>\n"

	f := filepath.Join(t.TempDir(), "result.xml")
	if err := os.WriteFile(f, []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
	normalizeResultXML(f, "result")
	got, _ := os.ReadFile(f)
	if string(got) != want {
		t.Fatalf("normalizeResultXML mismatch:\ngot:  %q\nwant: %q", string(got), want)
	}
}

func TestNormalizeResultXML_ThresholdRootTag(t *testing.T) {
	input := "<result-with-threshold>\n</result-with-threshold>\n" +
		`<result id="step-1" operation="READ" />` + "\n"
	want := "<result-with-threshold>\n" +
		`<result id="step-1" operation="READ" />` + "\n" +
		"</result-with-threshold>\n"

	f := filepath.Join(t.TempDir(), "result-threshold.xml")
	if err := os.WriteFile(f, []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
	normalizeResultXML(f, "result-with-threshold")
	got, _ := os.ReadFile(f)
	if string(got) != want {
		t.Fatalf("normalizeResultXML mismatch:\ngot:  %q\nwant: %q", string(got), want)
	}
}

func TestNormalizeResultXML_SingleEntry(t *testing.T) {
	// Single-op step: one entry, no wrapper from engine.
	input := `<result id="step-1" operation="READ" tps="100" />` + "\n"
	want := "<result>\n" +
		`<result id="step-1" operation="READ" tps="100" />` + "\n" +
		"</result>\n"

	f := filepath.Join(t.TempDir(), "result.xml")
	if err := os.WriteFile(f, []byte(input), 0o644); err != nil {
		t.Fatal(err)
	}
	normalizeResultXML(f, "result")
	got, _ := os.ReadFile(f)
	if string(got) != want {
		t.Fatalf("normalizeResultXML mismatch:\ngot:  %q\nwant: %q", string(got), want)
	}
}

func TestNormalizeResultXML_EmptyFile(t *testing.T) {
	f := filepath.Join(t.TempDir(), "result.xml")
	if err := os.WriteFile(f, []byte(""), 0o644); err != nil {
		t.Fatal(err)
	}
	normalizeResultXML(f, "result")
	got, _ := os.ReadFile(f)
	want := "<result>\n</result>\n"
	if string(got) != want {
		t.Fatalf("normalizeResultXML empty mismatch:\ngot:  %q\nwant: %q", string(got), want)
	}
}

func TestFetcherPreservesDiscoveredIntegrityNodeSources(t *testing.T) {
	step := "mt-002-test-verify"
	sourceName := "integrity.failures.node-001.csv"
	content := []byte("header\r\nrow\r\n")
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{
				{"logger": "metrics.FileTotal", "size": 5},
				{"logger": sourceName, "size": len(content), "content_type": "text/csv"},
			}})
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/" + sourceName:     func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(content) },
	})
	defer srv.Close()

	out := t.TempDir()
	fetcher := NewFetcher(srv.URL, out)
	fetcher.Artifacts = []ArtifactSpec{{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true}}
	manifest, err := fetcher.FetchArtifactsForSteps(context.Background(), []string{step})
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(out, step+"."+sourceName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("node source content = %q, want %q", got, content)
	}
	found := false
	for _, status := range manifest.Steps[0].Files {
		found = found || status.Name == step+"."+sourceName && status.Status == "ok"
	}
	if !found {
		t.Fatal("node source status was not recorded")
	}
}

func TestFetcherReplacesStepEvidenceWithoutErasingIndependentIndexFields(t *testing.T) {
	step := "mt-002-test-read"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{
				{"logger": "metrics.FileTotal", "size": 5},
			}})
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("total"))
		},
	})
	defer srv.Close()

	out := t.TempDir()
	prior := Manifest{
		Steps: []StepManifest{{StepID: "obsolete-step"}},
		RunFiles: []FileStatus{
			{Name: "engine.info.json", Size: 701, Status: fileStatusOK, ContentType: "application/json"},
			{Name: "trace.log", Size: 19, Status: fileStatusOK, ContentType: "text/plain"},
		},
		Integrity: &IntegritySummary{Complete: true, SelectionSourceCount: 41, VerifiedCount: 41},
	}
	priorData, err := json.Marshal(prior)
	if err != nil {
		t.Fatal(err)
	}
	var priorMembers map[string]json.RawMessage
	if err := json.Unmarshal(priorData, &priorMembers); err != nil {
		t.Fatal(err)
	}
	priorMembers["futureEvidence"] = json.RawMessage(`{"owner":"independent","generation":2}`)
	priorData, err = json.Marshal(priorMembers)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, constants.ResultsManifestFileName), priorData, 0o644); err != nil {
		t.Fatal(err)
	}

	fetcher := NewFetcher(srv.URL, out)
	fetcher.Artifacts = []ArtifactSpec{{
		Loggers: []string{"metrics.FileTotal"}, Suffix: constants.ResultsArtifactSuffixMetricsTotal, Required: true,
	}}
	manifest, err := fetcher.FetchArtifactsForSteps(context.Background(), []string{step})
	if err != nil {
		t.Fatal(err)
	}

	if len(manifest.Steps) != 1 || manifest.Steps[0].StepID != step {
		t.Fatalf("step evidence = %+v, want only current step %q", manifest.Steps, step)
	}
	if len(manifest.RunFiles) != 2 || manifest.RunFiles[0] != prior.RunFiles[0] || manifest.RunFiles[1] != prior.RunFiles[1] {
		t.Fatalf("run files = %+v, want preserved %+v", manifest.RunFiles, prior.RunFiles)
	}
	if manifest.Integrity == nil || !manifest.Integrity.Complete ||
		manifest.Integrity.SelectionSourceCount != 41 || manifest.Integrity.VerifiedCount != 41 {
		t.Fatalf("integrity = %+v, want preserved %+v", manifest.Integrity, prior.Integrity)
	}

	persistedData, err := os.ReadFile(filepath.Join(out, constants.ResultsManifestFileName))
	if err != nil {
		t.Fatal(err)
	}
	var persisted Manifest
	if err := json.Unmarshal(persistedData, &persisted); err != nil {
		t.Fatal(err)
	}
	if len(persisted.RunFiles) != 2 || persisted.Integrity == nil || persisted.Integrity.VerifiedCount != 41 {
		t.Fatalf("persisted independent fields = runFiles %+v, integrity %+v", persisted.RunFiles, persisted.Integrity)
	}
	var persistedMembers map[string]json.RawMessage
	if err := json.Unmarshal(persistedData, &persistedMembers); err != nil {
		t.Fatal(err)
	}
	var futureEvidence struct {
		Owner      string `json:"owner"`
		Generation int    `json:"generation"`
	}
	if err := json.Unmarshal(persistedMembers["futureEvidence"], &futureEvidence); err != nil {
		t.Fatalf("additive independently owned field was not preserved: %v", err)
	}
	if futureEvidence.Owner != "independent" || futureEvidence.Generation != 2 {
		t.Fatalf("additive independently owned field changed: %+v", futureEvidence)
	}
}

func TestFetcherReplacesCorruptIndexWithFreshStepEvidence(t *testing.T) {
	const step = "mt-002-test-read"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{
				{"logger": "metrics.FileTotal", "size": 5},
			}})
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("total"))
		},
	})
	defer srv.Close()

	out := t.TempDir()
	indexPath := filepath.Join(out, constants.ResultsManifestFileName)
	const corruptContents = "not-json-sensitive-marker"
	if err := os.WriteFile(indexPath, []byte(corruptContents), 0o644); err != nil {
		t.Fatal(err)
	}

	previousLogger := logging.GetLogger()
	var warning bytes.Buffer
	logging.SetLogger(slog.New(slog.NewTextHandler(&warning, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { logging.SetLogger(previousLogger) })

	fetcher := NewFetcher(srv.URL, out)
	fetcher.Artifacts = []ArtifactSpec{{
		Loggers: []string{"metrics.FileTotal"}, Suffix: constants.ResultsArtifactSuffixMetricsTotal, Required: true,
	}}
	manifest, err := fetcher.FetchArtifactsForSteps(context.Background(), []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps should replace a corrupt index: %v", err)
	}
	if manifest == nil || len(manifest.Steps) != 1 || manifest.Steps[0].StepID != step {
		t.Fatalf("manifest = %+v, want fresh step evidence for %q", manifest, step)
	}
	if len(manifest.Steps[0].Files) != 1 || manifest.Steps[0].Files[0].Status != fileStatusOK {
		t.Fatalf("fetched files = %+v, want one successful metrics artifact", manifest.Steps[0].Files)
	}

	persistedData, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	var persisted Manifest
	if err := json.Unmarshal(persistedData, &persisted); err != nil {
		t.Fatalf("replacement index is invalid: %v", err)
	}
	if len(persisted.Steps) != 1 || persisted.Steps[0].StepID != step {
		t.Fatalf("persisted steps = %+v, want only %q", persisted.Steps, step)
	}

	warningText := warning.String()
	if strings.Count(warningText, "replacing corrupt results index") != 1 {
		t.Fatalf("warning = %q, want exactly one replacement warning", warningText)
	}
	if strings.Contains(warningText, corruptContents) {
		t.Fatalf("warning exposed corrupt index contents: %q", warningText)
	}
}

// dropConnection ends the request without an answer, as an engine whose container was removed does.
func dropConnection(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("response writer cannot hijack")
			return
		}
		conn, _, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_ = conn.Close()
	}
}

func stepIndexHandler(step string, items ...map[string]any) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if items == nil {
			items = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"step_id": step, "items": items})
	}
}

func lostEngineFetcher(url, out string) *Fetcher {
	f := NewFetcher(url, out)
	f.Sleeper = func(time.Duration) {}
	f.Artifacts = []ArtifactSpec{
		{Loggers: []string{"metrics.FileTotal"}, Suffix: "metrics.total.csv", Required: true},
		{Loggers: []string{"Config"}, Suffix: "config.yaml", Required: true},
		{Loggers: []string{"items.csv"}, Suffix: "items.csv", Required: false},
	}
	return f
}

func wantTransportError(t *testing.T, err error, step, artifact string) {
	t.Helper()
	var transportErr *FetchTransportError
	if !errors.As(err, &transportErr) || !IsFetchTransportError(err) {
		t.Fatalf("err = %v, want a FetchTransportError", err)
	}
	if transportErr.StepID != step || transportErr.Artifact != artifact {
		t.Fatalf("transport error = %+v, want step %s artifact %s", transportErr, step, artifact)
	}
}

func wantTotalsKept(t *testing.T, err error) {
	t.Helper()
	if errors.Is(err, ErrNoStepTotals) {
		t.Fatalf("err = %v: a step has totals", err)
	}
}

// The engine is lost after the first step's files: a healthy engine answers every step's index, so
// the failed index of the second step means the results are incomplete, although a step has totals.
func TestFetcher_EngineLostBeforeASecondStepIndexIsATransportError(t *testing.T) {
	step1 := "mt-001-20250101.000000.000-seed"
	step2 := "mt-002-20250101.000000.000-read"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step1 + "/index.json":        stepIndexHandler(step1, map[string]any{"logger": "metrics.FileTotal", "size": 5}),
		"/logs/" + step1 + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step2 + "/index.json":        dropConnection(t),
	})
	defer srv.Close()
	out := t.TempDir()
	man, err := lostEngineFetcher(srv.URL, out).FetchArtifactsForSteps(context.Background(), []string{step1, step2})
	wantTransportError(t, err, step2, "index.json")
	wantTotalsKept(t, err)
	if man == nil || len(man.Steps) != 2 {
		t.Fatalf("manifest = %+v, want both steps recorded", man)
	}
	if _, statErr := os.Stat(filepath.Join(out, constants.ResultsManifestFileName)); statErr != nil {
		t.Fatalf("manifest not written: %v", statErr)
	}
}

// The engine refuses connections once it is gone; the step index request fails the same way.
func TestFetcher_EngineRefusingConnectionsIsATransportError(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	_, err := lostEngineFetcher(url, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step})
	wantTransportError(t, err, step, "index.json")
	if !errors.Is(err, ErrNoStepTotals) {
		t.Fatalf("err = %v, want the no-totals error too", err)
	}
}

func TestFetcher_HealthyEmptySecondStepSucceeds(t *testing.T) {
	step1 := "mt-001-20250101.000000.000-create"
	step2 := "pipeline_20250101.000000.000"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step1 + "/index.json":        stepIndexHandler(step1, map[string]any{"logger": "metrics.FileTotal", "size": 5}),
		"/logs/" + step1 + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step2 + "/index.json":        stepIndexHandler(step2),
	})
	defer srv.Close()
	if _, err := lostEngineFetcher(srv.URL, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step1, step2}); err != nil {
		t.Fatalf("err = %v", err)
	}
}

// The incident's mid-fetch case: metrics.total.csv landed, then the engine went away before the
// optional items.csv.
func TestFetcher_OptionalItemsRefusedMidFetchIsATransportError(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": stepIndexHandler(step,
			map[string]any{"logger": "metrics.FileTotal", "size": 5},
			map[string]any{"logger": "items.csv", "size": 100}),
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/items.csv":         dropConnection(t),
	})
	defer srv.Close()
	f := lostEngineFetcher(srv.URL, t.TempDir())
	man, err := f.FetchArtifactsForSteps(context.Background(), []string{step})
	wantTransportError(t, err, step, step+".items.csv")
	wantTotalsKept(t, err)
	if !hasSuccessfulGenericTotals(man.Steps[0]) {
		t.Fatalf("totals not kept: %+v", man.Steps[0].Files)
	}
}

// A per-node source is optional too: an HTTP error stays in the manifest, a connection loss does not.
func TestFetcher_NodeSourceFailsOnlyOnAConnectionLoss(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	source := "operation.lifecycle.node-000.csv"
	for _, tc := range []struct {
		name    string
		handler func(*testing.T) http.HandlerFunc
		wantErr bool
	}{
		{name: "HTTP 500", handler: func(*testing.T) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "boom", http.StatusInternalServerError) }
		}},
		{name: "connection loss", handler: dropConnection, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, map[string]http.HandlerFunc{
				"/logs/" + step + "/index.json": stepIndexHandler(step,
					map[string]any{"logger": "metrics.FileTotal", "size": 5},
					map[string]any{"logger": source, "size": 10}),
				"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
				"/logs/" + step + "/" + source:         tc.handler(t),
			})
			defer srv.Close()
			f := lostEngineFetcher(srv.URL, t.TempDir())
			f.Retries = 1
			_, err := f.FetchArtifactsForSteps(context.Background(), []string{step})
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			wantTransportError(t, err, step, step+"."+source)
			wantTotalsKept(t, err)
		})
	}
}

// A required artifact the engine fails to serve, other than with 404, leaves the results
// incomplete; a 404 means the engine does not have it and stays in the manifest only.
func TestFetcher_RequiredArtifactFailsOnAnythingBut404(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	for _, tc := range []struct {
		name    string
		status  int
		wantErr bool
	}{
		{name: "404", status: http.StatusNotFound},
		{name: "500", status: http.StatusInternalServerError, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, map[string]http.HandlerFunc{
				"/logs/" + step + "/index.json": stepIndexHandler(step,
					map[string]any{"logger": "metrics.FileTotal", "size": 5},
					map[string]any{"logger": "Config", "size": 3}),
				"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) },
				"/logs/" + step + "/Config":            func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "x", tc.status) },
			})
			defer srv.Close()
			f := lostEngineFetcher(srv.URL, t.TempDir())
			f.Retries = 1
			_, err := f.FetchArtifactsForSteps(context.Background(), []string{step})
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			wantTransportError(t, err, step, step+".config.yaml")
			wantTotalsKept(t, err)
		})
	}
}

// suppressedStepConfig is a step config.yaml with the metrics summary off, beside a secret the
// fetch masks: the persist key must survive the masking.
func suppressedStepConfig(persist string) string {
	config := "storage:\n  auth:\n    uid: LOCALACCESSKEY\n    secret: LOCALSECRETKEY\n"
	if persist != "" {
		config += "output:\n  metrics:\n    summary:\n      persist: " + persist + "\n"
	}
	return config
}

// suppressedStepHandlers serve a step whose metrics.total.csv 404s and whose Config is config;
// configStatus other than 200 fails the Config download with that status.
func suppressedStepHandlers(step, config string, configStatus int) map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": stepIndexHandler(step,
			map[string]any{"logger": "metrics.FileTotal", "size": 5},
			map[string]any{"logger": "Config", "size": len(config)}),
		"/logs/" + step + "/metrics.FileTotal": http.NotFound,
		"/logs/" + step + "/Config": func(w http.ResponseWriter, _ *http.Request) {
			if configStatus != http.StatusOK {
				http.Error(w, "x", configStatus)
				return
			}
			_, _ = w.Write([]byte(config))
		},
	}
}

// A step with output.metrics.summary.persist: false writes no metrics.total.csv by design, so a
// healthy run of it has its totals accounted for; without the key, or with it true, it does not
// (summary-persist-false-exits-1 01).
func TestFetcher_SummaryPersistFalseAccountsForMissingTotals(t *testing.T) {
	step := "mt-001-20250101.000000.000-create"
	for _, tc := range []struct {
		name         string
		persist      string
		configStatus int
		wantNoTotals bool
	}{
		{name: "persist false", persist: "false", configStatus: http.StatusOK},
		{name: "no persist key", configStatus: http.StatusOK, wantNoTotals: true},
		{name: "persist true", persist: "true", configStatus: http.StatusOK, wantNoTotals: true},
		{name: "persist false but config.yaml 404s", persist: "false", configStatus: http.StatusNotFound, wantNoTotals: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(t, suppressedStepHandlers(step, suppressedStepConfig(tc.persist), tc.configStatus))
			defer srv.Close()
			out := t.TempDir()
			f := lostEngineFetcher(srv.URL, out)
			f.Retries = 1
			_, err := f.FetchArtifactsForSteps(context.Background(), []string{step})
			if !tc.wantNoTotals {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				saved, readErr := os.ReadFile(filepath.Join(out, step+".config.yaml"))
				if readErr != nil {
					t.Fatal(readErr)
				}
				if strings.Contains(string(saved), "LOCALSECRETKEY") || !SummaryPersistDisabled(saved) {
					t.Fatalf("saved config.yaml must be masked and keep persist: false:\n%s", saved)
				}
				return
			}
			if !errors.Is(err, ErrNoStepTotals) || IsFetchTransportError(err) {
				t.Fatalf("err = %v, want only ErrNoStepTotals", err)
			}
		})
	}
}

// One suppressing step and one step with totals: the run is accounted for.
func TestFetcher_SuppressingStepBesideAStepWithTotalsSucceeds(t *testing.T) {
	step1 := "mt-001-20250101.000000.000-seed"
	step2 := "mt-002-20250101.000000.000-read"
	handlers := suppressedStepHandlers(step1, suppressedStepConfig("false"), http.StatusOK)
	handlers["/logs/"+step2+"/index.json"] = stepIndexHandler(step2, map[string]any{"logger": "metrics.FileTotal", "size": 5})
	handlers["/logs/"+step2+"/metrics.FileTotal"] = func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("total")) }
	srv := newTestServer(t, handlers)
	defer srv.Close()
	if _, err := lostEngineFetcher(srv.URL, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step1, step2}); err != nil {
		t.Fatalf("err = %v", err)
	}
}

// A suppressing step explains only its own missing totals: beside a step that writes totals but
// has none (a seeded read whose read step lost them), the run still has no step totals; when every
// step suppresses, it does not.
func TestFetcher_SuppressingStepExplainsOnlyItsOwnTotals(t *testing.T) {
	step1 := "mt-001-20250101.000000.000-seed"
	step2 := "mt-002-20250101.000000.000-read"
	handlers := suppressedStepHandlers(step1, suppressedStepConfig("false"), http.StatusOK)
	for path, h := range suppressedStepHandlers(step2, suppressedStepConfig(""), http.StatusOK) {
		handlers[path] = h
	}
	srv := newTestServer(t, handlers)
	defer srv.Close()
	_, err := lostEngineFetcher(srv.URL, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step1, step2})
	if !errors.Is(err, ErrNoStepTotals) || IsFetchTransportError(err) {
		t.Fatalf("err = %v, want only ErrNoStepTotals", err)
	}

	handlers = suppressedStepHandlers(step1, suppressedStepConfig("false"), http.StatusOK)
	for path, h := range suppressedStepHandlers(step2, suppressedStepConfig("false"), http.StatusOK) {
		handlers[path] = h
	}
	all := newTestServer(t, handlers)
	defer all.Close()
	if _, err := lostEngineFetcher(all.URL, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step1, step2}); err != nil {
		t.Fatalf("every step suppresses: err = %v, want nil", err)
	}
}

// A suppressing step does not hide a lost engine: a step whose index.json request fails is still a
// transport error and has no totals, beside the suppressing step or on its own.
func TestFetcher_SuppressingStepKeepsTheTransportError(t *testing.T) {
	step1 := "mt-001-20250101.000000.000-seed"
	step2 := "mt-002-20250101.000000.000-read"
	handlers := suppressedStepHandlers(step1, suppressedStepConfig("false"), http.StatusOK)
	handlers["/logs/"+step2+"/index.json"] = dropConnection(t)
	srv := newTestServer(t, handlers)
	defer srv.Close()
	_, err := lostEngineFetcher(srv.URL, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step1, step2})
	wantTransportError(t, err, step2, "index.json")
	if !errors.Is(err, ErrNoStepTotals) {
		t.Fatalf("err = %v, want the no-totals error too", err)
	}

	lost := newTestServer(t, map[string]http.HandlerFunc{"/logs/" + step1 + "/index.json": dropConnection(t)})
	defer lost.Close()
	_, err = lostEngineFetcher(lost.URL, t.TempDir()).FetchArtifactsForSteps(context.Background(), []string{step1})
	wantTransportError(t, err, step1, "index.json")
	if !errors.Is(err, ErrNoStepTotals) {
		t.Fatalf("err = %v, want the no-totals error too", err)
	}
}

func TestSummaryPersistDisabled(t *testing.T) {
	for _, tc := range []struct {
		content string
		want    bool
	}{
		{content: "output:\n  metrics:\n    summary:\n      persist: false\n", want: true},
		{content: "output:\n  metrics:\n    summary:\n      persist: true\n"},
		{content: "output:\n  metrics:\n    summary: {}\n"},
		{content: ""},
		{content: "output: [\n"},
		// A limit of an unexpected type elsewhere does not hide the suppression.
		{content: "load:\n  op:\n    limit:\n      count: [20]\noutput:\n  metrics:\n    summary:\n      persist: false\n", want: true},
	} {
		if got := SummaryPersistDisabled([]byte(tc.content)); got != tc.want {
			t.Errorf("SummaryPersistDisabled(%q) = %v, want %v", tc.content, got, tc.want)
		}
	}
}

// The run's known secret values are masked in a fetched errors.log, as whole tokens only, and the
// manifest records the masked size; other artifacts are saved as the engine wrote them.
func TestFetcher_MasksSecretValuesInErrorsLog(t *testing.T) {
	step := "write-001-20261207.000000.000-create"
	errorsLog := []byte("PUT failed: <Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>AKIDLOCAL</AWSAccessKeyId>\n" +
		"header Authorization=Bearer TOKEN123; key AKIDLOCAL2 kept; secret s3cr/t+key\n")
	messagesLog := []byte("using AKIDLOCAL\n")
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": len(messagesLog)},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": len(errorsLog)},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("a: b")) },
		"/logs/" + step + "/Messages":          func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(messagesLog) },
		"/logs/" + step + "/Errors":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(errorsLog) },
	})
	defer srv.Close()

	out := t.TempDir()
	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.SecretValues = []string{"AKIDLOCAL", "s3cr/t+key", "Bearer TOKEN123", "abc"}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(out, step+".errors.log"))
	if err != nil {
		t.Fatalf("read errors.log: %v", err)
	}
	want := "PUT failed: <Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>***</AWSAccessKeyId>\n" +
		"header Authorization=***; key AKIDLOCAL2 kept; secret ***\n"
	if string(data) != want {
		t.Fatalf("errors.log\nwant: %q\ngot:  %q", want, data)
	}
	if got, err := os.ReadFile(filepath.Join(out, step+".messages.log")); err != nil || !bytes.Equal(got, messagesLog) {
		t.Fatalf("messages.log = %q (%v), want it as fetched", got, err)
	}
	found := false
	for _, file := range man.Steps[0].Files {
		if file.Name != step+".errors.log" {
			continue
		}
		found = true
		if file.Status != fileStatusOK || file.Size != int64(len(want)) {
			t.Fatalf("errors.log manifest entry = %+v, want ok with size %d", file, len(want))
		}
	}
	if !found {
		t.Fatalf("manifest has no errors.log entry: %+v", man.Steps[0].Files)
	}
}

// When the errors.log rewrite cannot write the file, the file is removed and its manifest entry is an error.
func TestFetcher_RecordsErrorsLogRewriteFailure(t *testing.T) {
	step := "write-002-20261207.000000.000-create"
	errorsLog := []byte("header Authorization=Bearer TOKEN123\n")
	out := t.TempDir()
	srv := newTestServer(t, map[string]http.HandlerFunc{
		"/logs/" + step + "/index.json": func(w http.ResponseWriter, r *http.Request) {
			idx := map[string]any{
				"step_id": step,
				"items": []map[string]any{
					{"logger": "metrics.FileTotal", "href": "/logs/" + step + "/metrics.FileTotal", "size": 5},
					{"logger": "Config", "href": "/logs/" + step + "/Config", "size": 3},
					{"logger": "Messages", "href": "/logs/" + step + "/Messages", "size": 3},
					{"logger": "Errors", "href": "/logs/" + step + "/Errors", "size": len(errorsLog)},
				},
			}
			_ = json.NewEncoder(w).Encode(idx)
		},
		"/logs/" + step + "/metrics.FileTotal": func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("total")) },
		"/logs/" + step + "/Config":            func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("a: b")) },
		"/logs/" + step + "/Messages":          func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("msg")) },
		"/logs/" + step + "/Errors": func(w http.ResponseWriter, r *http.Request) {
			half := len(errorsLog) / 2
			_, _ = w.Write(errorsLog[:half])
			w.(http.Flusher).Flush()
			// Make the download's temp file read-only while it is still being written, so the
			// rewrite after the rename cannot open the artifact for writing.
			for range 500 {
				if matches, _ := filepath.Glob(filepath.Join(out, ".part-*")); len(matches) > 0 {
					_ = os.Chmod(matches[0], 0o400)
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			_, _ = w.Write(errorsLog[half:])
		},
	})
	defer srv.Close()

	f := NewFetcher(srv.URL, out)
	f.Sleeper = func(time.Duration) {}
	f.SecretValues = []string{"TOKEN123"}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	man, err := f.FetchArtifactsForSteps(ctx, []string{step})
	if err != nil {
		t.Fatalf("FetchArtifactsForSteps error: %v", err)
	}

	errorsName := step + ".errors.log"
	if _, err := os.Stat(filepath.Join(out, errorsName)); !os.IsNotExist(err) {
		t.Fatalf("errors.log stat = %v, want it removed", err)
	}
	for _, file := range man.Steps[0].Files {
		if file.Name != errorsName {
			continue
		}
		if file.Status != fileStatusError || !strings.Contains(file.Error, "write sanitized errors artifact") {
			t.Fatalf("errors.log entry = %+v, want an error status from the rewrite", file)
		}
		return
	}
	t.Fatalf("%s not recorded in manifest: %+v", errorsName, man.Steps[0].Files)
}

package tui

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
)

type tarEntry struct {
	name     string
	body     string
	typeflag byte
}

func tarArchive(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		typeflag := e.typeflag
		if typeflag == 0 {
			typeflag = tar.TypeReg
		}
		hdr := &tar.Header{Name: e.name, Mode: 0o600, Typeflag: typeflag}
		switch typeflag {
		case tar.TypeReg:
			hdr.Size = int64(len(e.body))
		case tar.TypeDir:
			hdr.Mode = 0o755
		case tar.TypeSymlink:
			hdr.Linkname = e.body
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.name, err)
		}
		if typeflag == tar.TypeReg {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	return buf.Bytes()
}

// isolateTempDir points os.TempDir at an empty directory and returns it, so a test can show it
// made no host folder there.
func isolateTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	return dir
}

func assertEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("%s holds %v, want nothing", dir, names)
	}
}

func TestStartContainerInNodeModeLogsInsideTheContainer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		resultsRoot string
	}{
		{name: "without results folder"},
		{name: "with results folder", resultsRoot: t.TempDir()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := isolateTempDir(t)
			f := &fakeDockerClient{}
			dm := &DockerManager{client: f, ctx: context.Background()}
			_ = NewTestOrchestrator(dm, constants.SptAPIPort, tc.resultsRoot)

			if _, err := dm.StartContainerInNodeMode("test-image", "10080", constants.BridgeNetworkMode, nil); err != nil {
				t.Fatalf("StartContainerInNodeMode() error = %v", err)
			}
			if len(f.createHostConfig.Binds) != 0 {
				t.Fatalf("host binds = %v, want none", f.createHostConfig.Binds)
			}
			if !containsString(f.createContainerConfig.Env, constants.EnvSptLogDir+"=/tmp/spt-node-home") {
				t.Fatalf("env = %v, want %s=/tmp/spt-node-home", f.createContainerConfig.Env, constants.EnvSptLogDir)
			}
			if f.copyToCalls != 0 {
				t.Fatalf("CopyToContainer calls = %d, want 0 without SPT_JAVA_OPTS", f.copyToCalls)
			}
			if err := dm.Cleanup(); err != nil {
				t.Fatalf("Cleanup() error = %v", err)
			}
			assertEmptyDir(t, tmp)
			if tc.resultsRoot != "" {
				assertEmptyDir(t, tc.resultsRoot)
			}
		})
	}
}

func TestNodeErrorLogTailReadsStepErrorLogsFromTheContainer(t *testing.T) {
	tests := []struct {
		name    string
		entries []tarEntry
		want    string
	}{
		{
			name: "one step",
			entries: []tarEntry{
				{name: "log/", typeflag: tar.TypeDir},
				{name: "log/none-1/", typeflag: tar.TypeDir},
				{name: "log/none-1/errors.log", body: "first\nsecond\n"},
			},
			want: "none-1/errors.log\nfirst\nsecond",
		},
		{
			name: "several steps sorted by step",
			entries: []tarEntry{
				{name: "log/step-b/errors.log", body: "b failed\n"},
				{name: "log/step-a/errors.log", body: "a failed\n"},
				{name: "log/step-c/errors.log", body: "\n"},
			},
			want: "step-a/errors.log\na failed\n\nstep-b/errors.log\nb failed",
		},
		{
			name: "only log/<step>/errors.log regular files count",
			entries: []tarEntry{
				{name: "log/errors.log", body: "top level\n"},
				{name: "log/step/sub/errors.log", body: "too deep\n"},
				{name: "log/step/messages.log", body: "not an error log\n"},
				{name: "log/../escape/errors.log", body: "traversal\n"},
				{name: "other/step/errors.log", body: "other root\n"},
				{name: "log/link/errors.log", body: "/etc/passwd", typeflag: tar.TypeSymlink},
				{name: "log/dir/errors.log/", typeflag: tar.TypeDir},
				{name: "./log/kept/errors.log", body: "kept\n"},
			},
			want: "kept/errors.log\nkept",
		},
		{
			name: "only the last lines",
			entries: []tarEntry{
				{name: "log/step/errors.log", body: "1\n2\n3\n4\n"},
			},
			want: "step/errors.log\n3\n4",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeDockerClient{copyFromBody: tarArchive(t, tc.entries...)}
			dm := &DockerManager{client: f, ctx: context.Background()}
			maxLines := 10
			if tc.name == "only the last lines" {
				maxLines = 2
			}
			if got := dm.nodeErrorLogTail("cid", maxLines); got != tc.want {
				t.Fatalf("nodeErrorLogTail() = %q, want %q", got, tc.want)
			}
			if f.copyFromPath != "/tmp/spt-node-home/log" {
				t.Fatalf("CopyFromContainer path = %q, want /tmp/spt-node-home/log", f.copyFromPath)
			}
		})
	}
}

func TestNodeErrorLogTailKeepsTheTailOfAnOversizedFile(t *testing.T) {
	head := "HEAD-MARKER\n"
	filler := strings.Repeat("x", 63) + "\n"
	var body strings.Builder
	body.WriteString(head)
	for body.Len() < 2*nodeErrorLogMaxFileBytes {
		body.WriteString(filler)
	}
	body.WriteString("TAIL-MARKER\n")
	f := &fakeDockerClient{copyFromBody: tarArchive(t, tarEntry{name: "log/step/errors.log", body: body.String()})}
	dm := &DockerManager{client: f, ctx: context.Background()}

	got := dm.nodeErrorLogTail("cid", 0)
	if !strings.HasSuffix(got, "TAIL-MARKER") {
		t.Fatalf("tail missing the last line; ends with %q", got[max(0, len(got)-40):])
	}
	if strings.Contains(got, "HEAD-MARKER") {
		t.Fatal("tail kept the head of an oversized file")
	}
	if len(got) > nodeErrorLogMaxFileBytes+len("step/errors.log\n") {
		t.Fatalf("tail length = %d, want at most %d", len(got), nodeErrorLogMaxFileBytes+len("step/errors.log\n"))
	}
}

func TestNodeErrorLogTailGivesNothingWhenTheCopyFails(t *testing.T) {
	f := &fakeDockerClient{copyFromErr: errors.New("no such container")}
	dm := &DockerManager{client: f, ctx: context.Background()}
	if got := dm.nodeErrorLogTail("cid", 10); got != "" {
		t.Fatalf("nodeErrorLogTail() = %q, want empty", got)
	}
	if got := dm.nodeErrorLogTail("", 10); got != "" {
		t.Fatalf("nodeErrorLogTail(empty id) = %q, want empty", got)
	}

	f = &fakeDockerClient{copyFromBody: []byte("not a tar archive")}
	dm = &DockerManager{client: f, ctx: context.Background()}
	if got := dm.nodeErrorLogTail("cid", 10); got != "" {
		t.Fatalf("nodeErrorLogTail(bad archive) = %q, want empty", got)
	}

	f = &fakeDockerClient{copyFromErr: errors.New("gone")}
	dm = &DockerManager{client: f, ctx: context.Background()}
	got, err := dm.ContainerDiagnosticTail("cid", 10)
	if err != nil {
		t.Fatalf("ContainerDiagnosticTail() error = %v", err)
	}
	if strings.Contains(got, "Engine errors.log:") {
		t.Fatalf("diagnostics show an engine errors.log after a failed copy:\n%s", got)
	}
}

func TestReadTailBytes(t *testing.T) {
	for _, tc := range []struct {
		in   string
		max  int64
		want string
	}{
		{in: "", max: 4, want: ""},
		{in: "abc", max: 4, want: "abc"},
		{in: "abcd", max: 4, want: "abcd"},
		{in: "abcdefgh", max: 4, want: "efgh"},
	} {
		got, err := readTailBytes(strings.NewReader(tc.in), int64(len(tc.in)), tc.max)
		if err != nil {
			t.Fatalf("readTailBytes(%q, %d) error = %v", tc.in, tc.max, err)
		}
		if string(got) != tc.want {
			t.Fatalf("readTailBytes(%q, %d) = %q, want %q", tc.in, tc.max, got, tc.want)
		}
	}
	if _, err := readTailBytes(strings.NewReader("ab"), 10, 4); err == nil {
		t.Fatal("readTailBytes() of a short reader gave no error")
	}
}

// diagnosticsStartMethods are the local start methods that prepare diagnostics capture.
var diagnosticsStartMethods = []struct {
	name  string
	start func(t *testing.T, dm *DockerManager) error
}{
	{"StartContainer", func(t *testing.T, dm *DockerManager) error {
		_, err := dm.StartContainer("test-image", []string{"--version"})
		return err
	}},
	{"StartContainerWithScenario", func(t *testing.T, dm *DockerManager) error {
		_, err := dm.StartContainerWithScenario("test-image", filepath.Join(t.TempDir(), "scenario.js"), nil)
		return err
	}},
	{"StartContainerInNodeMode", func(t *testing.T, dm *DockerManager) error {
		_, err := dm.StartContainerInNodeMode("test-image", "10080", constants.BridgeNetworkMode, nil)
		return err
	}},
	{"StartWorkerNodeContainer", func(t *testing.T, dm *DockerManager) error {
		_, err := dm.StartWorkerNodeContainer("test-image", "10.0.0.10", 40000, 3, nil)
		return err
	}},
	{"StartEntryNodeContainer", func(t *testing.T, dm *DockerManager) error {
		_, err := dm.StartEntryNodeContainer("test-image", []string{"10.0.0.11:" + constants.RMIRegistryPort}, nil, constants.BridgeNetworkMode)
		return err
	}},
}

// Without a results folder, the diagnostics directory is made inside the container, so a
// subdirectory the JVM leaves there (a JFR repository, say) cannot leave an engine-owned host
// folder behind.
func TestDiagnosticsWithoutResultsFolderStayInsideTheContainer(t *testing.T) {
	for _, m := range diagnosticsStartMethods {
		t.Run(m.name, func(t *testing.T) {
			t.Setenv(constants.EnvSptJavaOpts, "-XX:FlightRecorderOptions:repository=/spt-diagnostics/jfr-repo")
			tmp := isolateTempDir(t)
			f := &fakeDockerClient{}
			dm := &DockerManager{client: f, ctx: context.Background()}

			if err := m.start(t, dm); err != nil {
				t.Fatalf("%s() error = %v", m.name, err)
			}
			for _, bind := range f.createHostConfig.Binds {
				if strings.HasSuffix(bind, ":"+dockerDiagnosticsMount) {
					t.Fatalf("host binds = %v, want no diagnostics bind", f.createHostConfig.Binds)
				}
			}
			assertEmptyDir(t, tmp)
			if f.copyToCalls != 1 || f.copyToPath != "/" || f.copyToAfterStart {
				t.Fatalf("CopyToContainer calls=%d path=%q afterStart=%v, want one call to / before start", f.copyToCalls, f.copyToPath, f.copyToAfterStart)
			}
			tr := tar.NewReader(bytes.NewReader(f.copyToBody))
			hdr, err := tr.Next()
			if err != nil {
				t.Fatalf("read diagnostics dir archive: %v", err)
			}
			if hdr.Name != "spt-diagnostics/" || hdr.Typeflag != tar.TypeDir || hdr.FileInfo().Mode() != os.ModeDir|os.ModeSticky|0o777 {
				t.Fatalf("archive entry = %q type %q mode %v, want spt-diagnostics/ dir drwxrwxrwt", hdr.Name, hdr.Typeflag, hdr.FileInfo().Mode())
			}
			if _, err := tr.Next(); !errors.Is(err, io.EOF) {
				t.Fatalf("archive holds more than the directory: %v", err)
			}
			if !containsString(f.createContainerConfig.Env, constants.EnvSptJavaOpts+"=-XX:FlightRecorderOptions:repository=/spt-diagnostics/jfr-repo") {
				t.Fatalf("env = %v, want SPT_JAVA_OPTS", f.createContainerConfig.Env)
			}

			if err := dm.Cleanup(); err != nil {
				t.Fatalf("Cleanup() error = %v", err)
			}
			if f.stopOptions.Timeout != nil && *f.stopOptions.Timeout == dockerDiagnosticsStopTimeoutSeconds {
				t.Fatal("cleanup waited for diagnostics that are not kept")
			}
			if rec := dm.diagnosticsRecord(); rec != nil {
				t.Fatalf("diagnostics record = %+v, want none without a results folder", rec)
			}
			assertEmptyDir(t, tmp)
		})
	}
}

func TestDiagnosticsWithResultsFolderStillBindTheResultsDirectory(t *testing.T) {
	for _, m := range diagnosticsStartMethods {
		t.Run(m.name, func(t *testing.T) {
			t.Setenv(constants.EnvSptJavaOpts, "-Xlog:gc*:file=/spt-diagnostics/gc.log")
			tmp := isolateTempDir(t)
			resultsRoot := t.TempDir()
			f := &fakeDockerClient{}
			dm := &DockerManager{client: f, ctx: context.Background()}
			_ = NewTestOrchestrator(dm, constants.SptAPIPort, resultsRoot)

			if err := m.start(t, dm); err != nil {
				t.Fatalf("%s() error = %v", m.name, err)
			}
			role := constants.DockerRoleNode
			switch m.name {
			case "StartWorkerNodeContainer":
				role = constants.DockerRoleWorker
			case "StartEntryNodeContainer":
				role = constants.DockerRoleEntry
			}
			wantDir := filepath.Join(resultsRoot, dockerDiagnosticsResultsDirName, diagnosticsDefaultHost, role)
			if !containsString(f.createHostConfig.Binds, wantDir+":"+dockerDiagnosticsMount) {
				t.Fatalf("host binds = %v, want %s:%s", f.createHostConfig.Binds, wantDir, dockerDiagnosticsMount)
			}
			if f.copyToCalls != 0 {
				t.Fatalf("CopyToContainer calls = %d, want 0 with a results folder", f.copyToCalls)
			}
			if err := dm.Cleanup(); err != nil {
				t.Fatalf("Cleanup() error = %v", err)
			}
			if _, err := os.Stat(filepath.Join(wantDir, dockerDiagnosticsManifestFileName)); err != nil {
				t.Fatalf("diagnostics manifest: %v", err)
			}
			if rec := dm.diagnosticsRecord(); rec == nil || rec.LocalDir != wantDir {
				t.Fatalf("diagnostics record = %+v, want LocalDir %s", rec, wantDir)
			}
			assertEmptyDir(t, tmp)
		})
	}
}

func TestDiagnosticsDirectoryCopyFailureDoesNotStopTheStart(t *testing.T) {
	t.Setenv(constants.EnvSptJavaOpts, "-Xlog:gc*:file=/spt-diagnostics/gc.log")
	tmp := isolateTempDir(t)
	f := &fakeDockerClient{copyToErr: errors.New("copy refused")}
	dm := &DockerManager{client: f, ctx: context.Background()}
	if _, err := dm.StartContainerInNodeMode("test-image", "10080", constants.BridgeNetworkMode, nil); err != nil {
		t.Fatalf("StartContainerInNodeMode() error = %v", err)
	}
	if !f.started {
		t.Fatal("container was not started")
	}
	if err := dm.Cleanup(); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	assertEmptyDir(t, tmp)
}

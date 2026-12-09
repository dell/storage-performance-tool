package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/engineinfo"
	"github.com/dell/storage-performance-tool/cli/internal/hostparse"
	"github.com/dell/storage-performance-tool/cli/internal/integrity"
	"github.com/dell/storage-performance-tool/cli/internal/portcheck"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/tui"
	"github.com/dell/storage-performance-tool/cli/tui/headless"
	"github.com/spf13/cobra"
)

func finalStateMetadata(workload string, distributed, attach bool, params scenario.Params) *runMetadata {
	params.WorkloadType = workload
	return &runMetadata{
		WorkloadType:   workload,
		ScenarioParams: params,
		MultiHost:      &runMultiHostMetadata{Enabled: distributed, AttachExisting: attach},
	}
}

// Every run but LIST waits for the engine's final state: the engine writes or merges step files
// after the totals row, on one engine as on many.
func TestAutoResultsRequiresTerminalStateForEveryRunButList(t *testing.T) {
	for _, tc := range []struct {
		name         string
		verification bool
		metadata     *runMetadata
		want         bool
	}{
		{"no metadata", false, nil, false},
		{"verification without metadata", true, nil, true},
		{"verification list", true, finalStateMetadata(WorkloadTypeList, false, false, scenario.Params{}), true},
		{"local single-engine write", false, finalStateMetadata(WorkloadTypeWrite, false, false, scenario.Params{}), true},
		{"local read", false, finalStateMetadata(WorkloadTypeRead, false, false, scenario.Params{}), true},
		{"local delete", false, finalStateMetadata(WorkloadTypeDelete, false, false, scenario.Params{}), true},
		{"local mixed without a PUT share", false, finalStateMetadata(WorkloadTypeMixed, false, false, scenario.Params{}), true},
		{"local list", false, finalStateMetadata(WorkloadTypeList, false, false, scenario.Params{}), false},
		{"single remote host write", false, finalStateMetadata(WorkloadTypeWrite, true, false, scenario.Params{}), true},
		{"distributed write without save-items", false, finalStateMetadata(WorkloadTypeWrite, true, false, scenario.Params{}), true},
		{"attached workers write", false, finalStateMetadata(WorkloadTypeWrite, true, true, scenario.Params{}), true},
		{"distributed list with save-items", false,
			finalStateMetadata(WorkloadTypeList, true, false, scenario.Params{SaveItems: true}), false},
		{"replay metadata", false, finalStateMetadata("replay", true, false, scenario.Params{}), true},
		{"no multi-host metadata", false, &runMetadata{WorkloadType: WorkloadTypeWrite}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := autoResultsRequiresTerminalState(tc.verification, tc.metadata); got != tc.want {
				t.Fatalf("autoResultsRequiresTerminalState() = %v, want %v", got, tc.want)
			}
		})
	}
}

// The command builds the metadata the auto-results monitor decides from: a single remote host
// waits as a distributed run does, and LIST does not.
func TestRunCommandFinalStateWaitCoversEveryRemoteRoute(t *testing.T) {
	for _, tc := range []struct {
		name     string
		hosts    string
		workload string
		want     bool
	}{
		{"two hosts write", "entry.example,worker.example", WorkloadTypeWrite, true},
		{"one remote host write", "entry.example", WorkloadTypeWrite, true},
		{"two hosts list", "entry.example,worker.example", WorkloadTypeList, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			t.Chdir(workDir)
			setRunEngineInfoFlags(t, tc.hosts, "1", "", false, true)
			if tc.workload == WorkloadTypeList {
				setGlobalRunFlagForTest(t, "object-count", "0")
			}
			setGlobalRunFlagForTest(t, "results-dir", filepath.Join(workDir, "results"))
			restore := installRunEngineInfoCommandSeams(t)
			defer restore()
			shouldRunHeadlessForRun = func(*cobra.Command) bool { return true }
			evaluateEngineIdentityGate = func(
				ctx context.Context, _ engineinfo.FleetCollector, descriptors []engineinfo.ParticipantDescriptor, force bool,
			) (engineinfo.GateOutcome, error) {
				return engineinfo.EvaluateGate(ctx, fixedFleetCollector{
					fleet: runGateFleet(engineinfo.ConsistencyConsistent, engineinfo.StatusCollected),
				}, descriptors, force)
			}
			origAuto := startAutoResultsFunc
			t.Cleanup(func() { startAutoResultsFunc = origAuto })
			var captured *runMetadata
			startAutoResultsFunc = func(
				_ context.Context, _, _, _ string, _ []string, _ int64, _ bool, _ []*hostparse.HostInfo,
				_ string, _ bool, _ int, _ string, metadata *runMetadata, _ io.Writer, _ io.Writer, _ string,
				_ func(context.Context), _ ...*integrity.FinalizeOptions,
			) *autoResultsMonitor {
				captured = metadata
				return nil
			}
			startMultiHostHeadlessRunFunc = func(
				*tui.MultiHostOrchestrator, string, string, scenario.Params, headless.HeadlessOptions,
			) error {
				return nil
			}

			_ = runCmd.RunE(runCmd, []string{tc.workload})
			if captured == nil {
				t.Fatal("auto-results monitor was not started")
			}
			if got := autoResultsRequiresTerminalState(false, captured); got != tc.want {
				t.Fatalf("autoResultsRequiresTerminalState() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAutoResultsTrackerRequiresTheEngineFinalStateForEveryRunButList(t *testing.T) {
	for _, tc := range []struct {
		name        string
		workload    string
		distributed bool
		want        bool
	}{
		{"local write", WorkloadTypeWrite, false, true},
		{"distributed write", WorkloadTypeWrite, true, true},
		{"local list", WorkloadTypeList, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			step := "mt-001-20261208.100000.000-x"
			installAutoResultsFakes(t, []string{step})
			tracker := &fakeRunTracker{result: &portcheck.RunResult{FinalState: constants.StateCompleted}}
			newRunTrackerFunc = func(string) autoResultsRunTracker { return tracker }
			root := t.TempDir()
			metadata := finalStateMetadata(tc.workload, tc.distributed, false, scenario.Params{})
			metadata.ResultsRoot = root
			monitor := startAutoResultsMonitor(
				context.Background(), "http://127.0.0.1:1", "mt", root, []string{step}, 42, false, nil, "9999",
				false, 0, "", metadata, io.Discard, io.Discard, "", nil)
			monitor.Arm()
			<-monitor.done
			if !tracker.requireTerminalCalled || tracker.requireTerminalValue != tc.want {
				t.Fatalf("requireTerminal called=%t value=%t, want %t",
					tracker.requireTerminalCalled, tracker.requireTerminalValue, tc.want)
			}
		})
	}
}

// The wait no longer reads the engine overrides, and the metadata keeps its masked overrides.
func TestAutoResultsFinalStateWaitIgnoresTheEngineOverrides(t *testing.T) {
	hosts := []*hostparse.HostInfo{{Host: "entry.example"}, {Host: "worker.example"}}
	trace := scenario.OpTracePersistPath + "=true"
	for _, tc := range []struct {
		name      string
		overrides []string
	}{
		{"token header before trace", []string{"storage.net.http.headers.x-amz-security-token=tok-531", trace}},
		{"trace before secret", []string{trace, "storage.auth.secret=pw-531"}},
		{"secret without trace", []string{"storage.auth.secret=pw-531"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := buildRunMetadata(runMetadataInput{
				WorkloadType: scenario.WorkloadTypeRead,
				Params:       scenario.Params{EngineOverrides: tc.overrides},
				HostInfos:    hosts,
			})
			if !autoResultsRequiresTerminalState(false, meta) {
				t.Fatal("autoResultsRequiresTerminalState() = false, want true")
			}
			masked := false
			for _, o := range meta.ScenarioParams.EngineOverrides {
				if strings.Contains(o, "***") {
					masked = true
				}
			}
			if !masked {
				t.Fatalf("ScenarioParams.EngineOverrides = %v, want the masked form", meta.ScenarioParams.EngineOverrides)
			}
			raw, err := json.Marshal(meta)
			if err != nil {
				t.Fatal(err)
			}
			for _, secret := range []string{"tok-531", "pw-531"} {
				if strings.Contains(string(raw), secret) {
					t.Fatalf("serialized metadata contains %q", secret)
				}
			}
		})
	}
}

// Replay generates write-typed scenario params and "replay" metadata. On every route, both the
// orchestrator's rule and the auto-results monitor's rule wait for the engine's final state, so
// a multi-host replay whose last step writes items.csv fetches it complete.
func TestReplayRoutesWaitForTheEngineFinalState(t *testing.T) {
	server := newReplayArchiveServer(t)
	defer server.Close()
	for _, tc := range []struct {
		name     string
		hosts    string
		headless bool
		wantPath string
	}{
		{"local headless", "127.0.0.1", true, "local-headless"},
		{"single remote headless", "entry.example", true, "remote-headless"},
		{"multi worker headless", "entry.example,worker.example", true, "remote-headless"},
		{"multi worker tui", "entry.example,worker.example", false, "remote-tui"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := installReplayEngineInfoSeams(t)
			defer restore()
			descriptors := []engineinfo.ParticipantDescriptor{replayDescriptor(t, "127.0.0.1", "9999", engineinfo.RoleStandalone)}
			if tc.hosts != "127.0.0.1" {
				descriptors = []engineinfo.ParticipantDescriptor{replayDescriptor(t, "entry.example", "9999", engineinfo.RoleEntry)}
				if strings.Contains(tc.hosts, ",") {
					descriptors = append(descriptors, replayDescriptor(t, "worker.example", "9999", engineinfo.RoleWorker))
				}
			}
			replayLocalEnginePlan = func(string) ([]engineinfo.ParticipantDescriptor, error) { return descriptors, nil }
			replayDistributedEnginePlan = func(*tui.MultiHostOrchestrator, string, bool) ([]engineinfo.ParticipantDescriptor, error) {
				return descriptors, nil
			}
			newReplayEngineIdentityCollector = func() engineinfo.FleetCollector {
				return &replayGateCollector{t: t, wantDescriptors: descriptors,
					fleet: replayFleetForDescriptors(descriptors, engineinfo.ConsistencyConsistent, engineinfo.StatusCollected)}
			}
			resolvePortConflictFunc = func(context.Context, string, portcheck.ResolveOptions) (*portcheck.ResolutionResult, error) {
				return &portcheck.ResolutionResult{Success: true}, nil
			}
			connectReplayOrchestrator = func(context.Context, *tui.MultiHostOrchestrator) error { return nil }
			confirmReplayLaunchCommand = func(io.Writer) error { return nil }
			shouldReplayRunHeadless = func(*cobra.Command) bool { return tc.headless }

			var monitored *runMetadata
			startReplayAutoResultsMonitor = func(
				_ context.Context, _, _, _ string, _ []string, _ int64, _ bool, _ []*hostparse.HostInfo,
				_ string, _ bool, _ int, _ string, metadata *runMetadata, _, _ io.Writer, _ string,
				_ func(context.Context), _ ...*integrity.FinalizeOptions,
			) *autoResultsMonitor {
				monitored = metadata
				monitor := &autoResultsMonitor{done: make(chan autoResultsOutcome, 1), armed: make(chan struct{})}
				go func() {
					<-monitor.armed
					monitor.done <- autoResultsOutcome{}
				}()
				return monitor
			}
			var submissions atomic.Int32
			var out bytes.Buffer
			var path string
			var launched scenario.Params
			launch := func(route string, params scenario.Params, ctx context.Context, hooks tui.LaunchHooks) error {
				path, launched = route, params
				return executeReplayHookForTest(ctx, hooks, &out, &submissions)
			}
			startReplayLocalHeadless = func(_ string, _ string, params scenario.Params, options headless.HeadlessOptions, _ []byte, _ []byte) error {
				return launch("local-headless", params, options.Context, options.LaunchHooks)
			}
			startReplayLocalTUI = func(_ string, _ string, params scenario.Params, options tui.RunOptions) error {
				return launch("local-tui", params, options.Context, options.LaunchHooks)
			}
			startReplayRemoteHeadless = func(_ *tui.MultiHostOrchestrator, _ string, _ string, params scenario.Params, options headless.HeadlessOptions, _ []byte, _ []byte) error {
				return launch("remote-headless", params, options.Context, options.LaunchHooks)
			}
			startReplayRemoteTUI = func(_ *tui.MultiHostOrchestrator, _ string, _ string, params scenario.Params, options tui.RunOptions) error {
				return launch("remote-tui", params, options.Context, options.LaunchHooks)
			}

			cmd := newReplayCommandForTest(t)
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(replayIdentityArgs(server.URL, tc.hosts, t.TempDir(), true, tc.headless, false))
			if err := cmd.Execute(); err != nil {
				t.Fatalf("Execute() error = %v\n%s", err, out.String())
			}
			if path != tc.wantPath {
				t.Fatalf("route = %q, want %q", path, tc.wantPath)
			}
			if !scenario.EngineFinalStateRequired(launched.WorkloadType) {
				t.Fatalf("the orchestrator would not wait for replay params with workload %q", launched.WorkloadType)
			}
			if monitored == nil {
				t.Fatal("the auto-results monitor was not started")
			}
			if monitored.WorkloadType != "replay" || !autoResultsRequiresTerminalState(false, monitored) {
				t.Fatalf("the auto-results monitor would not wait for replay metadata (workload %q)", monitored.WorkloadType)
			}
		})
	}
}

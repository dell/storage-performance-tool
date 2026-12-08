package cmd

import (
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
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
		WorkloadType:    workload,
		ScenarioParams:  params,
		engineOverrides: params.EngineOverrides,
		MultiHost:       &runMultiHostMetadata{Enabled: distributed, AttachExisting: attach},
	}
}

func TestAutoResultsRequiresTerminalStateForDistributedCollectingRuns(t *testing.T) {
	traceOn := []string{scenario.OpTracePersistPath + "=true"}
	for _, tc := range []struct {
		name         string
		verification bool
		metadata     *runMetadata
		want         bool
	}{
		{"no metadata", false, nil, false},
		{"verification", true, nil, true},
		{"delete", false, finalStateMetadata(WorkloadTypeDelete, false, false, scenario.Params{}), true},
		{"distributed write with save-items", false,
			finalStateMetadata(WorkloadTypeWrite, true, false, scenario.Params{SaveItems: true}), true},
		{"attached workers write with save-items", false,
			finalStateMetadata(WorkloadTypeWrite, true, true, scenario.Params{SaveItems: true}), true},
		{"single-host write with save-items", false,
			finalStateMetadata(WorkloadTypeWrite, false, false, scenario.Params{SaveItems: true}), false},
		{"distributed write without save-items", false,
			finalStateMetadata(WorkloadTypeWrite, true, false, scenario.Params{}), false},
		{"distributed list with save-items", false,
			finalStateMetadata(WorkloadTypeList, true, false, scenario.Params{SaveItems: true}), false},
		{"distributed list with op traces", false,
			finalStateMetadata(WorkloadTypeList, true, false, scenario.Params{EngineOverrides: traceOn}), false},
		{"distributed read with op traces", false,
			finalStateMetadata(WorkloadTypeRead, true, false, scenario.Params{EngineOverrides: traceOn}), true},
		{"distributed mixed with a PUT share", false,
			finalStateMetadata(WorkloadTypeMixed, true, false, scenario.Params{PutDistrib: 15}), true},
		{"distributed mixed without a PUT share", false,
			finalStateMetadata(WorkloadTypeMixed, true, false, scenario.Params{}), false},
		{"no multi-host metadata", false,
			&runMetadata{WorkloadType: WorkloadTypeWrite, ScenarioParams: scenario.Params{SaveItems: true}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := autoResultsRequiresTerminalState(tc.verification, tc.metadata); got != tc.want {
				t.Fatalf("autoResultsRequiresTerminalState() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAutoResultsRequiresTerminalStateFollowsTheReadyHostCount(t *testing.T) {
	hosts := []*hostparse.HostInfo{{Host: "entry.example"}, {Host: "worker.example"}}
	for _, tc := range []struct {
		name       string
		workload   string
		readyHosts int
		want       bool
	}{
		{"write, ready hosts not known", WorkloadTypeWrite, 0, true},
		{"write, both hosts ready", WorkloadTypeWrite, 2, true},
		{"write, one host ready", WorkloadTypeWrite, 1, false},
		{"delete, one host ready", WorkloadTypeDelete, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := buildRunMetadata(runMetadataInput{
				WorkloadType: tc.workload,
				Params:       scenario.Params{SaveItems: true},
				HostInfos:    hosts,
			})
			meta.readyHosts = tc.readyHosts
			if got := autoResultsRequiresTerminalState(false, meta); got != tc.want {
				t.Fatalf("autoResultsRequiresTerminalState() = %v, want %v", got, tc.want)
			}
		})
	}
}

// With --min-hosts leaving one ready host, the run launches a single engine, so the auto-results
// tracker does not wait for the engine's final state, as the orchestrator does not.
func TestRunCommandFinalStateWaitFollowsTheReadyHosts(t *testing.T) {
	for _, tc := range []struct {
		name       string
		readyHosts int
		want       bool
	}{{"both hosts ready", 2, true}, {"one host ready", 1, false}} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			t.Chdir(workDir)
			setRunEngineInfoFlags(t, "entry.example,worker.example", "1", "", false, true)
			setGlobalRunFlagForTest(t, "results-dir", filepath.Join(workDir, "results"))
			setGlobalRunFlagForTest(t, "save-items", "true")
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
			origReady, origAuto := readyHostCountFunc, startAutoResultsFunc
			t.Cleanup(func() { readyHostCountFunc, startAutoResultsFunc = origReady, origAuto })
			readyHostCountFunc = func(*tui.MultiHostOrchestrator) int { return tc.readyHosts }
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

			_ = runCmd.RunE(runCmd, []string{WorkloadTypeWrite})
			if captured == nil {
				t.Fatal("auto-results monitor was not started")
			}
			if got := autoResultsRequiresTerminalState(false, captured); got != tc.want {
				t.Fatalf("autoResultsRequiresTerminalState() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAutoResultsTrackerRequiresTheEngineFinalStateForADistributedSaveItemsWrite(t *testing.T) {
	for _, tc := range []struct {
		name        string
		distributed bool
		want        bool
	}{{"distributed", true, true}, {"single-host", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			step := "mt-001-20261208.100000.000-x"
			installAutoResultsFakes(t, []string{step})
			tracker := &fakeRunTracker{result: &portcheck.RunResult{FinalState: constants.StateCompleted}}
			newRunTrackerFunc = func(string) autoResultsRunTracker { return tracker }
			root := t.TempDir()
			metadata := finalStateMetadata(WorkloadTypeWrite, tc.distributed, false, scenario.Params{SaveItems: true})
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

func TestRunNeedsEngineFinalStateReadsUnmaskedOverrides(t *testing.T) {
	hosts := []*hostparse.HostInfo{{Host: "entry.example"}, {Host: "worker.example"}}
	trace := scenario.OpTracePersistPath + "=true"
	for _, tc := range []struct {
		name      string
		overrides []string
		want      bool
	}{
		{"token header before trace", []string{"storage.net.http.headers.x-amz-security-token=tok-531", trace}, true},
		{"trace before secret", []string{trace, "storage.auth.secret=pw-531"}, true},
		{"authorization header with trace", []string{"storage.net.http.headers.Authorization=Bearer abc-531", trace}, true},
		{"secret without trace", []string{"storage.auth.secret=pw-531"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := buildRunMetadata(runMetadataInput{
				WorkloadType: scenario.WorkloadTypeRead,
				Params:       scenario.Params{EngineOverrides: tc.overrides},
				HostInfos:    hosts,
			})
			if got := autoResultsRequiresTerminalState(false, meta); got != tc.want {
				t.Fatalf("autoResultsRequiresTerminalState() = %v, want %v", got, tc.want)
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
			for _, secret := range []string{"tok-531", "pw-531", "abc-531"} {
				if strings.Contains(string(raw), secret) {
					t.Fatalf("serialized metadata contains %q", secret)
				}
			}
		})
	}
}

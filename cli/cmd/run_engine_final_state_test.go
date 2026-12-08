package cmd

import (
	"context"
	"io"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/portcheck"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

func finalStateMetadata(workload string, distributed, attach bool, params scenario.Params) *runMetadata {
	params.WorkloadType = workload
	return &runMetadata{
		WorkloadType:   workload,
		ScenarioParams: params,
		MultiHost:      &runMultiHostMetadata{Enabled: distributed, AttachExisting: attach},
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

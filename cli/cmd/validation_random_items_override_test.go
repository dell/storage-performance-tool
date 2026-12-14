package cmd

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
)

// The raw engine setting behind --random-objects is refused, whatever its value, wherever it would
// reach a step that can't take it; a read of an items file without --cleanup still accepts it.
func TestRandomItemsEngineOverrideIsRefusedOutsideAPlainRead(t *testing.T) {
	items := writeIgnoredFlagItems(t)
	workloadRefusal := func(workload string) string {
		return fmt.Sprintf(ErrRandomItemsOverrideWorkload, randomItemsEngineOverridePath, workload)
	}
	seedOrCleanup := fmt.Sprintf(ErrRandomItemsOverrideSeedOrCleanup, randomItemsEngineOverridePath)
	for _, test := range []struct {
		name     string
		workload string
		args     []string
		env      string
		want     string
	}{
		{name: "read of an items file accepts it", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--items-file", items, "--engine-override", "load.op.randomItems=true"}},
		{name: "read of an items file accepts the dash form", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--items-file", items, "--engine-override", "load-op-randomItems=true"}},
		{name: "an unrelated override still passes on a seeded read", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "storage.driver.threads=6"}},
		{name: "a seeded read refuses it", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "load.op.randomItems=true"}, want: seedOrCleanup},
		{name: "a seeded read refuses it set to false", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "load.op.randomItems=false"}, want: seedOrCleanup},
		{name: "a read with cleanup refuses it", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--items-file", items, "--cleanup", "--engine-override", "load.op.randomItems=true"},
			want: seedOrCleanup},
		{name: "mixed refuses the dash form", workload: WorkloadTypeMixed,
			args: append(append([]string{}, ignoredFlagMixed...), "--engine-override", "load-op-randomItems=true"),
			want: workloadRefusal(WorkloadTypeMixed)},
		{name: "write refuses it set to false", workload: WorkloadTypeWrite,
			args: []string{"--object-count", "5", "--engine-override", "load.op.randomItems=false"},
			want: workloadRefusal(WorkloadTypeWrite)},
		{name: "read-verify gets this message ahead of the integrity exclusion", workload: WorkloadTypeReadVerify,
			args: []string{"--items-file", items, "--engine-override", "load.op.randomItems=true"},
			want: workloadRefusal(WorkloadTypeReadVerify)},
		{name: "write-verify gets this message ahead of the integrity exclusion", workload: WorkloadTypeWriteVerify,
			args: []string{"--object-count", "5", "--engine-override", "load.op.randomItems=true"},
			want: workloadRefusal(WorkloadTypeWriteVerify)},
		{name: "from SPT_ENGINE_OVERRIDES", workload: WorkloadTypeWrite,
			args: []string{"--object-count", "5"}, env: "storage.driver.threads=6; load.op.randomItems=true",
			want: workloadRefusal(WorkloadTypeWrite)},
	} {
		t.Run(test.name, func(t *testing.T) {
			clearEnvDefaultsTestEnv(t)
			if test.env != "" {
				t.Setenv(constants.EnvEngineOverrides, test.env)
			}
			_, _, err := ignoredFlagRun(t, "", test.workload, test.args...)
			if test.want == "" {
				if err != nil {
					t.Fatalf("error = %v, want none", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want containing %q", err, test.want)
			}
		})
	}
}

// On delete the standalone-DELETE exclusion, checked first, keeps its own message.
func TestRandomItemsEngineOverrideOnDeleteKeepsTheStandaloneDeleteMessage(t *testing.T) {
	for input, args := range standaloneDeleteInputs(t) {
		t.Run(input, func(t *testing.T) {
			clearEnvDefaultsTestEnv(t)
			run := prepareBucketRun(t, WorkloadTypeDelete, append(args, overrideArgs("load.op.randomItems=true")...)...)
			if run.err == nil || !strings.Contains(run.err.Error(), "excluded from standalone DELETE") {
				t.Fatalf("stage %q error = %v, want the standalone DELETE exclusion", run.stage, run.err)
			}
		})
	}
}

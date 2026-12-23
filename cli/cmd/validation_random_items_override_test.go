package cmd

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
)

// The raw engine setting behind --random-objects is refused on every workload, whatever its value
// and however the override sets it, since an override reaches every step of the run.
func TestRandomItemsEngineOverrideIsRefused(t *testing.T) {
	items := writeIgnoredFlagItems(t)
	refusal := func(override string) string { return fmt.Sprintf(ErrRandomItemsOverride, override) }
	for _, test := range []struct {
		name     string
		workload string
		args     []string
		env      string
		want     string
	}{
		{name: "an unrelated override still passes on a seeded read", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "storage.driver.threads=6"}},
		{name: "an unrelated load.op map still passes", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "load.op={retry: true}"}},
		{name: "a read of an items file refuses it", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--items-file", items, "--engine-override", "load.op.randomItems=true"},
			want: refusal("load.op.randomItems=true")},
		{name: "the dash form", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--items-file", items, "--engine-override", "load-op-randomItems=true"},
			want: refusal("load-op-randomItems=true")},
		{name: "a map value of load.op", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--cleanup", "--engine-override", "load.op={randomItems: true}"},
			want: refusal("load.op={randomItems: true}")},
		{name: "a map value of load", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "load={op: {randomItems: true}}"},
			want: refusal("load={op: {randomItems: true}}")},
		{name: "a seeded read refuses it set to false", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--engine-override", "load.op.randomItems=false"},
			want: refusal("load.op.randomItems=false")},
		{name: "alongside --random-objects", workload: WorkloadTypeRead,
			args: []string{"--duration", "10s", "--random-objects", "--engine-override", "load.op.randomItems=true"},
			want: refusal("load.op.randomItems=true")},
		{name: "mixed refuses the dash form", workload: WorkloadTypeMixed,
			args: append(append([]string{}, ignoredFlagMixed...), "--engine-override", "load-op-randomItems=true"),
			want: refusal("load-op-randomItems=true")},
		{name: "write refuses it set to false", workload: WorkloadTypeWrite,
			args: []string{"--object-count", "5", "--engine-override", "load.op.randomItems=false"},
			want: refusal("load.op.randomItems=false")},
		{name: "read-verify gets this message ahead of the integrity exclusion", workload: WorkloadTypeReadVerify,
			args: []string{"--items-file", items, "--engine-override", "load.op.randomItems=true"},
			want: refusal("load.op.randomItems=true")},
		{name: "write-verify gets this message ahead of the integrity exclusion", workload: WorkloadTypeWriteVerify,
			args: []string{"--object-count", "5", "--engine-override", "load.op.randomItems=true"},
			want: refusal("load.op.randomItems=true")},
		{name: "from SPT_ENGINE_OVERRIDES", workload: WorkloadTypeWrite,
			args: []string{"--object-count", "5"}, env: "storage.driver.threads=6; load.op.randomItems=true",
			want: refusal("load.op.randomItems=true")},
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

// --random-objects is refused with an engine override that turns shuffle or recycle on, in any form,
// before a seeded read writes its objects; one that leaves them off passes.
func TestRandomObjectsRefusesAShuffleOrRecycleEngineOverride(t *testing.T) {
	refusal := fmt.Sprintf(ErrRandomObjectsOverride, readShuffleEngineOverridePath)
	for _, test := range []struct {
		name string
		args []string
		env  string
		want string
	}{
		{name: "the dotted path", args: []string{"--engine-override", "load.op.shuffle=true"}, want: refusal},
		{name: "the dash form", args: []string{"--engine-override", "load-op-shuffle=TRUE"}, want: refusal},
		{name: "a map value of load.op", args: []string{"--engine-override", "load.op={shuffle: true}"}, want: refusal},
		{name: "from SPT_ENGINE_OVERRIDES", env: "load.op.shuffle=true", want: refusal},
		{name: "recycle on", args: []string{"--engine-override", "load.op.recycle.mode=true"},
			want: fmt.Sprintf(ErrRandomObjectsOverride, readRecycleEngineOverridePath)},
		{name: "recycle on through a map", args: []string{"--engine-override", "load.op.recycle={mode: true}"},
			want: fmt.Sprintf(ErrRandomObjectsOverride, readRecycleEngineOverridePath)},
		{name: "recycle off", args: []string{"--engine-override", "load.op.recycle.mode=false"}},
		{name: "a later override turns it off", args: []string{
			"--engine-override", "load.op.shuffle=true", "--engine-override", "load.op.shuffle=false"}},
		{name: "shuffle off", args: []string{"--engine-override", "load.op.shuffle=false"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			clearEnvDefaultsTestEnv(t)
			if test.env != "" {
				t.Setenv(constants.EnvEngineOverrides, test.env)
			}
			args := append([]string{"--duration", "10s", "--random-objects"}, test.args...)
			_, _, err := ignoredFlagRun(t, "", WorkloadTypeRead, args...)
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
	t.Run("without --random-objects a shuffle override passes", func(t *testing.T) {
		clearEnvDefaultsTestEnv(t)
		if _, _, err := ignoredFlagRun(t, "", WorkloadTypeRead,
			"--duration", "10s", "--engine-override", "load.op.shuffle=true"); err != nil {
			t.Fatalf("error = %v, want none", err)
		}
	})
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

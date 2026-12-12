package cmd

import (
	"encoding/json"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

// TestBuildRunMetadataDedupeFlagsMatchWhatTheUserTyped runs the explicit and env-applied dedupe
// flags through applyEnvDefaultsToRunFlags and buildRunMetadata: the typed ratio and salt are
// changed flags, and the unit from the environment is an env-applied flag.
func TestBuildRunMetadataDedupeFlagsMatchWhatTheUserTyped(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	_ = cmd.Flags().Set(flagObjectDataDedupeRatio, "3:1")
	_ = cmd.Flags().Set(flagObjectDataDedupeSalt, "0x1f")
	t.Setenv(constants.EnvObjectDataDedupeUnit, "4KiB")
	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	meta := buildRunMetadata(runMetadataInput{
		WorkloadType:   "write",
		Params:         scenario.Params{},
		ScenarioPath:   "./tmp/scenario.js",
		ResultsOptions: ResultsOptions{ResultsDir: "./results", Label: "mt"},
		Command:        cmd,
	})

	if meta.CLI.ChangedFlags[flagObjectDataDedupeRatio] != "3:1" {
		t.Errorf("ChangedFlags[%s] = %q, want 3:1", flagObjectDataDedupeRatio, meta.CLI.ChangedFlags[flagObjectDataDedupeRatio])
	}
	if meta.CLI.ChangedFlags[flagObjectDataDedupeSalt] != "0x1f" {
		t.Errorf("ChangedFlags[%s] = %q, want 0x1f", flagObjectDataDedupeSalt, meta.CLI.ChangedFlags[flagObjectDataDedupeSalt])
	}
	if _, ok := meta.CLI.ChangedFlags[flagObjectDataDedupeUnit]; ok {
		t.Errorf("env-applied unit leaked into ChangedFlags: %+v", meta.CLI.ChangedFlags)
	}
	if meta.CLI.EnvAppliedFlags[flagObjectDataDedupeUnit] != "4KiB" {
		t.Errorf("EnvAppliedFlags[%s] = %q, want 4KiB", flagObjectDataDedupeUnit, meta.CLI.EnvAppliedFlags[flagObjectDataDedupeUnit])
	}
	for _, typed := range []string{flagObjectDataDedupeRatio, flagObjectDataDedupeSalt} {
		if _, ok := meta.CLI.EnvAppliedFlags[typed]; ok {
			t.Errorf("explicit %s leaked into EnvAppliedFlags: %+v", typed, meta.CLI.EnvAppliedFlags)
		}
	}
}

// TestBuildRunMetadataInactiveRatioRecordsNoDedupeFlags checks that a run without a target ratio
// records none of the three dedupe flags, as changed or env-applied.
func TestBuildRunMetadataInactiveRatioRecordsNoDedupeFlags(t *testing.T) {
	cmd := newRunLikeCmd()
	clearEnvDefaultsTestEnv(t)
	if err := applyEnvDefaultsToRunFlags(cmd); err != nil {
		t.Fatalf("applyEnvDefaultsToRunFlags error: %v", err)
	}

	meta := buildRunMetadata(runMetadataInput{
		WorkloadType:   "write",
		Params:         scenario.Params{},
		ScenarioPath:   "./tmp/scenario.js",
		ResultsOptions: ResultsOptions{ResultsDir: "./results", Label: "mt"},
		Command:        cmd,
	})

	for _, flag := range []string{flagObjectDataDedupeRatio, flagObjectDataDedupeUnit, flagObjectDataDedupeSalt} {
		if _, ok := meta.CLI.ChangedFlags[flag]; ok {
			t.Errorf("inactive ratio recorded %s as changed: %+v", flag, meta.CLI.ChangedFlags)
		}
		if _, ok := meta.CLI.EnvAppliedFlags[flag]; ok {
			t.Errorf("inactive ratio recorded %s as env-applied: %+v", flag, meta.CLI.EnvAppliedFlags)
		}
	}

	body, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		ScenarioParams map[string]any `json:"scenarioParams"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"ObjectDataDedupeRatio", "ObjectDataDedupeUnit", "ObjectDataDedupeSalt"} {
		if _, ok := doc.ScenarioParams[field]; ok {
			t.Errorf("inactive ratio marshalled %s into scenarioParams: %s", field, body)
		}
	}
}

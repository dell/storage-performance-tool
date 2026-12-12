package cmd

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

// TestDedupeOneDrawnSaltReachesEveryArtifact checks that a run whose salt is drawn gives the same
// salt to the defaults, the Selected Options and the run params, all built from one params value.
func TestDedupeOneDrawnSaltReachesEveryArtifact(t *testing.T) {
	prepareRootExecution(t)
	restoreCommandFlags(t)
	t.Chdir(t.TempDir())
	got, stderr := runRootCase(t, s3Run("write", "--object-data-dedupe-ratio", "3"))
	if got != 0 {
		t.Fatalf("exit status = %d, want 0; stderr: %q", got, stderr)
	}
	params, err := buildScenarioParams("write", dedupeRunCmd(t))
	if err != nil {
		t.Fatalf("buildScenarioParams: %v", err)
	}
	salt := params.ObjectDataDedupeSalt
	if salt == "" || salt == scenario.FormatDedupeSalt(0) {
		t.Fatalf("drawn salt = %q; want a nonzero salt", salt)
	}
	defaults, err := scenario.GenerateDefaults(params)
	if err != nil {
		t.Fatalf("GenerateDefaults: %v", err)
	}
	raw, err := json.Marshal(maskScenarioParams(params))
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"defaults":         string(defaults),
		"selected options": formatScenarioParams(params),
		"run params":       string(raw),
	} {
		if !strings.Contains(text, salt) {
			t.Errorf("%s lack the drawn salt %s:\n%s", name, salt, text)
		}
	}
}

// TestDedupeExplicitRatioBeatsEnvDedupableFalse checks that an explicit ratio wins over an env
// dedupable of false, and that the defaults carry the dedupe block with no dedupable beside it.
func TestDedupeExplicitRatioBeatsEnvDedupableFalse(t *testing.T) {
	prepareRootExecution(t)
	restoreCommandFlags(t)
	t.Chdir(t.TempDir())
	t.Setenv(constants.EnvObjectDataDedupable, "false")
	got, stderr := runRootCase(t, s3Run("write", "--object-data-dedupe-ratio", "3:1", "--object-data-dedupe-salt", "0x1f"))
	if got != 0 || stderr != "" {
		t.Fatalf("exit status = %d, stderr %q; want 0 and empty stderr", got, stderr)
	}
	params, err := buildScenarioParams("write", dedupeRunCmd(t))
	if err != nil {
		t.Fatalf("buildScenarioParams: %v", err)
	}
	if !params.ObjectDataDedupable {
		t.Errorf("params.ObjectDataDedupable = false; want true when the ratio is active")
	}
	defaults, err := scenario.GenerateDefaults(params)
	if err != nil {
		t.Fatalf("GenerateDefaults: %v", err)
	}
	if !strings.Contains(string(defaults), "dedupe:") || !strings.Contains(string(defaults), "ratio: 3") {
		t.Errorf("defaults lack the dedupe block:\n%s", defaults)
	}
	if strings.Contains(string(defaults), "dedupable") {
		t.Errorf("defaults carry dedupable beside an active ratio:\n%s", defaults)
	}
}

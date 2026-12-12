package cmd

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

// TestDedupeEngineOverrideThatChangesTheShapeWarnsAndIsRecorded runs each override through the
// real rootCmd with a ratio set by flags. An override that changes what the engine gets warns, the
// run still succeeds, and the run parameters record the requested and the effective shape.
func TestDedupeEngineOverrideThatChangesTheShapeWarnsAndIsRecorded(t *testing.T) {
	requested := scenario.DedupeShape{Ratio: 3, Unit: "128KiB", Salt: "0x000000000000002a"}
	tests := []struct {
		name      string
		override  string
		effective *scenario.DedupeShape
		warning   string
	}{
		{name: "item.data replaced", override: "item.data={input: {compressibility: 50}}",
			effective: &scenario.DedupeShape{}, warning: "the engine gets no ratio"},
		{name: "ratio off", override: "item.data.dedupe.ratio=0",
			effective: &scenario.DedupeShape{}, warning: "the engine gets no ratio"},
		{name: "salt 0", override: "item.data.dedupe.salt=0",
			effective: &scenario.DedupeShape{Ratio: 3, Unit: "128KiB", Salt: scenario.FormatDedupeSalt(0)},
			warning:   "the engine gets ratio 3, unit 128KiB, salt drawn by the engine"},
		{name: "unit changed", override: "item.data.dedupe.unit=4KiB",
			effective: &scenario.DedupeShape{Ratio: 3, Unit: "4KiB", Salt: requested.Salt},
			warning:   "the engine gets ratio 3, unit 4KiB, salt 0x000000000000002a"},
		{name: "compatible layer size", override: "item.data.input.layer.size=8MiB"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepareRootExecution(t)
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			got, stderr := runRootCase(t, s3Run("write", "--object-data-dedupe-ratio", "3", "--object-data-dedupe-salt", "42",
				"--engine-override", tt.override))
			if got != 0 {
				t.Fatalf("exit status = %d, want 0; stderr: %q", got, stderr)
			}
			const prefix = "Warning: --engine-override changes the target dedupe settings: the flags give ratio 3, unit 128KiB, salt 0x000000000000002a, "
			if tt.effective == nil {
				if strings.Contains(stderr, "--engine-override changes the target dedupe") {
					t.Fatalf("warning for an override that keeps the shape: %q", stderr)
				}
			} else if !strings.Contains(stderr, prefix+tt.warning) {
				t.Fatalf("stderr = %q; want %q", stderr, prefix+tt.warning)
			}

			params, err := buildScenarioParams("write", dedupeRunCmd(t))
			if err != nil {
				t.Fatalf("buildScenarioParams: %v", err)
			}
			recordEffectiveDedupe(&params)
			if scenario.RequestedDedupe(params) != requested {
				t.Fatalf("requested shape = %+v, want %+v", scenario.RequestedDedupe(params), requested)
			}
			if (params.ObjectDataDedupeEffective == nil) != (tt.effective == nil) ||
				(tt.effective != nil && *params.ObjectDataDedupeEffective != *tt.effective) {
				t.Fatalf("effective shape = %+v, want %+v", params.ObjectDataDedupeEffective, tt.effective)
			}
			raw, err := json.Marshal(maskScenarioParams(params))
			if err != nil {
				t.Fatal(err)
			}
			if recorded := strings.Contains(string(raw), `"ObjectDataDedupeEffective"`); recorded != (tt.effective != nil) {
				t.Fatalf("spt_run_params records the effective shape = %v, want %v: %s", recorded, tt.effective != nil, raw)
			}
		})
	}
}

// TestDedupePartSizeWarningUsesTheEffectiveUnit checks that a part size is judged against the
// unit the engine gets, not the one the flags set.
func TestDedupePartSizeWarningUsesTheEffectiveUnit(t *testing.T) {
	params := scenario.Params{PartSize: "5MiB", ObjectDataDedupeRatio: 3, ObjectDataDedupeUnit: "128KiB",
		ObjectDataDedupeEffective: &scenario.DedupeShape{Ratio: 3, Unit: "4MiB", Salt: scenario.FormatDedupeSalt(7)}}
	var out strings.Builder
	writeDedupePartSizeWarning(&out, params)
	if !strings.Contains(out.String(), "not a multiple of the dedupe unit 4MiB") {
		t.Fatalf("warning = %q; want one for the effective unit 4MiB", out.String())
	}
	params.ObjectDataDedupeEffective = &scenario.DedupeShape{}
	out.Reset()
	writeDedupePartSizeWarning(&out, params)
	if out.Len() != 0 {
		t.Fatalf("warning for a ratio the engine doesn't get: %q", out.String())
	}
}

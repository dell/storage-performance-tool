package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/spf13/cobra"
)

// dedupeRunCmd returns the run command of rootCmd, whose flags hold the values of the last case.
func dedupeRunCmd(t *testing.T) *cobra.Command {
	t.Helper()
	runCmd, _, err := rootCmd.Find([]string{"run"})
	if err != nil {
		t.Fatalf("find run command: %v", err)
	}
	return runCmd
}

// TestDedupeArgumentErrorsExitTwo runs each target-ratio refusal through the real rootCmd. Each
// refusal exits 2, names the setting in its message, and leaves no scenario file.
func TestDedupeArgumentErrorsExitTwo(t *testing.T) {
	const ratio = "--object-data-dedupe-ratio"
	tests := []struct {
		name     string
		extra    []string
		env      map[string]string
		contains string
	}{
		{name: "explicit ratio with explicit dedupable true", extra: []string{ratio, "3", "--object-data-dedupable=true"}, contains: "--object-data-dedupable cannot be combined with --object-data-dedupe-ratio"},
		{name: "explicit ratio with explicit dedupable false", extra: []string{ratio, "3", "--object-data-dedupable=false"}, contains: "--object-data-dedupable cannot be combined with --object-data-dedupe-ratio"},
		{name: "env ratio with env dedupable and no CLI override", env: map[string]string{constants.EnvObjectDataDedupeRatio: "3", constants.EnvObjectDataDedupable: "false"}, contains: "SPT_OBJECT_DATA_DEDUPABLE cannot be combined with SPT_OBJECT_DATA_DEDUPE_RATIO"},
		{name: "explicit unit without an active ratio", extra: []string{"--object-data-dedupe-unit", "128KiB"}, contains: "need an active --object-data-dedupe-ratio"},
		{name: "explicit salt without an active ratio", extra: []string{"--object-data-dedupe-salt", "7"}, contains: "need an active --object-data-dedupe-ratio"},
		{name: "explicit 0 with an explicit unit", extra: []string{ratio, "0", "--object-data-dedupe-unit", "128KiB"}, contains: "need an active --object-data-dedupe-ratio"},
		{name: "ratio 3:2", extra: []string{ratio, "3:2"}, contains: "--object-data-dedupe-ratio"},
		{name: "ratio abc", extra: []string{ratio, "abc"}, contains: "--object-data-dedupe-ratio"},
		{name: "ratio -1", extra: []string{ratio, "-1"}, contains: "--object-data-dedupe-ratio"},
		{name: "ratio below 1", extra: []string{ratio, "0.5"}, contains: "--object-data-dedupe-ratio"},
		{name: "unit 3KiB", extra: []string{ratio, "3", "--object-data-dedupe-unit", "3KiB"}, contains: "--object-data-dedupe-unit"},
		{name: "unit 6KiB", extra: []string{ratio, "3", "--object-data-dedupe-unit", "6KiB"}, contains: "--object-data-dedupe-unit"},
		{name: "unit 8MiB without a layer override", extra: []string{ratio, "3", "--object-data-dedupe-unit", "8MiB"}, contains: "--object-data-dedupe-unit"},
		{name: "salt -1", extra: []string{ratio, "3", "--object-data-dedupe-salt", "-1"}, contains: "--object-data-dedupe-salt"},
		{name: "salt 0b101", extra: []string{ratio, "3", "--object-data-dedupe-salt", "0b101"}, contains: "--object-data-dedupe-salt"},
		{name: "env ratio malformed under a CLI override", extra: []string{ratio, "3"}, env: map[string]string{constants.EnvObjectDataDedupeRatio: "abc"}, contains: constants.EnvObjectDataDedupeRatio},
		{name: "env unit malformed", extra: []string{ratio, "3"}, env: map[string]string{constants.EnvObjectDataDedupeUnit: "6KiB"}, contains: constants.EnvObjectDataDedupeUnit},
		{name: "env salt malformed", extra: []string{ratio, "3"}, env: map[string]string{constants.EnvObjectDataDedupeSalt: "-1"}, contains: constants.EnvObjectDataDedupeSalt},
		{name: "explicit salt 0", extra: []string{ratio, "3", "--object-data-dedupe-salt", "0"}, contains: "salt 0 means no salt"},
		{name: "env salt 0", extra: []string{ratio, "3"}, env: map[string]string{constants.EnvObjectDataDedupeSalt: "0"}, contains: constants.EnvObjectDataDedupeSalt},
		{name: "explicit empty ratio", extra: []string{ratio, ""}, contains: "--object-data-dedupe-ratio value: the value is empty"},
		{name: "explicit empty ratio over an env ratio", extra: []string{ratio, ""}, env: map[string]string{constants.EnvObjectDataDedupeRatio: "3"}, contains: "--object-data-dedupe-ratio value: the value is empty"},
		{name: "explicit empty unit", extra: []string{ratio, "3", "--object-data-dedupe-unit", ""}, contains: "--object-data-dedupe-unit value: the value is empty"},
		{name: "explicit empty salt", extra: []string{ratio, "3", "--object-data-dedupe-salt", ""}, contains: "--object-data-dedupe-salt value: the value is empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepareRootExecution(t)
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			got, stderr := runRootCase(t, s3Run("write", tt.extra...))
			if got != constants.ExitCodeArgumentError {
				t.Fatalf("exit status = %d, want %d; stderr: %q", got, constants.ExitCodeArgumentError, stderr)
			}
			if !strings.Contains(stderr, tt.contains) {
				t.Fatalf("stderr = %q, want it to contain %q", stderr, tt.contains)
			}
			if spt, _ := filepath.Glob("spt-scenario-*.js"); len(spt) > 0 {
				t.Fatalf("refused run left a scenario file: %v", spt)
			}
		})
	}
}

// TestDedupeExplicitValuesWinOverEnvironment checks the precedence rules that do not refuse: an
// explicit ratio wins over an env dedupable, and an explicit dedupable drops an env ratio with one
// notice. Both runs exit 0.
func TestDedupeExplicitValuesWinOverEnvironment(t *testing.T) {
	tests := []struct {
		name       string
		extra      []string
		env        map[string]string
		wantRatio  float64
		wantNotice string
	}{
		{name: "explicit ratio wins silently over env dedupable", extra: []string{"--object-data-dedupe-ratio", "3:1"}, env: map[string]string{constants.EnvObjectDataDedupable: "true"}, wantRatio: 3},
		{name: "explicit ratio wins silently over env dedupable false", extra: []string{"--object-data-dedupe-ratio", "3:1"}, env: map[string]string{constants.EnvObjectDataDedupable: "false"}, wantRatio: 3},
		{name: "explicit dedupable drops an env ratio with one notice", extra: []string{"--object-data-dedupable=false"}, env: map[string]string{constants.EnvObjectDataDedupeRatio: "3", constants.EnvObjectDataDedupeSalt: "7"}, wantNotice: "Ignoring SPT_OBJECT_DATA_DEDUPE_RATIO"},
		{name: "explicit 0 cancels an env ratio with env unit and salt", extra: []string{"--object-data-dedupe-ratio", "0"}, env: map[string]string{constants.EnvObjectDataDedupeRatio: "3", constants.EnvObjectDataDedupeUnit: "4KiB", constants.EnvObjectDataDedupeSalt: "7"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepareRootExecution(t)
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			got, stderr := runRootCase(t, s3Run("write", tt.extra...))
			if got != 0 {
				t.Fatalf("exit status = %d, want 0; stderr: %q", got, stderr)
			}
			if strings.Contains(stderr, "cannot be combined") {
				t.Fatalf("explicit value printed a conflict: %q", stderr)
			}
			if tt.wantNotice != "" && !strings.Contains(stderr, tt.wantNotice) {
				t.Fatalf("stderr = %q, want notice %q", stderr, tt.wantNotice)
			}
			if tt.wantNotice == "" && stderr != "" {
				t.Fatalf("silent precedence printed %q; want empty stderr", stderr)
			}
			params, err := buildScenarioParams("write", dedupeRunCmd(t))
			if err != nil {
				t.Fatalf("buildScenarioParams: %v", err)
			}
			if params.ObjectDataDedupeRatio != tt.wantRatio {
				t.Fatalf("resolved ratio = %v, want %v", params.ObjectDataDedupeRatio, tt.wantRatio)
			}
			if tt.wantRatio == 0 {
				if params.ObjectDataDedupeUnit != "" || params.ObjectDataDedupeSalt != "" {
					t.Fatalf("inactive ratio kept unit %q and salt %q; want both empty", params.ObjectDataDedupeUnit, params.ObjectDataDedupeSalt)
				}
			} else if params.ObjectDataDedupeSalt == "" {
				t.Fatalf("active ratio resolved no salt")
			}
		})
	}
}

// TestDedupeEnvRatioNoticeSilentWhenLaterValidationFails checks that the env-ignored notice waits for
// the argument checks: a run that a later check refuses prints no notice.
func TestDedupeEnvRatioNoticeSilentWhenLaterValidationFails(t *testing.T) {
	prepareRootExecution(t)
	restoreCommandFlags(t)
	t.Chdir(t.TempDir())
	t.Setenv(constants.EnvObjectDataDedupeRatio, "3")
	got, stderr := runRootCase(t, s3Run("write", "--object-data-dedupable=false", "--min-hosts", "99"))
	if got != constants.ExitCodeArgumentError {
		t.Fatalf("exit status = %d, want %d; stderr: %q", got, constants.ExitCodeArgumentError, stderr)
	}
	if strings.Contains(stderr, "Ignoring SPT_OBJECT_DATA_DEDUPE_RATIO") {
		t.Fatalf("notice printed before a later refusal: %q", stderr)
	}
}

// TestDedupeReadVerifyRefusesEveryNewFlag checks that read-verify refuses the three flags, and an
// env ratio of 0, whether they come from argv or from the environment.
func TestDedupeReadVerifyRefusesEveryNewFlag(t *testing.T) {
	tests := []struct {
		name  string
		extra []string
		env   map[string]string
	}{
		{name: "ratio argv", extra: []string{"--object-data-dedupe-ratio", "3"}},
		{name: "unit argv", extra: []string{"--object-data-dedupe-unit", "128KiB"}},
		{name: "salt argv", extra: []string{"--object-data-dedupe-salt", "7"}},
		{name: "ratio env", env: map[string]string{constants.EnvObjectDataDedupeRatio: "3"}},
		{name: "ratio 0 env", env: map[string]string{constants.EnvObjectDataDedupeRatio: "0"}},
		{name: "unit env", env: map[string]string{constants.EnvObjectDataDedupeUnit: "128KiB"}},
		{name: "salt env", env: map[string]string{constants.EnvObjectDataDedupeSalt: "7"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepareRootExecution(t)
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			args := append([]string{"run", "read-verify", "-e", probeEndpoint, "-a", "AKFAKE", "--secret-key", "SKFAKE",
				"-b", "rev-b", "--generate-only"}, tt.extra...)
			got, stderr := runRootCase(t, args)
			if got != constants.ExitCodeArgumentError {
				t.Fatalf("exit status = %d, want %d; stderr: %q", got, constants.ExitCodeArgumentError, stderr)
			}
			if !strings.Contains(stderr, "object-data-dedupe") && !strings.Contains(stderr, "SPT_OBJECT_DATA_DEDUPE") {
				t.Fatalf("refusal does not name the setting: %q", stderr)
			}
		})
	}
}

// TestDedupeRunParamsRecordRatioUnitAndSalt checks the values spt_run_params.json writes for a run
// with a fixed salt: the ratio, unit and salt as the CLI emits them.
func TestDedupeRunParamsRecordRatioUnitAndSalt(t *testing.T) {
	prepareRootExecution(t)
	restoreCommandFlags(t)
	t.Chdir(t.TempDir())
	got, stderr := runRootCase(t, s3Run("write", "--object-data-dedupe-ratio", "3:1", "--object-data-dedupe-salt", "0x1f"))
	if got != 0 {
		t.Fatalf("exit status = %d, want 0; stderr: %q", got, stderr)
	}
	params, err := buildScenarioParams("write", dedupeRunCmd(t))
	if err != nil {
		t.Fatalf("buildScenarioParams: %v", err)
	}
	raw, err := json.Marshal(maskScenarioParams(params))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]any{
		"ObjectDataDedupeRatio": 3.0,
		"ObjectDataDedupeUnit":  "128KiB",
		"ObjectDataDedupeSalt":  "0x000000000000001f",
		"ObjectDataDedupable":   true,
	} {
		if fields[key] != want {
			t.Errorf("scenarioParams.%s = %v; want %v", key, fields[key], want)
		}
	}
}

// TestDedupeDefaultsCarryTheDedupeBlock parses a run through the root command, then generates its
// defaults the way prepareRun does. An active ratio writes the item.data.dedupe block without
// dedupable; an inactive ratio writes no dedupe block.
func TestDedupeDefaultsCarryTheDedupeBlock(t *testing.T) {
	tests := []struct {
		name    string
		extra   []string
		want    []string
		notWant []string
	}{
		{
			name:    "active ratio",
			extra:   []string{"--object-data-dedupe-ratio", "3:1", "--object-data-dedupe-salt", "0x1f"},
			want:    []string{"dedupe:", "ratio: 3", "unit: 128KiB", `salt: "0x000000000000001f"`},
			notWant: []string{"dedupable"},
		},
		{
			name:    "inactive ratio",
			notWant: []string{"dedupe:", "dedupable"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepareRootExecution(t)
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			got, stderr := runRootCase(t, s3Run("write", tt.extra...))
			if got != 0 {
				t.Fatalf("exit status = %d, want 0; stderr: %q", got, stderr)
			}
			params, err := buildScenarioParams("write", dedupeRunCmd(t))
			if err != nil {
				t.Fatalf("buildScenarioParams: %v", err)
			}
			defaults, err := scenario.GenerateDefaults(params)
			if err != nil {
				t.Fatalf("GenerateDefaults: %v", err)
			}
			for _, want := range tt.want {
				if !strings.Contains(string(defaults), want) {
					t.Errorf("defaults lack %q:\n%s", want, defaults)
				}
			}
			for _, notWant := range tt.notWant {
				if strings.Contains(string(defaults), notWant) {
					t.Errorf("defaults contain %q:\n%s", notWant, defaults)
				}
			}
		})
	}
}

// TestDedupePartSizeWarning checks the warning on a run that uses the part size, and its silence
// on the runs that ignore it.
func TestDedupePartSizeWarning(t *testing.T) {
	itemsFile := filepath.Join(t.TempDir(), "items.txt")
	if err := os.WriteFile(itemsFile, []byte("obj-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		args     []string
		wantWarn bool
	}{
		{name: "multipart write with a part size not a multiple of the unit", args: s3Run("write", "--part-size", "5500000", "--object-data-dedupe-ratio", "3"), wantWarn: true},
		{name: "multipart write with a part size that is a multiple of the unit", args: s3Run("write", "--part-size", "4MiB", "--object-data-dedupe-ratio", "3")},
		{name: "mixed ignores the part size", args: s3Run("mixed", "--part-size", "5500000", "--object-data-dedupe-ratio", "3")},
		{name: "read of an items file ignores the part size", args: s3Run("read", "--items-file", itemsFile, "--part-size", "5500000", "--object-data-dedupe-ratio", "3")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prepareRootExecution(t)
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			got, stderr := runRootCase(t, tt.args)
			if got != 0 {
				t.Fatalf("exit status = %d, want 0; stderr: %q", got, stderr)
			}
			if present := strings.Contains(stderr, "not a multiple of the dedupe unit"); present != tt.wantWarn {
				t.Fatalf("warning present = %v; want %v; stderr: %q", present, tt.wantWarn, stderr)
			}
		})
	}
}

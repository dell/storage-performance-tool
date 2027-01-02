package cmd

import (
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestValidateRandomObjectsFlag(t *testing.T) {
	tests := []struct {
		name         string
		workloadType string
		flags        map[string]string
		errContains  string
	}{
		{name: "unset flag passes on any workload", workloadType: WorkloadTypeWrite},
		{name: "read accepts random objects", workloadType: WorkloadTypeRead, flags: map[string]string{flagRandomObjects: "true"}},
		{name: "read accepts an explicit false", workloadType: WorkloadTypeRead, flags: map[string]string{flagRandomObjects: "false"}},
		{
			name:         "read accepts an explicit false with shuffle",
			workloadType: WorkloadTypeRead,
			flags:        map[string]string{flagRandomObjects: "false", flagReadShuffle: "true"},
		},
		{
			name:         "read refuses random objects with shuffle",
			workloadType: WorkloadTypeRead,
			flags:        map[string]string{flagRandomObjects: "true", flagReadShuffle: "true"},
			errContains:  ErrRandomObjectsWithShuffle,
		},
		{
			name:         "mixed is told its reads are already random",
			workloadType: WorkloadTypeMixed,
			flags:        map[string]string{flagRandomObjects: "true"},
			errContains:  "already pick objects at random",
		},
		{
			name:         "mixed is told its reads are already random even set to false",
			workloadType: WorkloadTypeMixed,
			flags:        map[string]string{flagRandomObjects: "false"},
			errContains:  ErrRandomObjectsMixed,
		},
		{
			name:         "write refuses random objects set to false",
			workloadType: WorkloadTypeWrite,
			flags:        map[string]string{flagRandomObjects: "false"},
			errContains:  "--random-objects flag is not supported for write workload",
		},
		{
			name:         "write refuses random objects",
			workloadType: WorkloadTypeWrite,
			flags:        map[string]string{flagRandomObjects: "true"},
			errContains:  "--random-objects flag is not supported for write workload",
		},
		{
			name:         "read-verify refuses random objects",
			workloadType: WorkloadTypeReadVerify,
			flags:        map[string]string{flagRandomObjects: "true"},
			errContains:  "--random-objects flag is not supported for read-verify workload",
		},
		{
			name:         "delete refuses random objects",
			workloadType: WorkloadTypeDelete,
			flags:        map[string]string{flagRandomObjects: "true"},
			errContains:  "--random-objects flag is not supported for delete workload",
		},
		{
			name:         "list refuses random objects",
			workloadType: WorkloadTypeList,
			flags:        map[string]string{flagRandomObjects: "true"},
			errContains:  "--random-objects flag is not supported for list workload",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().Bool(flagReadShuffle, false, "")
			cmd.Flags().Bool(flagRandomObjects, false, "")
			for name, value := range tt.flags {
				if err := cmd.Flags().Set(name, value); err != nil {
					t.Fatalf("set %s: %v", name, err)
				}
			}

			err := validateRandomObjectsFlag(cmd, tt.workloadType)
			if tt.errContains == "" {
				if err != nil {
					t.Fatalf("validateRandomObjectsFlag() error = %v, want none", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.errContains) {
				t.Fatalf("validateRandomObjectsFlag() error = %v, want containing %q", err, tt.errContains)
			}
		})
	}
}

// spt run's own flags, validation and parameters carry --random-objects to a read, and refuse it elsewhere.
func TestRunCarriesRandomObjects(t *testing.T) {
	items := writeIgnoredFlagItems(t)
	for name, args := range map[string][]string{
		"seeded":     {"--duration", "10s", "--random-objects"},
		"items file": {"--duration", "10s", "--items-file", items, "--random-objects"},
	} {
		t.Run(name, func(t *testing.T) {
			params, _, err := ignoredFlagRun(t, "", WorkloadTypeRead, args...)
			if err != nil {
				t.Fatal(err)
			}
			if !params.ReadRandomObjects {
				t.Fatalf("ReadRandomObjects = false, want true")
			}
		})
	}

	plain, _, err := ignoredFlagRun(t, "", WorkloadTypeRead, "--duration", "10s")
	if err != nil {
		t.Fatal(err)
	}
	if plain.ReadRandomObjects {
		t.Fatalf("ReadRandomObjects = true without the flag")
	}

	if _, _, err := ignoredFlagRun(t, "", WorkloadTypeRead, "--duration", "10s", "--random-objects", "--shuffle"); err == nil ||
		!strings.Contains(err.Error(), ErrRandomObjectsWithShuffle) {
		t.Fatalf("error = %v, want %q", err, ErrRandomObjectsWithShuffle)
	}
	if _, _, err := ignoredFlagRun(t, "", WorkloadTypeWrite, "--object-count", "5", "--random-objects"); err == nil ||
		!strings.Contains(err.Error(), "--random-objects flag is not supported for write workload") {
		t.Fatalf("error = %v, want the write refusal", err)
	}
}

func TestRandomItemsIsAnExcludedEngineOverride(t *testing.T) {
	for name, paths := range map[string]map[string]struct{}{
		"integrity":         integrityExcludedEngineOverridePaths,
		"standalone delete": standaloneDeleteExcludedEngineOverridePaths,
	} {
		if _, ok := paths[normalizeEngineOverridePath("load-op-randomItems")]; !ok {
			t.Errorf("%s engine overrides must exclude load.op.randomItems", name)
		}
	}
}

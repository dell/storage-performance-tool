package scenario

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// readGoldenDir holds the read scenarios rendered before --random-objects existed.
const readGoldenDir = "testdata/read_flag_off"

// readGoldenItemsName is the only value a scenario render takes from the clock, the name of a
// temporary item list (spt-items-<unix seconds>.csv). No read template uses it today; it is
// normalized so a template that starts to can't make the comparison flaky.
var readGoldenItemsName = regexp.MustCompile(`spt-items-\d+\.csv`)

// readGoldenCases are read scenarios without --random-objects: every read template, and the read
// settings that render into the same step. They set only Params fields that predate the flag, so the
// same cases render on the commit the golden files were made from.
func readGoldenCases() map[string]Params {
	base := func(itemsFile string, cleanup bool, count int, duration string) Params {
		return Params{
			WorkloadType:  "read",
			Bucket:        "golden-bucket",
			Threads:       4,
			ObjectSize:    "10KB",
			SeedCount:     64,
			ItemsFile:     itemsFile,
			Cleanup:       cleanup,
			ObjectCount:   count,
			Duration:      duration,
			BaseTimestamp: "20260101.000000.000",
			Label:         "golden",
		}
	}
	with := func(p Params, change func(*Params)) Params {
		change(&p)
		return p
	}
	const items = "/data/items.csv"
	return map[string]Params{
		"seeded_cleanup_count":       base("", true, 500, ""),
		"seeded_cleanup_duration":    base("", true, 0, "2m"),
		"seeded_cleanup_default":     base("", true, 0, ""),
		"seeded_no_cleanup_count":    base("", false, 500, ""),
		"seeded_no_cleanup_duration": base("", false, 0, "2m"),
		"seeded_default":             base("", false, 0, ""),
		"file_cleanup_count":         base(items, true, 500, ""),
		"file_cleanup_duration":      base(items, true, 0, "2m"),
		"file_cleanup_default":       base(items, true, 0, ""),
		"file_no_cleanup_count":      base(items, false, 500, ""),
		"file_no_cleanup_duration":   base(items, false, 0, "2m"),
		"file_no_cleanup_default":    base(items, false, 0, ""),
		"file_range_fixed_offset": with(base(items, false, 500, ""), func(p *Params) {
			p.RangeSize, p.RangeOffset, p.RangeAlign = "4KB", "0", ""
		}),
		"file_range_random_offset": with(base(items, false, 500, ""), func(p *Params) {
			p.RangeSize, p.RangeOffset, p.RangeAlign = "4KB", "", "1KB"
		}),
		"seeded_shuffle": with(base("", false, 500, ""), func(p *Params) {
			p.ReadShuffle, p.ReadShuffleBatchSize = true, 128
		}),
		"file_shuffle_duration": with(base(items, false, 0, "2m"), func(p *Params) {
			p.ReadShuffle = true
		}),
		"seeded_part_size": with(base("", true, 500, ""), func(p *Params) {
			p.ObjectSize, p.PartSize = "128MB", "16MB"
		}),
	}
}

// TestReadScenarioFlagOffMatchesGolden pins the read scenarios rendered without --random-objects to
// the bytes rendered before the flag existed (testdata/read_flag_off/README.md names the commit).
//
// To regenerate, check out that commit in a temporary worktree, copy this file in, and run there:
//
//	SPT_UPDATE_GOLDEN=1 go test ./internal/scenario -run TestReadScenarioFlagOffMatchesGolden -count=1
//
// then copy its testdata/read_flag_off/*.js back. Regenerating on a later commit would pin that
// commit's output instead, and no longer prove the flag-off render unchanged.
func TestReadScenarioFlagOffMatchesGolden(t *testing.T) {
	update := os.Getenv("SPT_UPDATE_GOLDEN") == "1"
	for name, params := range readGoldenCases() {
		t.Run(name, func(t *testing.T) {
			rendered, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			got := readGoldenItemsName.ReplaceAllString(rendered, "spt-items-<TS>.csv")
			path := filepath.Join(readGoldenDir, name+".js")
			if update {
				if err := os.MkdirAll(readGoldenDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read golden file: %v (every case needs one; see this test's doc comment)", err)
			}
			if got != string(want) {
				t.Fatalf("read scenario %s differs from %s\nGot:\n%s", name, path, got)
			}
		})
	}
}

// Every golden file belongs to a case, so a case can't be dropped while its file stays behind.
func TestReadGoldenFilesAllHaveACase(t *testing.T) {
	cases := readGoldenCases()
	files, err := filepath.Glob(filepath.Join(readGoldenDir, "*.js"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(cases) {
		t.Fatalf("%d golden files for %d cases", len(files), len(cases))
	}
	for _, file := range files {
		name := filepath.Base(file)
		if _, ok := cases[name[:len(name)-len(".js")]]; !ok {
			t.Fatalf("golden file %s has no case", file)
		}
	}
}

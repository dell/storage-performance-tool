package scenario

import (
	"strings"
	"testing"
)

// randomObjectsReadOp is the read step's op settings with --random-objects: random picks, recycle off.
const randomObjectsReadOp = `"randomItems": true,
                "recycle": {
                    "mode": false
                }`

// inOrderReadOp is the read step's op settings today: no random picks, recycle on.
const inOrderReadOp = `"type": "read",
                "recycle": {
                    "mode": true
                }`

// randomObjectsCases selects each of the nine read templates once.
func randomObjectsCases() map[string]Params {
	base := func(itemsFile string, cleanup bool, count int, duration string) Params {
		return Params{
			WorkloadType: "read",
			Bucket:       "random-bucket",
			Threads:      4,
			ObjectSize:   "10KB",
			SeedCount:    64,
			ItemsFile:    itemsFile,
			Cleanup:      cleanup,
			ObjectCount:  count,
			Duration:     duration,
		}
	}
	return map[string]Params{
		"seeded cleanup count":       base("", true, 500, ""),
		"seeded cleanup duration":    base("", true, 0, "2m"),
		"seeded no cleanup count":    base("", false, 500, ""),
		"seeded no cleanup duration": base("", false, 0, "2m"),
		"seeded default":             base("", false, 0, ""),
		"file cleanup count":         base("/data/items.csv", true, 500, ""),
		"file cleanup duration":      base("/data/items.csv", true, 0, "2m"),
		"file no cleanup count":      base("/data/items.csv", false, 500, ""),
		"file no cleanup duration":   base("/data/items.csv", false, 0, "2m"),
	}
}

func TestGenerateReadScenario_RandomObjectsInEveryReadTemplate(t *testing.T) {
	for name, params := range randomObjectsCases() {
		t.Run(name, func(t *testing.T) {
			params.ReadRandomObjects = true
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			if count := strings.Count(got, `"randomItems": true`); count != 1 {
				t.Fatalf("expected one random items toggle, got %d\n%s", count, got)
			}
			if !strings.Contains(got, randomObjectsReadOp) {
				t.Fatalf("expected the read step to pick at random with recycle off\nGot:\n%s", got)
			}
			if strings.Contains(got, inOrderReadOp) {
				t.Fatalf("a random objects read must not keep recycle on\nGot:\n%s", got)
			}
			assertOnlyTheReadStepPicksAtRandom(t, got)
		})
	}
}

// assertOnlyTheReadStepPicksAtRandom checks the parsed step configs: the read step picks at random
// with recycle off, and the seed and cleanup steps carry no randomItems setting.
func assertOnlyTheReadStepPicksAtRandom(t *testing.T, script string) {
	t.Helper()
	reads := 0
	for _, config := range readStepConfigs(t, script) {
		op := stepOp(config)
		if op == nil {
			continue
		}
		if op["type"] != "read" {
			if _, ok := op["randomItems"]; ok {
				t.Fatalf("a %v step must not carry randomItems: %v", op["type"], op)
			}
			continue
		}
		reads++
		recycle, _ := op["recycle"].(map[string]any)
		if op["randomItems"] != true || recycle["mode"] != false {
			t.Fatalf("read step op = %v, want randomItems true and recycle mode false", op)
		}
	}
	if reads != 1 {
		t.Fatalf("found %d read steps, want 1", reads)
	}
}

func TestGenerateReadScenario_NoRandomObjectsByDefault(t *testing.T) {
	for name, params := range randomObjectsCases() {
		t.Run(name, func(t *testing.T) {
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			if strings.Contains(got, "randomItems") {
				t.Fatalf("expected a read without --random-objects to omit the random items toggle\nGot:\n%s", got)
			}
			if !strings.Contains(got, inOrderReadOp) {
				t.Fatalf("expected a read without --random-objects to keep recycle on\nGot:\n%s", got)
			}
		})
	}
}

func TestGenerateReadScenario_RandomObjectsKeepsTheRangePolicy(t *testing.T) {
	params := randomObjectsCases()["file no cleanup duration"]
	params.ReadRandomObjects = true
	params.RangeSize = "3"
	got, err := GenerateReadScenario(params)
	if err != nil {
		t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
	}
	if !strings.Contains(got, `"range":`) || !strings.Contains(got, randomObjectsReadOp) {
		t.Fatalf("expected a ranged random objects read\nGot:\n%s", got)
	}
}

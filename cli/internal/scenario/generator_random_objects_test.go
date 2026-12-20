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

// stepReadAhead returns a step config's load.batch.size and storage.driver.limit.queue.input, nil when unset.
func stepReadAhead(config map[string]any) (batch, queue any) {
	load, _ := config["load"].(map[string]any)
	batchConfig, _ := load["batch"].(map[string]any)
	storage, _ := config["storage"].(map[string]any)
	driver, _ := storage["driver"].(map[string]any)
	limit, _ := driver["limit"].(map[string]any)
	queueConfig, _ := limit["queue"].(map[string]any)
	return batchConfig["size"], queueConfig["input"]
}

// assertReadAhead checks that the read step, and no other step, sets the given batch size and driver
// input queue; nil means the step leaves that path to the engine defaults.
func assertReadAhead(t *testing.T, script string, wantBatch, wantQueue any) {
	t.Helper()
	for _, config := range readStepConfigs(t, script) {
		op := stepOp(config)
		if op == nil {
			continue
		}
		batch, queue := stepReadAhead(config)
		if op["type"] != "read" {
			if batch != nil || queue != nil {
				t.Fatalf("a %v step must keep the engine's batch size and driver queue, got %v and %v", op["type"], batch, queue)
			}
			continue
		}
		if batch != wantBatch || queue != wantQueue {
			t.Fatalf("read step batch size %v and driver input queue %v, want %v and %v", batch, queue, wantBatch, wantQueue)
		}
	}
}

func TestGenerateReadScenario_RandomObjectsBoundsTheReadAheadInEveryReadTemplate(t *testing.T) {
	for name, params := range randomObjectsCases() {
		t.Run(name, func(t *testing.T) {
			params.ReadRandomObjects = true
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			assertReadAhead(t, got, float64(1024), float64(1024))
		})
	}
}

func TestGenerateReadScenario_NoReadAheadBoundWithoutRandomObjects(t *testing.T) {
	for name, params := range randomObjectsCases() {
		t.Run(name, func(t *testing.T) {
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			if strings.Contains(got, `"queue"`) {
				t.Fatalf("expected a read without --random-objects to keep the engine's driver queue\nGot:\n%s", got)
			}
			assertReadAhead(t, got, nil, nil)
		})
	}
}

func TestRandomObjectsReadAheadFollowsThreads(t *testing.T) {
	for threads, want := range map[int]int{1: 1024, 64: 1024, 100: 1600, 1024: 16384, 2048: 32768, 5000: 32768} {
		batch, queue := randomObjectsReadAhead(Params{ReadRandomObjects: true, Threads: threads})
		if batch != want || queue != want {
			t.Errorf("threads %d: batch size %d and driver input queue %d, want %d", threads, batch, queue, want)
		}
	}
	if batch, queue := randomObjectsReadAhead(Params{Threads: 64}); batch != 0 || queue != 0 {
		t.Errorf("without --random-objects: batch size %d and driver input queue %d, want neither", batch, queue)
	}
}

func TestGenerateReadScenario_RandomObjectsKeepsAnOverriddenReadAheadSetting(t *testing.T) {
	cases := map[string]struct {
		overrides            []string
		wantBatch, wantQueue any
	}{
		"batch size":            {[]string{"load.batch.size=77"}, nil, float64(1024)},
		"batch map":             {[]string{"load.batch={size: 77}"}, nil, float64(1024)},
		"driver queue":          {[]string{"storage.driver.limit.queue.input=5000"}, float64(1024), nil},
		"driver queue, dashed":  {[]string{"storage-driver-limit-queue-input=5000"}, float64(1024), nil},
		"both":                  {[]string{"load.batch.size=77", "storage.driver.limit.queue.input=5000"}, nil, nil},
		"an unrelated override": {[]string{"storage.driver.threads=6"}, float64(1024), float64(1024)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			params := randomObjectsCases()["file no cleanup duration"]
			params.ReadRandomObjects = true
			params.EngineOverrides = tc.overrides
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			assertReadAhead(t, got, tc.wantBatch, tc.wantQueue)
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

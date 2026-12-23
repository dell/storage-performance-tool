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

// stepQueueInput returns a step config's storage.driver.limit.queue.input, nil when unset.
func stepQueueInput(config map[string]any) any {
	storage, _ := config["storage"].(map[string]any)
	driver, _ := storage["driver"].(map[string]any)
	limit, _ := driver["limit"].(map[string]any)
	queue, _ := limit["queue"].(map[string]any)
	return queue["input"]
}

// assertQueueInput checks that the one read step sets the given driver input queue (nil: it leaves
// the engine default), that no other step sets one, and that the script sets it nowhere else, such
// as in sharedConfig. No step may set a batch size; shuffle, which sets one, is not used here.
func assertQueueInput(t *testing.T, script string, want any) {
	t.Helper()
	reads := 0
	for _, config := range readStepConfigs(t, script) {
		op := stepOp(config)
		if op == nil {
			continue
		}
		if load, _ := config["load"].(map[string]any); load["batch"] != nil {
			t.Fatalf("a %v step must keep the engine's batch size, got %v", op["type"], load["batch"])
		}
		queue := stepQueueInput(config)
		if op["type"] != "read" {
			if queue != nil {
				t.Fatalf("a %v step must keep the engine's driver queue, got %v", op["type"], queue)
			}
			continue
		}
		reads++
		if queue != want {
			t.Fatalf("read step driver input queue %v, want %v", queue, want)
		}
	}
	if reads != 1 {
		t.Fatalf("found %d read steps, want 1", reads)
	}
	wantQueues := 0
	if want != nil {
		wantQueues = 1
	}
	if count := strings.Count(script, `"queue"`); count != wantQueues {
		t.Fatalf("the script sets a driver queue %d times, want %d\n%s", count, wantQueues, script)
	}
	if strings.Contains(script, `"batch"`) {
		t.Fatalf("the script sets a batch size\n%s", script)
	}
}

func TestGenerateReadScenario_RandomObjectsBoundsTheQueueInEveryReadTemplate(t *testing.T) {
	for name, params := range randomObjectsCases() {
		t.Run(name, func(t *testing.T) {
			params.ReadRandomObjects = true
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			assertQueueInput(t, got, float64(1024))
		})
	}
}

func TestGenerateReadScenario_NoQueueBoundWithoutRandomObjects(t *testing.T) {
	for name, params := range randomObjectsCases() {
		t.Run(name, func(t *testing.T) {
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			assertQueueInput(t, got, nil)
		})
	}
}

func TestRandomObjectsQueueInputFollowsThreads(t *testing.T) {
	for threads, want := range map[int]int{1: 1024, 64: 1024, 100: 1600, 1024: 16384, 2048: 32768, 5000: 32768} {
		if got := randomObjectsQueueInput(Params{ReadRandomObjects: true, Threads: threads}); got != want {
			t.Errorf("threads %d: driver input queue %d, want %d", threads, got, want)
		}
	}
	if got := randomObjectsQueueInput(Params{Threads: 64}); got != 0 {
		t.Errorf("without --random-objects: driver input queue %d, want none", got)
	}
}

func TestGenerateReadScenario_RandomObjectsKeepsTheQueueForSplitReads(t *testing.T) {
	cases := map[string]struct {
		params    string
		partSize  string
		overrides []string
		want      any
	}{
		"seeded read with --part-size":               {"seeded no cleanup duration", "5MiB", nil, nil},
		"seeded count read with --part-size":         {"seeded cleanup count", "5MiB", nil, nil},
		"items file ignores --part-size":             {"file no cleanup duration", "5MiB", nil, float64(1024)},
		"items file with a split threshold override": {"file no cleanup duration", "", []string{"item.data.ranges.threshold=5MiB"}, nil},
		"seeded read with a ranges map override":     {"seeded default", "", []string{"item.data.ranges={threshold: 5MiB}"}, nil},
		"dashed threshold override":                  {"file no cleanup duration", "", []string{"item-data-ranges-threshold=5MiB"}, nil},
		"unparseable threshold override":             {"file no cleanup duration", "", []string{"item.data.ranges.threshold=lots"}, nil},
		"zero threshold override does not split":     {"file no cleanup duration", "", []string{"item.data.ranges.threshold=0"}, float64(1024)},
		"zero threshold with a unit does not split":  {"seeded default", "", []string{"item.data.ranges.threshold=0B"}, float64(1024)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			params := randomObjectsCases()[tc.params]
			params.ReadRandomObjects = true
			params.PartSize = tc.partSize
			params.EngineOverrides = tc.overrides
			got, err := GenerateReadScenario(params)
			if err != nil {
				t.Fatalf("GenerateReadScenario() unexpected error: %v", err)
			}
			assertQueueInput(t, got, tc.want)
		})
	}
}

func TestGenerateReadScenario_RandomObjectsKeepsAnOverriddenQueue(t *testing.T) {
	cases := map[string]struct {
		overrides []string
		want      any
	}{
		"path":                  {[]string{"storage.driver.limit.queue.input=5000"}, nil},
		"dashed":                {[]string{"storage-driver-limit-queue-input=5000"}, nil},
		"map":                   {[]string{"storage.driver.limit={queue: {input: 5000}}"}, nil},
		"a batch size override": {[]string{"load.batch.size=77"}, float64(1024)},
		"an unrelated override": {[]string{"storage.driver.threads=6"}, float64(1024)},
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
			assertQueueInput(t, got, tc.want)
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

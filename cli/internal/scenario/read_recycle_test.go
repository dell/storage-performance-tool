package scenario

import (
	"strings"
	"testing"
)

func TestReadRecycleOverride(t *testing.T) {
	for _, tc := range []struct {
		name      string
		overrides []string
		want      bool
	}{
		{"default", nil, true},
		{"explicit", []string{"load.op.recycle.mode=false"}, false},
		{"quoted", []string{`load.op.recycle.mode="false"`}, false},
		{"dash", []string{"load-op-recycle-mode=false"}, false},
		{"map", []string{"load.op={recycle: {mode: false}}"}, false},
		{"last wins", []string{"load.op.recycle.mode=false", "load.op.recycle={mode: true}"}, true},
		{"parent replaced", []string{"load.op.recycle.mode=false", "load.op.recycle={}"}, true},
		{"unrelated", []string{"load.op.recycle.content.update=false"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, file := range []string{"", "manifest.csv"} {
				for _, cleanup := range []bool{true, false} {
					for _, limit := range []struct {
						duration string
						count    int
					}{{}, {"2s", 0}, {"", 7}} {
						p := Params{
							WorkloadType: WorkloadTypeRead, Endpoint: "http://localhost:9000",
							Bucket: "bucket", Threads: 1, ObjectSize: "10KiB", Duration: limit.duration,
							ObjectCount: limit.count, ItemsFile: file, Cleanup: cleanup, EngineOverrides: tc.overrides,
						}
						js, err := GenerateScenario(p)
						if err != nil {
							t.Fatal(err)
						}
						defaults, err := EffectiveDefaults(p)
						if err != nil {
							t.Fatal(err)
						}
						if !tc.want {
							if value, ok := configPath(defaults, "load", "op", "recycle", "mode"); !ok || (value != false && value != "false") {
								t.Fatalf("defaults mode=%v", value)
							}
						}
						js = strings.NewReplacer(
							".config(sharedConfig)", "", ".config(existingBucketsOnly)", "",
							": itemsFile", `: "items.csv"`, ": seedCount", ": 1",
							": duration", `: "2s"`, ": itemCount", ": 7", ": readCount", ": 7",
						).Replace(js)
						found := 0
						for _, cfg := range parseGeneratedScenarioConfigs(t, js) {
							kind, _ := configPath(cfg, "load", "op", "type")
							mode, set := configPath(cfg, "load", "op", "recycle", "mode")
							if kind == "read" {
								found++
								if mode != tc.want {
									t.Fatalf("file=%q cleanup=%t limit=%+v read recycle mode=%v, want %t", file, cleanup, limit, mode, tc.want)
								}
							} else if set {
								t.Fatalf("unexpected recycle mode on %v", kind)
							}
						}
						if found != 1 {
							t.Fatalf("found %d read steps", found)
						}
					}
				}
			}
		})
	}
}

// Loaded into cli/internal/scenario by generate.sh with Go's -overlay.
package scenario

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestNativeConfigFixtures(t *testing.T) {
	var fixtures []map[string]any
	for _, name := range []string{"write", "read-count", "read-duration"} {
		p := Params{
			WorkloadType: "read", ItemsFile: "/work/items.csv", Bucket: "example-bucket",
			Endpoint: "https://store.example.org:9443", AccessKey: "fixture-user", SecretKey: "fixture-secret",
			Threads: 4, ObjectSize: "4KB", ObjectCount: 12, BaseTimestamp: "20261216.120000.000",
		}
		switch name {
		case "write":
			p.WorkloadType, p.ItemsFile, p.Prefix = "write", "", "part-"
		case "read-duration":
			p.ObjectCount, p.Duration = 0, "30s"
		}
		defaults, err := EffectiveDefaults(p)
		if err != nil {
			t.Fatal(err)
		}
		script, err := GenerateScenario(p)
		if err != nil {
			t.Fatal(err)
		}
		// Run only these generated fixture scripts. Stub the engine and the inter-phase pause.
		cmd := exec.Command("node", "-")
		cmd.Stdin = strings.NewReader(`
const print = () => {};
const java = {lang: {ProcessBuilder: class {
    inheritIO(){return this} start(){return this} waitFor(){}
}}};
const configs = [];
const Load = {config(c){configs.push(c);return this}, run(){console.log(JSON.stringify(configs))}};
const ReadLoad = Load;
` + script)
		data, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		var overlays []map[string]any
		if err := json.Unmarshal(data, &overlays); err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, map[string]any{"name": name, "overlays": append([]map[string]any{defaults}, overlays...)})
	}
	data, err := json.MarshalIndent(fixtures, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("NATIVE_CONFIG_FIXTURES"), append(data, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
}

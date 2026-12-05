package cmd

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

// A run's metadata records whether its reads picked objects at random, so runs can be compared later.
func TestRunMetadataRecordsRandomObjects(t *testing.T) {
	for _, want := range []bool{true, false} {
		encoded, err := json.Marshal(runMetadata{ScenarioParams: scenario.Params{ReadRandomObjects: want}})
		if err != nil {
			t.Fatalf("marshal run metadata: %v", err)
		}
		field := `"ReadRandomObjects":false`
		if want {
			field = `"ReadRandomObjects":true`
		}
		if !strings.Contains(string(encoded), field) {
			t.Fatalf("run metadata must record %s\nGot: %s", field, encoded)
		}
	}
}

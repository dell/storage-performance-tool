// Injected into the shipped Go CLI with go test -overlay.
package cmd

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

func TestRustSizes(t *testing.T) {
	var sizes []string
	if err := json.Unmarshal([]byte(os.Getenv("SPT_SIZE_CASES")), &sizes); err != nil {
		t.Fatal(err)
	}
	results := make(map[string]bool)
	for _, s := range sizes {
		params := scenario.Params{WorkloadType: WorkloadTypeWrite, ObjectSize: s}
		results[s] = validateEngineFormatFlags(params, "") == nil
	}
	data, err := json.Marshal(results)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(os.Getenv("SPT_SIZE_OUT"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

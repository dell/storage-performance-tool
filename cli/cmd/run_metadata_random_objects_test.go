package cmd

import (
	"encoding/json"
	"strings"
	"testing"
)

// A run's metadata records whether its reads picked objects at random, so runs can be compared later:
// from the parsed flags, through the run's parameters, to the metadata the run writes.
func TestRunMetadataRecordsRandomObjects(t *testing.T) {
	items := writeIgnoredFlagItems(t)
	for _, test := range []struct {
		name  string
		args  []string
		field string
	}{
		{name: "with the flag", args: []string{"--items-file", items, "--random-objects"}, field: `"ReadRandomObjects":true`},
		{name: "set to false", args: []string{"--items-file", items, "--random-objects=false"}, field: `"ReadRandomObjects":false`},
		{name: "without the flag", args: []string{"--items-file", items}, field: `"ReadRandomObjects":false`},
	} {
		t.Run(test.name, func(t *testing.T) {
			params, _, err := ignoredFlagRun(t, "", WorkloadTypeRead, append([]string{"--duration", "10s"}, test.args...)...)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(buildRunMetadata(runMetadataInput{WorkloadType: WorkloadTypeRead, Params: params}))
			if err != nil {
				t.Fatalf("marshal run metadata: %v", err)
			}
			if !strings.Contains(string(encoded), test.field) {
				t.Fatalf("run metadata must record %s\nGot: %s", test.field, encoded)
			}
		})
	}
}

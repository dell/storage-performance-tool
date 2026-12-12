package scenario

import (
	"strings"
	"testing"
)

// TestActiveRatioNeverWritesDedupable builds params the resolver never produces: an active ratio
// with ObjectDataDedupable false. The defaults must write the dedupe block and no dedupable.
func TestActiveRatioNeverWritesDedupable(t *testing.T) {
	params := Params{
		WorkloadType: "write", Endpoint: "http://minio:9000", AccessKey: "testkey",
		SecretKey: "testsecret", Bucket: "testbucket", Threads: 4, ObjectDataDedupable: false,
		ObjectDataDedupeRatio: 3, ObjectDataDedupeUnit: "128KiB", ObjectDataDedupeSalt: "0x000000000000001f",
	}
	defaults, err := GenerateDefaults(params)
	if err != nil {
		t.Fatalf("GenerateDefaults: %v", err)
	}
	raw := string(defaults)
	if !strings.Contains(raw, "dedupe:") || !strings.Contains(raw, "ratio: 3") {
		t.Errorf("defaults lack the dedupe block:\n%s", raw)
	}
	if strings.Contains(raw, "dedupable") {
		t.Errorf("active ratio output must not contain dedupable:\n%s", raw)
	}
}

// Injected into the Go scenario package with go test -overlay.
package scenario

import (
	"os"
	"testing"
)

func TestRustPair(t *testing.T) {
	p := Params{WorkloadType: "write", Threads: 4, ObjectSize: "4KB", ObjectCount: 17, Bucket: "fixture", SaveItems: true, Label: "pair", BaseTimestamp: "20261216.120000.000"}
	script, err := GenerateWriteScenario(p)
	if err != nil {
		t.Fatal(err)
	}
	p.WorkloadType = "read"
	p.ReadPhasePauseSeconds = 1
	p.ObjectCount = 43
	p.ItemsFile = "/tmp/out/log/pair-001-20261216.120000.000-create/items.csv"
	r, err := GenerateReadScenario(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(os.Getenv("OUT"), []byte(script+"\n"+r), 0600); err != nil {
		t.Fatal(err)
	}
}

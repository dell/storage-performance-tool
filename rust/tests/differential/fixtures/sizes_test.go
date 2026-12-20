// Injected into the Go sizeparse package with go test -overlay.
package sizeparse

import (
	"encoding/json"
	"os"
	"testing"
)

func TestRustSizes(t *testing.T) {
	var sizes []string
	if err := json.Unmarshal([]byte(os.Getenv("SPT_SIZE_CASES")), &sizes); err != nil {
		t.Fatal(err)
	}
	results := make(map[string]int64)
	for _, s := range sizes {
		n, err := Parse(s)
		if err != nil {
			n = -1
		}
		results[s] = n
	}
	data, err := json.Marshal(results)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(os.Getenv("SPT_SIZE_OUT"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

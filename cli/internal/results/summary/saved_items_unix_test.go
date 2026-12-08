//go:build unix

package summary

import (
	"context"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
)

func TestLoadSavedItemsDoesNotBlockOnAFIFO(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, savedItemsStepID+"."+constants.ResultsArtifactSuffixItems)
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan *SavedItems, 1)
	go func() { done <- loadSavedItems(context.Background(), dir, savedItemsManifest(fileStatusOK, "")) }()
	select {
	case got := <-done:
		if !got.Saved || got.ReadError == "" {
			t.Fatalf("loadSavedItems() = %+v, want a read error", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("loadSavedItems blocked on a FIFO items.csv")
	}
}

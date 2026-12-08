package summary

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/results"
)

const savedItemsReadBufferBytes = 256 * 1024

// SavedItems is what the fetch kept of a step's items.csv when --save-items was requested.
type SavedItems struct {
	Saved     bool
	FetchErr  string
	Rows      int64
	ReadError string
}

// loadSavedItems reads a step's items.csv entry from index.json and counts its newline-terminated
// rows in constant memory, so a partial last line is not a row.
func loadSavedItems(ctx context.Context, runDir string, step *results.StepManifest) *SavedItems {
	entry := findArtifactEntry(step, constants.ResultsArtifactSuffixItems)
	if entry == nil {
		return &SavedItems{}
	}
	if entry.Status != fileStatusOK {
		return &SavedItems{FetchErr: strings.TrimSpace(entry.Error)}
	}
	rows, err := countSavedItemRows(ctx, runDir, entry.Name)
	if errors.Is(err, os.ErrNotExist) {
		return &SavedItems{}
	}
	if err != nil {
		return &SavedItems{Saved: true, ReadError: err.Error()}
	}
	return &SavedItems{Saved: true, Rows: rows}
}

func countSavedItemRows(ctx context.Context, runDir, name string) (int64, error) {
	root, err := os.OpenRoot(runDir)
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	// Only a regular file: opening a named pipe here would hold up the summary.
	info, err := root.Stat(name)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%s is not a regular file", name)
	}
	file, err := root.Open(name)
	if err != nil {
		return 0, err
	}
	defer func() { _ = file.Close() }()
	buf := make([]byte, savedItemsReadBufferBytes)
	var rows int64
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return rows, err
			}
		}
		n, readErr := file.Read(buf)
		rows += int64(bytes.Count(buf[:n], []byte{'\n'}))
		if errors.Is(readErr, io.EOF) {
			return rows, nil
		}
		if readErr != nil {
			return rows, readErr
		}
	}
}

// savedItemsWarning names a CREATE step of a --save-items run whose items.csv was not saved, could
// not be read, or holds fewer rows than the step's successful CREATE operations. The count comes
// from metrics.total.csv or, for a suppressed single-part step, operation.lifecycle.csv. It never
// changes the exit code.
func savedItemsWarning(label string, params *RunParams, step *StepData, operation string, metrics *PhaseMetrics) string {
	if params == nil || !params.ScenarioParams.SaveItems || step == nil || step.SavedItems == nil {
		return ""
	}
	if !strings.EqualFold(operation, reportOperationCreate) &&
		(step.Limits == nil || step.Limits.OpType != seedOperationCreate) {
		return ""
	}
	var creates int64
	known := false
	switch {
	case metrics != nil:
		creates, known = metrics.SuccessCount, true
	case step.MetricsSuppressed && step.Lifecycle != nil && step.Lifecycle.CountsKnown &&
		step.Limits != nil && !step.Limits.Multipart:
		creates, known = step.Lifecycle.Total.Accepted, true
	}
	saved := step.SavedItems
	switch {
	case !saved.Saved:
		text := fmt.Sprintf("%s: --save-items was requested, but %s was not saved", label, constants.ResultsArtifactSuffixItems)
		if saved.FetchErr != "" {
			text += fmt.Sprintf(" (%s)", saved.FetchErr)
		}
		if known {
			text += fmt.Sprintf("; the step had %s successful CREATE operations", formatInt(creates))
		}
		return text
	case saved.ReadError != "":
		return fmt.Sprintf("%s: --save-items was requested, but %s could not be read: %s",
			label, constants.ResultsArtifactSuffixItems, saved.ReadError)
	case known && saved.Rows < creates:
		return fmt.Sprintf("%s: %s has %s rows, fewer than the step's %s successful CREATE operations (%s missing)",
			label, constants.ResultsArtifactSuffixItems, formatInt(saved.Rows), formatInt(creates), formatInt(creates-saved.Rows))
	}
	return ""
}

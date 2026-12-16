package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/internal/results/summary"
)

// traceSink is the trace file a final summary is appended to.
type traceSink interface {
	io.WriteCloser
	Sync() error
}

type summaryTraceWriter struct {
	output io.Writer
	trace  traceSink
	// regular marks a trace that is a regular file. Only a regular file is synced: a device such as
	// /dev/null or NUL, a tty or a pipe has nothing to flush, and each platform rejects its sync with
	// a different error.
	regular  bool
	traceErr error
}

func newSummaryTraceWriter(output io.Writer, tracePath string) (*summaryTraceWriter, error) {
	trace, err := os.OpenFile(tracePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) // #nosec G304 -- validated local trace path
	if err != nil {
		return nil, err
	}
	return newSummaryTraceFileWriter(output, trace), nil
}

// newSummaryTraceFileWriter appends the summary written to output to an open trace file.
func newSummaryTraceFileWriter(output io.Writer, trace *os.File) *summaryTraceWriter {
	if output == nil {
		output = io.Discard
	}
	info, err := trace.Stat()
	return &summaryTraceWriter{output: output, trace: trace, regular: err == nil && info.Mode().IsRegular()}
}

func (w *summaryTraceWriter) Write(p []byte) (int, error) {
	n, err := w.output.Write(p)
	if err != nil {
		return n, err
	}
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	if w.traceErr == nil {
		traceN, traceErr := w.trace.Write(p)
		if traceErr != nil {
			w.traceErr = traceErr
		} else if traceN != len(p) {
			w.traceErr = io.ErrShortWrite
		}
	}
	return len(p), nil
}

func (w *summaryTraceWriter) Flush() {
	if flusher, ok := w.output.(interface{ Flush() }); ok {
		flusher.Flush()
	}
	if w.traceErr == nil && w.regular {
		if err := w.trace.Sync(); !syncUnsupported(err) {
			w.traceErr = err
		}
	}
}

// syncUnsupported reports the Sync error of a regular file on a file system that has no sync. Its
// writes were not lost. errors.ErrUnsupported also matches syscall.ENOTSUP, EOPNOTSUPP and ENOSYS
// on Unix, and ERROR_NOT_SUPPORTED on Windows (syscall.Errno.Is).
func syncUnsupported(err error) bool {
	return errors.Is(err, errors.ErrUnsupported)
}

func (w *summaryTraceWriter) Close() error {
	w.Flush()
	return w.trace.Close()
}

func (w *summaryTraceWriter) Err() error {
	return w.traceErr
}

func usesCompactSummaryOutput(out io.Writer) bool {
	switch typed := out.(type) {
	case *summaryMessageWriter:
		return true
	case *summaryTraceWriter:
		return usesCompactSummaryOutput(typed.output)
	default:
		return false
	}
}

// generateRunSummary loads run artifacts from runDir, produces a summary report file,
// and writes a console-friendly snippet to out. end is how the run ended, which the
// artifacts do not say. Non-fatal errors are logged and returned so callers can
// surface warnings without aborting the workflow.
func generateRunSummary(ctx context.Context, runDir string, out io.Writer, end summary.RunEnd) (*summary.RunSummary, error) {
	loader := summary.NewLoader()
	runData, err := loader.Load(ctx, runDir)
	if err != nil {
		return nil, fmt.Errorf("load results: %w", err)
	}
	runData.End = end
	agg, err := summary.Aggregate(runData)
	if err != nil {
		return nil, fmt.Errorf("aggregate summary: %w", err)
	}
	fullRenderer := summary.NewRenderer(summary.RenderOptions{MaxWidth: 110})
	fullReport := fullRenderer.FullReport(agg)
	var snippet string
	if usesCompactSummaryOutput(out) {
		compactRenderer := summary.NewRenderer(summary.RenderOptions{MaxWidth: 72})
		snippet = compactRenderer.CompactSnippet(agg)
	} else {
		snippetRenderer := summary.NewRenderer(summary.RenderOptions{MaxWidth: 100})
		snippet = snippetRenderer.ConsoleSnippet(agg)
	}
	if out != nil {
		if _, writeErr := io.WriteString(out, snippet); writeErr != nil {
			logging.LogError("auto-results", "write summary snippet", writeErr)
		}
	}
	fileName := fmt.Sprintf(constants.ResultsSummaryFilePattern, agg.RunID)
	filePath := filepath.Join(runDir, fileName)
	if err := writeAtomic(filePath, []byte(fullReport), 0o644); err != nil {
		return agg, fmt.Errorf("write report: %w", err)
	}
	if out != nil {
		if _, writeErr := fmt.Fprintf(out, "Auto-results: summary saved to %s\n", filePath); writeErr != nil {
			logging.LogError("auto-results", "write summary path", writeErr)
		}
	}
	if flusher, ok := out.(interface{ Flush() }); ok {
		flusher.Flush()
	}
	return agg, nil
}

func writeAtomic(path string, data []byte, perm os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".summary-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename temp file: %w", err)
	}
	return nil
}

// summaryRunEnd is how the run ended, for summary warnings that only fit a run the engine
// ended on its own. It judges the run as resolveOrdinaryRunError does: the tracker of a LIST that
// does not wait for the engine's final state returns once its step files are stable, so a finished
// run can still read RUNNING or no state, and only a stop or failure it saw, a tracker error, or a
// run this CLI ended keeps a run from counting as completed. Every other run's tracker returns at
// the engine's final state.
func summaryRunEnd(outcome *autoResultsOutcome) summary.RunEnd {
	switch {
	case outcome == nil:
		return summary.RunEndUnknown
	case outcome.AutoTerminated:
		return summary.RunEndAutoTerminated
	case outcome.Interrupted || outcome.TrackerErr != nil:
		// Interrupted is recorded on its own: a terminal reconciliation after the shutdown
		// clears TrackerErr when it sees the engine finish.
		return summary.RunEndInterrupted
	case outcome.Tracker == nil:
		return summary.RunEndUnknown
	}
	switch outcome.Tracker.FinalState {
	case constants.StateFailed, constants.StateStopped:
		// FAILED, or STOPPED by something other than this CLI.
		return summary.RunEndFailed
	default:
		// COMPLETED; IDLE on an engine without /run state; RUNNING or none when the tracker
		// returned on stable step files.
		return summary.RunEndCompleted
	}
}

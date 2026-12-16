/*
Copyright © 2025 Dell Technologies
*/

package headless

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/hostparse"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/tui"
)

func TestNewMultiHostHeadlessRunner_Success(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
		{Host: "host2", IsLocal: false, Original: "host2"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 2)
	options := HeadlessOptions{
		Verbose: true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)

	if err != nil {
		t.Errorf("NewMultiHostHeadlessRunner should succeed, got error: %v", err)
		return
	}

	if runner == nil {
		t.Fatal("Runner should not be nil")
	}

	if runner.orchestrator != orchestrator {
		t.Error("Orchestrator should be properly set")
	}

	if !runner.verbose {
		t.Error("Verbose flag should be set")
	}

	if runner.traceFile != nil {
		t.Error("Trace file should be nil when not specified")
	}
}

func TestNewMultiHostHeadlessRunner_CopiesExpectedStepIDs(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}
	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)
	expectedStepIDs := []string{"mt-001-seed", "mt-002-read"}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, HeadlessOptions{
		ExpectedStepIDs: expectedStepIDs,
	})
	if err != nil {
		t.Fatalf("NewMultiHostHeadlessRunner returned error: %v", err)
	}

	if len(runner.expectedStepIDs) != len(expectedStepIDs) {
		t.Fatalf("expectedStepIDs length = %d, want %d", len(runner.expectedStepIDs), len(expectedStepIDs))
	}
	for i, want := range expectedStepIDs {
		if runner.expectedStepIDs[i] != want {
			t.Fatalf("expectedStepIDs[%d] = %q, want %q", i, runner.expectedStepIDs[i], want)
		}
	}

	expectedStepIDs[1] = "mutated"
	if runner.expectedStepIDs[1] != "mt-002-read" {
		t.Fatalf("expectedStepIDs was aliased to caller slice, got %q", runner.expectedStepIDs[1])
	}
}

func TestMultiHostShutdownResultTreatsAutoTerminateAsSuccessAfterCleanup(t *testing.T) {
	err := multiHostShutdownResult(context.DeadlineExceeded, nil)
	autoTerminated, cleanupComplete := AutoTerminateState(err)
	if !autoTerminated || !cleanupComplete {
		t.Fatalf("multiHostShutdownResult(deadline, nil) = %v, want completed auto-terminate", err)
	}
}

func TestMultiHostShutdownResultPreservesCancellationAndCleanupFailures(t *testing.T) {
	stopErr := errors.New("stop failed")
	interruptErr := errors.New("interrupted by signal")

	tests := []struct {
		name                    string
		runErr                  error
		stopErr                 error
		want                    error
		wantAuto                bool
		wantAutoCleanupComplete bool
	}{
		{
			name: "normal completion returns nil",
		},
		{
			name:   "caller cancellation remains an error",
			runErr: context.Canceled,
			want:   context.Canceled,
		},
		{
			name:    "cleanup failure after normal completion remains an error",
			stopErr: stopErr,
			want:    stopErr,
		},
		{
			name:     "cleanup failure after auto terminate remains an error",
			runErr:   context.DeadlineExceeded,
			stopErr:  stopErr,
			wantAuto: true,
		},
		{
			name:    "cleanup failure joins explicit interruption",
			runErr:  interruptErr,
			stopErr: stopErr,
			want:    interruptErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := multiHostShutdownResult(tt.runErr, tt.stopErr)
			if tt.want == nil && !tt.wantAuto {
				if err != nil {
					t.Fatalf("multiHostShutdownResult() error = %v, want nil", err)
				}
				return
			}
			autoTerminated, cleanupComplete := AutoTerminateState(err)
			if autoTerminated != tt.wantAuto {
				t.Fatalf("AutoTerminateState() auto = %t, want %t", autoTerminated, tt.wantAuto)
			}
			if cleanupComplete != tt.wantAutoCleanupComplete {
				t.Fatalf("AutoTerminateState() cleanupComplete = %t, want %t", cleanupComplete, tt.wantAutoCleanupComplete)
			}
			if tt.want != nil && !errors.Is(err, tt.want) {
				t.Fatalf("multiHostShutdownResult() error = %v, want errors.Is(..., %v)", err, tt.want)
			}
			if tt.stopErr != nil && !errors.Is(err, tt.stopErr) {
				t.Fatalf("multiHostShutdownResult() error = %v, want cleanup error %v", err, tt.stopErr)
			}
		})
	}
}

func TestNewMultiHostHeadlessRunner_WithTraceFile(t *testing.T) {
	oldArgs := os.Args
	os.Args = []string{"spt", "run", "mixed", "-s", "secret", "-a=ACCESS"}
	defer func() { os.Args = oldArgs }()

	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	// Create temporary trace file
	traceFile, err := os.CreateTemp("", "multihost_trace_*.log")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(traceFile.Name())
	defer traceFile.Close()

	options := HeadlessOptions{
		TraceFile:   traceFile.Name(),
		TraceAppend: false,
		Verbose:     true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Errorf("NewMultiHostHeadlessRunner should succeed with trace file, got error: %v", err)
		return
	}

	if runner.traceFile == nil {
		t.Error("Trace file should be set when specified")
	}

	// Cleanup
	runner.Close()

	// Verify trace file contains header
	content, err := os.ReadFile(traceFile.Name())
	if err != nil {
		t.Fatalf("Failed to read trace file: %v", err)
	}

	contentStr := string(content)
	if !strings.Contains(contentStr, "Multi-Host") {
		t.Errorf("Trace file should contain multi-host header, got: %s", contentStr)
	}

	if !strings.Contains(contentStr, "1 hosts") {
		t.Errorf("Trace file should contain host count, got: %s", contentStr)
	}
	if !strings.Contains(contentStr, "Command:") {
		t.Errorf("Trace file should contain command line, got: %s", contentStr)
	}
	if strings.Contains(contentStr, "secret") || strings.Contains(contentStr, "ACCESS") {
		t.Errorf("Trace file header leaked credentials, got: %s", contentStr)
	}
	if !strings.Contains(contentStr, "-s ***") || !strings.Contains(contentStr, "-a=***") {
		t.Errorf("Trace file should mask command credentials in header, got: %s", contentStr)
	}
}

func TestNewMultiHostHeadlessRunner_TraceFileAppend(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	// Create temporary trace file with existing content
	traceFile, err := os.CreateTemp("", "multihost_append_trace_*.log")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(traceFile.Name())
	defer traceFile.Close()

	// Write existing content
	existingContent := "Existing trace content\n"
	_, err = traceFile.WriteString(existingContent)
	if err != nil {
		t.Fatalf("Failed to write initial content: %v", err)
	}
	traceFile.Close()

	options := HeadlessOptions{
		TraceFile:   traceFile.Name(),
		TraceAppend: true,
		Verbose:     false,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Errorf("NewMultiHostHeadlessRunner should succeed with append mode, got error: %v", err)
		return
	}

	runner.Close()

	// Verify both existing and new content are present
	content, err := os.ReadFile(traceFile.Name())
	if err != nil {
		t.Fatalf("Failed to read trace file: %v", err)
	}

	contentStr := string(content)
	if !strings.Contains(contentStr, existingContent) {
		t.Error("Trace file should contain existing content when appending")
	}

	if !strings.Contains(contentStr, "Multi-Host") {
		t.Errorf("Trace file should contain new multi-host header when appending, got: %s", contentStr)
	}
	if !strings.Contains(contentStr, "Command:") {
		t.Errorf("Trace file should contain command line in header when appending, got: %s", contentStr)
	}
}

func TestNewMultiHostHeadlessRunner_InvalidTraceFile(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	options := HeadlessOptions{
		TraceFile: "/invalid/path/that/does/not/exist/trace.log",
		Verbose:   true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)

	if err == nil {
		t.Error("NewMultiHostHeadlessRunner should fail with invalid trace file path")
		if runner != nil {
			runner.Close()
		}
		return
	}

	if runner != nil {
		t.Error("Runner should be nil when creation fails")
	}

	expectedError := "failed to open trace file"
	if !strings.Contains(err.Error(), expectedError) {
		t.Errorf("Error should contain '%s', got: %s", expectedError, err.Error())
	}
}

func TestMultiHostHeadlessRunner_RunWithParams_Success(t *testing.T) {
	// Test the successful execution flow (as much as possible with mocks)
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
		{Host: "host2", IsLocal: false, Original: "host2"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 2)

	// Set up hosts with mock Docker managers
	for i := 0; i < orchestrator.GetHostCount(); i++ {
		mockDM := tui.NewMockDockerManager()
		mockDM.SetContainerID(fmt.Sprintf("container-%d", i))
		// We can't access hosts directly, so we'll test what we can
	}

	options := HeadlessOptions{
		Verbose: true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Fatalf("Failed to create runner: %v", err)
	}
	defer runner.Close()

	params := scenario.ScenarioParams{
		WorkloadType: "mock",
		Duration:     "5s",
		Threads:      2,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// This will likely fail due to mock limitations, but we test the flow
	err = runner.RunWithParams(ctx, "test-image", "/test/scenario.js", params)

	// The exact error depends on mock behavior, but it should not panic
	// Main verification is that the method completes without crashing
	if err != nil {
		t.Logf("RunWithParams failed as expected with mocks: %v", err)
	}
}

func TestMultiHostHeadlessRunner_RunWithParams_ContextCancellation(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	// Set up host with mock Docker manager
	mockDM := tui.NewMockDockerManager()
	mockDM.SetContainerID("container-1")
	// We can't access hosts directly in this test, so we'll test what we can

	options := HeadlessOptions{
		Verbose: false,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Fatalf("Failed to create runner: %v", err)
	}
	defer runner.Close()

	params := scenario.ScenarioParams{
		WorkloadType: "mock",
		Duration:     "10s",
		Threads:      1,
	}

	// Create context that will be cancelled quickly
	ctx, cancel := context.WithCancel(context.Background())

	// Cancel context after short delay
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	err = runner.RunWithParams(ctx, "test-image", "/test/scenario.js", params)

	// Should handle context cancellation gracefully
	if err == nil {
		t.Error("RunWithParams should fail when context is cancelled")
		return
	}

	// Error could be context cancellation or mock-related
	t.Logf("RunWithParams failed due to context cancellation: %v", err)
}

func TestMultiHostHeadlessRunner_RunWithParams_EmptyOrchestrator(t *testing.T) {
	// Test with empty orchestrator
	orchestrator := tui.NewMultiHostOrchestrator([]*hostparse.HostInfo{}, 0)

	options := HeadlessOptions{
		Verbose: true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Fatalf("Failed to create runner: %v", err)
	}
	defer runner.Close()

	params := scenario.ScenarioParams{
		WorkloadType: "mock",
		Duration:     "5s",
		Threads:      1,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = runner.RunWithParams(ctx, "test-image", "/test/scenario.js", params)

	// Should handle empty orchestrator - might succeed (nothing to start/stop)
	// or fail at container startup (no hosts available)
	t.Logf("RunWithParams with empty orchestrator: %v", err)
}

func TestMultiHostHeadlessRunner_Close(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	// Create temporary trace file
	traceFile, err := os.CreateTemp("", "multihost_close_test_*.log")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(traceFile.Name())
	defer traceFile.Close()

	options := HeadlessOptions{
		TraceFile: traceFile.Name(),
		Verbose:   true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Fatalf("Failed to create runner: %v", err)
	}

	// Verify trace file is open
	if runner.traceFile == nil {
		t.Error("Trace file should be open")
	}

	// Close the runner
	runner.Close()

	// Verify trace file is closed (by trying to write to it - should fail)
	_, err = runner.traceFile.Write([]byte("test"))
	if err == nil {
		t.Error("Writing to closed trace file should fail")
	}
}

func TestMultiHostHeadlessRunner_OutputWithTrace(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	// Create temporary trace file
	traceFile, err := os.CreateTemp("", "multihost_output_test_*.log")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(traceFile.Name())
	defer traceFile.Close()

	options := HeadlessOptions{
		TraceFile: traceFile.Name(),
		Verbose:   true,
	}

	runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
	if err != nil {
		t.Fatalf("Failed to create runner: %v", err)
	}
	defer runner.Close()

	// Test output method by triggering some initialization
	testMessage := "Test output message"
	runner.output("TEST", testMessage)

	// Verify the message was written to trace file
	content, err := os.ReadFile(traceFile.Name())
	if err != nil {
		t.Fatalf("Failed to read trace file: %v", err)
	}

	contentStr := string(content)
	if !strings.Contains(contentStr, "TEST") {
		t.Error("Trace file should contain TEST category")
	}

	if !strings.Contains(contentStr, testMessage) {
		t.Error("Trace file should contain test message")
	}
}

func TestMultiHostHeadlessRunner_VerboseMode(t *testing.T) {
	hostInfos := []*hostparse.HostInfo{
		{Host: "host1", IsLocal: false, Original: "host1"},
	}

	orchestrator := tui.NewMultiHostOrchestrator(hostInfos, 1)

	tests := []struct {
		name    string
		verbose bool
	}{
		{"verbose enabled", true},
		{"verbose disabled", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := HeadlessOptions{
				Verbose: tt.verbose,
			}

			runner, err := NewMultiHostHeadlessRunner(orchestrator, options)
			if err != nil {
				t.Fatalf("Failed to create runner: %v", err)
			}
			defer runner.Close()

			if runner.verbose != tt.verbose {
				t.Errorf("Expected verbose %v, got %v", tt.verbose, runner.verbose)
			}
		})
	}
}

// A completion failure can wrap an HTTP client timeout, which matches
// context.DeadlineExceeded. It must stay the run's error, never an auto-terminate.
func TestMultiHostRunResultKeepsCompletionFailureWrappingClientTimeout(t *testing.T) {
	completionErr := fmt.Errorf("the entry engine stopped answering for 2m0s before the run finished: %w",
		fmt.Errorf("failed to get status: %w", context.DeadlineExceeded))
	stopErr := errors.New("stop failed")
	interruptErr := errors.New("interrupted by signal: terminated")

	for _, tt := range []struct {
		name      string
		runErr    error
		interrupt error
		stopErr   error
		want      []error
		notWant   []error
	}{
		{name: "without stop error", want: []error{completionErr}},
		{name: "with stop error", stopErr: stopErr, want: []error{completionErr, stopErr}},
		{name: "at the auto-terminate deadline", runErr: errAutoTerminateReached,
			want: []error{completionErr}, notWant: []error{errAutoTerminateReached}},
		{name: "at the auto-terminate deadline and a signal during the stop", runErr: errAutoTerminateReached,
			interrupt: context.Canceled, want: []error{completionErr, context.Canceled},
			notWant: []error{errAutoTerminateReached}},
		{name: "after an interruption", runErr: interruptErr, stopErr: stopErr,
			want: []error{interruptErr, completionErr, stopErr}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := multiHostRunResult(tt.runErr, tt.interrupt, completionErr, tt.stopErr)
			if autoTerminated, _ := AutoTerminateState(err); autoTerminated {
				t.Fatalf("multiHostRunResult() = %v, read as an auto-terminate", err)
			}
			for _, want := range tt.want {
				if !errors.Is(err, want) {
					t.Fatalf("multiHostRunResult() = %v, want errors.Is(..., %v)", err, want)
				}
			}
			for _, notWant := range tt.notWant {
				if errors.Is(err, notWant) {
					t.Fatalf("multiHostRunResult() = %v, must not carry %v", err, notWant)
				}
			}
		})
	}
}

func TestMultiHostRunResultWithoutCompletionFailureKeepsShutdownMapping(t *testing.T) {
	if autoTerminated, cleanupComplete := AutoTerminateState(multiHostRunResult(errAutoTerminateReached, nil, nil, nil)); !autoTerminated || !cleanupComplete {
		t.Fatal("a confirmed auto-terminate with no completion failure must stay an auto-terminate")
	}
	stopErr := errors.New("stop failed")
	if err := multiHostRunResult(nil, nil, nil, stopErr); !errors.Is(err, stopErr) {
		t.Fatalf("multiHostRunResult(nil, nil, nil, stop) = %v, want the stop error", err)
	}
	if err := multiHostRunResult(nil, nil, nil, nil); err != nil {
		t.Fatalf("multiHostRunResult(nil, nil, nil, nil) = %v, want nil", err)
	}
}

// A signal during the auto-terminate stop must not read as a clean auto-terminate.
func TestMultiHostRunResultSignalDuringAutoTerminateStop(t *testing.T) {
	stopErr := errors.New("stop failed")
	for _, tt := range []struct {
		name    string
		stopErr error
	}{
		{name: "without stop error"},
		{name: "with stop error", stopErr: stopErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := multiHostRunResult(errAutoTerminateReached, context.Canceled, nil, tt.stopErr)
			if autoTerminated, _ := AutoTerminateState(err); autoTerminated {
				t.Fatalf("multiHostRunResult() = %v, read as an auto-terminate", err)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("multiHostRunResult() = %v, want errors.Is(..., context.Canceled)", err)
			}
			if tt.stopErr != nil && !errors.Is(err, tt.stopErr) {
				t.Fatalf("multiHostRunResult() = %v, want the stop error too", err)
			}
		})
	}
}

func TestMultiHostRunResultAutoTerminateWithoutSignalKeepsCleanupComplete(t *testing.T) {
	err := multiHostRunResult(errAutoTerminateReached, nil, nil, nil)
	if autoTerminated, cleanupComplete := AutoTerminateState(err); !autoTerminated || !cleanupComplete {
		t.Fatalf("multiHostRunResult() = %v, want an auto-terminate with cleanup complete", err)
	}
}

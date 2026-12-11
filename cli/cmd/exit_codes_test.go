package cmd

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// restoreCommandFlags snapshots every flag of rootCmd and its subcommands, so one case's
// parsed values do not leak into the next case that runs the same rootCmd.
func restoreCommandFlags(t *testing.T) {
	t.Helper()
	type saved struct {
		flag    *pflag.Flag
		value   string
		slice   []string
		isSlice bool
		changed bool
	}
	var flags []saved
	var commands []*cobra.Command
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		commands = append(commands, c)
		for _, set := range []*pflag.FlagSet{c.Flags(), c.PersistentFlags()} {
			set.VisitAll(func(f *pflag.Flag) {
				s := saved{flag: f, value: f.Value.String(), changed: f.Changed}
				if sv, ok := f.Value.(pflag.SliceValue); ok {
					s.slice, s.isSlice = sv.GetSlice(), true
				}
				flags = append(flags, s)
			})
		}
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(rootCmd)
	t.Cleanup(func() {
		for _, s := range flags {
			if s.isSlice {
				if sv, ok := s.flag.Value.(pflag.SliceValue); ok {
					_ = sv.Replace(s.slice)
				}
			} else {
				_ = s.flag.Value.Set(s.value)
			}
			s.flag.Changed = s.changed
		}
		// Execution cancels the context it was given, and cobra keeps that context on every
		// subcommand, so a later test that calls a subcommand's RunE would see it canceled.
		for _, c := range commands {
			c.SetContext(nil)
		}
		rootCmd.SetArgs(nil)
	})
}

// prepareRootExecution isolates what executing the shared rootCmd reads and writes: logging
// globals, the environment defaults and the testing flag, all restored when the test ends.
func prepareRootExecution(t *testing.T) {
	t.Helper()
	isolateLoggingGlobals(t)
	clearEnvDefaultsTestEnv(t)
	prevTesting := isTesting
	isTesting = true
	t.Cleanup(func() { isTesting = prevTesting })
}

// TestExecuteCommandCodeExitsTwoForArgumentErrors runs each argument error through the real
// rootCmd and checks the process exit code. None of these cases reaches a launch.
func TestExecuteCommandCodeExitsTwoForArgumentErrors(t *testing.T) {
	prepareRootExecution(t)
	const credentials = "--access-key k --secret-key s -e http://127.0.0.1:9"
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"extra argument to version", []string{"version", "extra"}, constants.ExitCodeArgumentError},
		{"extra argument to results", []string{"results", "extra"}, constants.ExitCodeArgumentError},
		{"extra argument to completion bash", []string{"completion", "bash", "extra"}, constants.ExitCodeArgumentError},
		{"unknown command with a run flag", []string{"rum", "write", "--threads", "4"}, constants.ExitCodeArgumentError},
		{"unknown command and flag", []string{"bogus", "--bogus-flag"}, constants.ExitCodeArgumentError},
		{"unknown flag on status", []string{"status", "--bogus"}, constants.ExitCodeArgumentError},
		{"update check with output", []string{"update", "--check", "--output", "x"}, constants.ExitCodeArgumentError},
		{"unknown flag on update", []string{"update", "--bogus"}, constants.ExitCodeArgumentError},
		{"unknown workload type", []string{"run", "bogus"}, constants.ExitCodeArgumentError},
		{"duplicate bucket names from the flag", []string{"run", "write", "--buckets", "dup-one,dup-one", credentials}, constants.ExitCodeArgumentError},
		{"replay source with an unsupported scheme", []string{"replay", "--from", "ftp://127.0.0.1/archive.tgz"}, constants.ExitCodeArgumentError},
		{"invalid status host list", []string{"status", "--test-hosts", ",,"}, constants.ExitCodeArgumentError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			rootCmd.SetArgs(tc.args)
			if got := executeCommandCode(rootCmd, tc.args); got != tc.want {
				t.Fatalf("exit status = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestExecuteCommandCodeKeepsExitOneAndZeroOutsideArgumentErrors runs the controls that must keep
// their codes: a file the user named that cannot be read, a fetch that fails, and two successful
// informational commands.
func TestExecuteCommandCodeKeepsExitOneAndZeroOutsideArgumentErrors(t *testing.T) {
	prepareRootExecution(t)
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"version prints build metadata", []string{"version"}, 0},
		{"help for an unknown topic is not an error", []string{"help", "bogus"}, 0},
		{"unreadable buckets file", []string{"run", "write", "--buckets-file", "missing-buckets.txt", "--access-key", "k", "--secret-key", "s", "-e", "http://127.0.0.1:9"}, constants.ExitCodeWorkloadFailure},
		{"replay archive cannot be fetched", []string{"replay", "--from", "http://127.0.0.1:1/archive.tgz"}, constants.ExitCodeWorkloadFailure},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			rootCmd.SetArgs(tc.args)
			if got := executeCommandCode(rootCmd, tc.args); got != tc.want {
				t.Fatalf("exit status = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestArgumentErrorClassesErrorsAsExitTwo(t *testing.T) {
	if got := argumentError(nil); got != nil {
		t.Fatalf("argumentError(nil) = %v, want nil", got)
	}

	cause := errors.New("cause")
	plain := argumentError(fmt.Errorf("--api-port abc: %w", cause))
	var exitErr *ExitCodeError
	if !errors.As(plain, &exitErr) || exitErr.Code != constants.ExitCodeArgumentError {
		t.Fatalf("plain error = %#v, want an ExitCodeError with code %d", plain, constants.ExitCodeArgumentError)
	}
	if exitErr.Msg != "--api-port abc: cause" {
		t.Fatalf("message = %q, want the original message", exitErr.Msg)
	}
	if !errors.Is(plain, cause) {
		t.Fatal("wrapped error does not unwrap to its cause")
	}

	kept := argumentError(&ExitCodeError{Code: constants.ExitCodeIntegrityCorruption, Msg: "corrupt"})
	if !errors.As(kept, &exitErr) || exitErr.Code != constants.ExitCodeIntegrityCorruption {
		t.Fatalf("existing exit code = %#v, want code %d kept", kept, constants.ExitCodeIntegrityCorruption)
	}

	joined := argumentError(fmt.Errorf("outer: %w", &ExitCodeError{Code: constants.ExitCodeWorkloadFailure, Msg: "inner"}))
	if !errors.As(joined, &exitErr) || exitErr.Code != constants.ExitCodeWorkloadFailure {
		t.Fatalf("wrapped exit code = %#v, want code %d kept", joined, constants.ExitCodeWorkloadFailure)
	}
}

func TestFileErrorClassesErrorsAsExitOneUnlessAlreadyCoded(t *testing.T) {
	var exitErr *ExitCodeError
	plain := fileError(errors.New("--buckets-file b.txt cannot be read"))
	if !errors.As(plain, &exitErr) || exitErr.Code != constants.ExitCodeWorkloadFailure {
		t.Fatalf("plain file error = %#v, want code %d", plain, constants.ExitCodeWorkloadFailure)
	}

	argument := fileError(argumentError(errors.New("--buckets-file needs a file path")))
	if !errors.As(argument, &exitErr) || exitErr.Code != constants.ExitCodeArgumentError {
		t.Fatalf("argument error inside a file read = %#v, want code %d kept", argument, constants.ExitCodeArgumentError)
	}
	if fileError(nil) != nil {
		t.Fatal("fileError(nil) is not nil")
	}
}

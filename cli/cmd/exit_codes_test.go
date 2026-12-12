package cmd

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// probeEndpoint is a closed local port: nothing the argument cases reach ever connects to it.
const probeEndpoint = "http://127.0.0.1:9"

// s3Run returns a run of workload with the probe's S3 flags. --generate-only keeps a case that
// passes its checks from launching anything.
func s3Run(workload string, extra ...string) []string {
	args := []string{"run", workload, "-e", probeEndpoint, "-a", "AKFAKE", "--secret-key", "SKFAKE",
		"-b", "rev-b", "--duration", "10s", "--generate-only"}
	return append(args, extra...)
}

// restoreCommandFlags snapshots every flag, annotation and silence setting of rootCmd and its
// subcommands, so one case's parsed values do not leak into the next case that runs the same rootCmd.
func restoreCommandFlags(t *testing.T) {
	t.Helper()
	type saved struct {
		flag    *pflag.Flag
		value   string
		slice   []string
		isSlice bool
		changed bool
	}
	type savedCommand struct {
		cmd           *cobra.Command
		args          cobra.PositionalArgs
		annotations   map[string]string
		silenceUsage  bool
		silenceErrors bool
	}
	var flags []saved
	var commands []savedCommand
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		commands = append(commands, savedCommand{
			cmd: c, args: c.Args, annotations: maps.Clone(c.Annotations),
			silenceUsage: c.SilenceUsage, silenceErrors: c.SilenceErrors,
		})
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
			c.cmd.SetContext(nil)
			c.cmd.Args = c.args
			c.cmd.Annotations = c.annotations
			c.cmd.SilenceUsage = c.silenceUsage
			c.cmd.SilenceErrors = c.silenceErrors
		}
		rootCmd.SetArgs(nil)
		rootCmd.SetErr(nil)
	})
}

// prepareRootExecution isolates what executing the shared rootCmd reads and writes: the home
// directory (so $HOME/.env is not loaded), logging globals, the environment defaults and the
// testing flag, all restored when the test ends.
func prepareRootExecution(t *testing.T) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	isolateLoggingGlobals(t)
	clearEnvDefaultsTestEnv(t)
	prevTesting := isTesting
	isTesting = true
	t.Cleanup(func() { isTesting = prevTesting })
}

// runRootCase runs args through the real rootCmd and returns the exit code and what cobra and the
// commands printed to stderr.
func runRootCase(t *testing.T, args []string) (int, string) {
	t.Helper()
	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetArgs(args)
	code := executeCommandCode(rootCmd, args)
	return code, stderr.String()
}

// TestExecuteCommandCodeExitsTwoForArgumentErrors runs each argument error through the real
// rootCmd and checks the process exit code and the message the user reads. None of these cases
// reaches a launch, a host probe or Docker.
func TestExecuteCommandCodeExitsTwoForArgumentErrors(t *testing.T) {
	prepareRootExecution(t)
	const duplicateBuckets = "dup-one,dup-one"
	badBucketsFile := filepath.Join(t.TempDir(), "buckets.txt")
	if err := os.WriteFile(badBucketsFile, []byte("good-one\nbad name\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	const verifyPoolFlags = "--use-rdma --interfaces eth0 -e http://127.0.0.1:9 --object-size 1MB"
	tests := []struct {
		name     string
		args     []string
		env      map[string]string
		want     int
		contains string
	}{
		{"extra argument to version", []string{"version", "extra"}, nil, constants.ExitCodeArgumentError, "unknown command"},
		{"extra argument to results", []string{"results", "extra"}, nil, constants.ExitCodeArgumentError, "unknown command"},
		{"extra argument to completion bash", []string{"completion", "bash", "extra"}, nil, constants.ExitCodeArgumentError, "unknown command"},
		{"extra argument to update", []string{"update", "extra"}, nil, constants.ExitCodeArgumentError, `unknown command "extra" for "spt update"`},
		{"extra argument to verify", []string{"verify", "extra"}, nil, constants.ExitCodeArgumentError, `unknown command "extra" for "spt verify"`},
		{"unknown command with a run flag", []string{"rum", "write", "--threads", "4"}, nil, constants.ExitCodeArgumentError, `unknown command "rum"`},
		{"unknown command and flag", []string{"bogus", "--bogus-flag"}, nil, constants.ExitCodeArgumentError, `unknown command "bogus"`},
		{"unknown flag on status", []string{"status", "--bogus"}, nil, constants.ExitCodeArgumentError, "unknown flag: --bogus"},
		{"update check with output", []string{"update", "--check", "--output", "x"}, nil, constants.ExitCodeArgumentError, "--check cannot be combined with --output"},
		{"unknown flag on update", []string{"update", "--bogus"}, nil, constants.ExitCodeArgumentError, "unknown flag: --bogus"},
		{"unknown workload type", []string{"run", "bogus"}, nil, constants.ExitCodeArgumentError, "invalid workload type: bogus"},
		{"invalid log level", []string{"--log-level", "bogus", "version"}, nil, constants.ExitCodeArgumentError, "invalid log level: bogus"},
		{"duplicate bucket names from the flag",
			[]string{"run", "write", "--access-key", "k", "--secret-key", "s", "-e", probeEndpoint, "--buckets", duplicateBuckets},
			nil, constants.ExitCodeArgumentError, "dup-one"},
		{"duplicate bucket names from S3_BUCKETS",
			[]string{"run", "write", "--access-key", "k", "--secret-key", "s", "-e", probeEndpoint},
			map[string]string{constants.EnvS3Buckets: duplicateBuckets}, constants.ExitCodeArgumentError, "dup-one"},
		{"replay source with an unsupported scheme", []string{"replay", "--from", "ftp://127.0.0.1/archive.tgz"}, nil, constants.ExitCodeArgumentError, "ftp"},
		{"invalid status host list", []string{"status", "--test-hosts", ",,"}, nil, constants.ExitCodeArgumentError, "invalid test hosts"},
		{"status api port not a number", []string{"status", "--api-port", "abc"}, nil, constants.ExitCodeArgumentError, "--api-port must be between 1 and 65535"},
		{"status api port out of range", []string{"status", "--api-port", "70000"}, nil, constants.ExitCodeArgumentError, "--api-port must be between 1 and 65535"},
		{"run negative min hosts", []string{"run", "mock", "--duration", "10s", "--generate-only", "--min-hosts=-3"}, nil, constants.ExitCodeArgumentError, "min-hosts must be at least 1"},

		// Run argument checks that used to exit 1.
		{"read with a bad range size", s3Run("read", "--range-size", "bogus"), nil, constants.ExitCodeArgumentError, "--range-size: invalid size"},
		{"range size on a write", s3Run("write", "--range-size", "1MB"), nil, constants.ExitCodeArgumentError, "--range-size supports only the read workload"},
		{"s3 driver", s3Run("write", "--s3-driver", "bogus"), nil, constants.ExitCodeArgumentError, "invalid --s3-driver value"},
		{"s3 driver from the environment", s3Run("write"), map[string]string{constants.EnvS3Driver: "bogus"}, constants.ExitCodeArgumentError, "invalid --s3-driver value"},
		{"checksum", s3Run("write", "--checksum", "bogus"), nil, constants.ExitCodeArgumentError, "invalid --checksum value"},
		{"endpoint selection", s3Run("write", "--endpoint-selection", "bogus"), nil, constants.ExitCodeArgumentError, "--endpoint-selection must be"},
		{"prefix shards below zero", s3Run("write", "--prefix-shards", "-2"), nil, constants.ExitCodeArgumentError, "--prefix-shards must be non-negative"},
		{"bucket count zero", s3Run("write", "--bucket-count", "0"), nil, constants.ExitCodeArgumentError, "--bucket-count must be between 1 and 1000"},
		{"engine override sets the NIC set", []string{"run", "mock", "--duration", "10s", "--engine-override", "storage-net-interfaces=eth0", "--generate-only"}, nil, constants.ExitCodeArgumentError, "storage.net.interfaces"},
		{"rdma copy threads zero", s3Run("write", "--s3-driver", "rdma", "--rdma-copy-threads", "0"), nil, constants.ExitCodeArgumentError, "--rdma-copy-threads"},
		{"rdma threshold", s3Run("write", "--s3-driver", "rdma", "--rdma-threshold", "bogus"), nil, constants.ExitCodeArgumentError, "--rdma-threshold"},
		{"run test hosts empty entries", []string{"run", "mock", "--duration", "10s", "--test-hosts", ",,", "--generate-only"}, nil, constants.ExitCodeArgumentError, "invalid test hosts"},
		{"HOSTS environment empty entries", []string{"run", "mock", "--duration", "10s", "--generate-only"}, map[string]string{constants.EnvHosts: ",,"}, constants.ExitCodeArgumentError, "invalid test hosts"},
		{"tables target file size", []string{"run", "tables", "-e", probeEndpoint, "-a", "AKFAKE", "--secret-key", "SKFAKE", "--table-bucket", "tb", "--target-file-size", "bogus", "--generate-only"}, nil, constants.ExitCodeArgumentError, "invalid --target-file-size"},
		{"tables compaction timeout", []string{"run", "tables", "-e", probeEndpoint, "-a", "AKFAKE", "--secret-key", "SKFAKE", "--table-bucket", "tb", "--compaction-timeout", "bogus", "--generate-only"}, nil, constants.ExitCodeArgumentError, "invalid --compaction-timeout"},
		{"run rdma pool shortfall", s3Run("write", "--rdma-pool-shortfall", "bogus"), nil, constants.ExitCodeArgumentError, "--rdma-pool-shortfall must be"},
		{"run interfaces without host networking", s3Run("write", "--interfaces", "eth0", "--network-mode", "bridge"), nil, constants.ExitCodeArgumentError, "--interfaces needs --network-mode host"},
		{"run interfaces from the environment without host networking", s3Run("write", "--network-mode", "bridge"), map[string]string{constants.EnvInterfaces: "eth0"}, constants.ExitCodeArgumentError, "SPT_INTERFACES"},
		{"run rdma device with a NIC set", s3Run("write", "--s3-driver", "rdma", "--interfaces", "eth0", "--rdma-device", "mlx5_0"), nil, constants.ExitCodeArgumentError, "cannot be combined"},

		// Verify pre-launch checks: none reaches the verifier, Docker or a host.
		{"verify bad network mode", []string{"verify", "--network-mode", "bogus"}, nil, constants.ExitCodeArgumentError, "network-mode must be"},
		{"verify test hosts empty entries", []string{"verify", "--test-hosts", ",,"}, nil, constants.ExitCodeArgumentError, "invalid host specification"},
		{"verify min hosts above the host count", []string{"verify", "--min-hosts", "5"}, nil, constants.ExitCodeArgumentError, "min-hosts (5) cannot be greater than total hosts (1)"},
		{"verify negative min hosts", []string{"verify", "--min-hosts=-1"}, nil, constants.ExitCodeArgumentError, "min-hosts must be at least 1"},
		{"verify host interfaces for an unknown host", []string{"verify", "--host-interfaces", "nosuchhost=eth0"}, nil, constants.ExitCodeArgumentError, "--host-interfaces"},
		{"verify host interfaces from the environment", []string{"verify"}, map[string]string{constants.EnvHostInterfaces: "nosuchhost=eth0"}, constants.ExitCodeArgumentError, "SPT_HOST_INTERFACES"},
		{"verify interfaces without host networking", []string{"verify", "--interfaces", "eth0", "--network-mode", "bridge"}, nil, constants.ExitCodeArgumentError, "--interfaces needs --network-mode host"},
		{"verify interfaces without endpoints", []string{"verify", "--interfaces", "eth0"}, nil, constants.ExitCodeArgumentError, "--interfaces needs the S3 endpoints"},
		{"verify interfaces with a bad endpoint scheme", []string{"verify", "--interfaces", "eth0", "-e", "ftp://127.0.0.1:9"}, nil, constants.ExitCodeArgumentError, "ftp"},
		{"verify interfaces from the environment without host networking", []string{"verify", "--network-mode", "bridge"}, map[string]string{constants.EnvInterfaces: "eth0"}, constants.ExitCodeArgumentError, "--interfaces needs --network-mode host"},
		{"verify rdma pool shortfall", strings.Fields("verify " + verifyPoolFlags + " --rdma-pool-shortfall bogus"), nil, constants.ExitCodeArgumentError, "rdma-pool-shortfall must be"},
		{"verify rdma threshold", strings.Fields("verify " + verifyPoolFlags + " --rdma-threshold bogus"), nil, constants.ExitCodeArgumentError, "--rdma-threshold"},

		// Bad --buckets-file content is a file error, which exits 1. The file replaces -b, which conflicts with it.
		{"buckets file with a bad name", []string{"run", "write", "-e", probeEndpoint, "-a", "AKFAKE", "--secret-key", "SKFAKE",
			"--duration", "10s", "--generate-only", "--buckets-file", badBucketsFile}, nil, constants.ExitCodeWorkloadFailure,
			`--buckets-file: bucket name 2 "bad name" must not contain whitespace`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			restoreCommandFlags(t)
			clearEnvDefaultsTestEnv(t)
			t.Chdir(t.TempDir())
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			got, stderr := runRootCase(t, tc.args)
			if got != tc.want {
				t.Fatalf("exit status = %d, want %d; stderr: %q", got, tc.want, stderr)
			}
			if !strings.Contains(stderr, tc.contains) {
				t.Fatalf("stderr = %q, want it to contain %q", stderr, tc.contains)
			}
			if spt, _ := filepath.Glob("spt-scenario-*.js"); len(spt) > 0 {
				t.Fatalf("argument error left a scenario file behind: %v", spt)
			}
		})
	}
}

// TestRunArgumentErrorsLeaveNoScenarioFile checks that a startup-argument error is found before the
// scenario bundle is prepared, so nothing is written to the working directory.
func TestRunArgumentErrorsLeaveNoScenarioFile(t *testing.T) {
	prepareRootExecution(t)
	restoreCommandFlags(t)
	t.Chdir(t.TempDir())
	got, stderr := runRootCase(t, []string{"run", "mock", "--duration", "10s", "--service-threads", "-1", "--generate-only"})
	if got != constants.ExitCodeArgumentError {
		t.Fatalf("exit status = %d, want %d; stderr: %q", got, constants.ExitCodeArgumentError, stderr)
	}
	if spt, _ := filepath.Glob("spt-scenario-*.js"); len(spt) > 0 {
		t.Fatalf("scenario bundle written before the argument check: %v", spt)
	}
}

// TestExecuteCommandCodeKeepsExitOneAndZeroOutsideArgumentErrors runs the controls that must keep
// their codes: a file the user named that cannot be read, a fetch that fails, and informational
// commands that succeed.
func TestExecuteCommandCodeKeepsExitOneAndZeroOutsideArgumentErrors(t *testing.T) {
	prepareRootExecution(t)
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"version prints build metadata", []string{"version"}, 0},
		{"help for an unknown topic is not an error", []string{"help", "bogus"}, 0},
		{"log file in a missing directory", []string{"--log-file", "/nonexistent-dir/x.log", "version"}, constants.ExitCodeWorkloadFailure},
		{"unreadable buckets file", []string{"run", "write", "-e", probeEndpoint, "-a", "AKFAKE", "--secret-key", "SKFAKE",
			"--duration", "10s", "--generate-only", "--buckets-file", "missing-buckets.txt"}, constants.ExitCodeWorkloadFailure},
		{"replay archive cannot be fetched", []string{"replay", "--from", "http://127.0.0.1:1/archive.tgz"}, constants.ExitCodeWorkloadFailure},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			restoreCommandFlags(t)
			t.Chdir(t.TempDir())
			if got, _ := runRootCase(t, tc.args); got != tc.want {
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

	wrapped := argumentError(fmt.Errorf("outer: %w", &ExitCodeError{Code: constants.ExitCodeWorkloadFailure, Msg: "inner"}))
	if !errors.As(wrapped, &exitErr) || exitErr.Code != constants.ExitCodeWorkloadFailure {
		t.Fatalf("wrapped exit code = %#v, want code %d kept", wrapped, constants.ExitCodeWorkloadFailure)
	}

	joined := argumentError(errors.Join(errors.New("first"), &ExitCodeError{Code: constants.ExitCodeIntegrityCorruption, Msg: "corrupt"}))
	if !errors.As(joined, &exitErr) || exitErr.Code != constants.ExitCodeIntegrityCorruption {
		t.Fatalf("joined exit code = %#v, want code %d kept", joined, constants.ExitCodeIntegrityCorruption)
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

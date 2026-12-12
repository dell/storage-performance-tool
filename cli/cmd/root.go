/*
Copyright © 2025 Dell Technologies
*/

// Package cmd implements the command-line interface for spt.
// It provides the root command and all subcommands for the application.
package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/dell/storage-performance-tool/cli/internal/buildinfo"
	"github.com/dell/storage-performance-tool/cli/internal/config"
	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/tui"
	"github.com/spf13/cobra"
)

// isTesting is a global variable to indicate if the application is running in test mode.
// This is used to prevent the TUI from starting during unit tests.
var isTesting bool

// Logging configuration variables
var (
	Logger    *slog.Logger
	debug     bool
	logLevel  string
	logFile   string
	logAppend bool
)

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:   "spt",
	Short: "A CLI wrapper for the Spt benchmarking tool for S3-compatible storage.",
	Long: `spt is a command-line interface (CLI) wrapper designed to simplify the use of the Spt benchmarking tool for S3-compatible storage.

It provides a user-friendly interface to execute various benchmark tests (e.g., write, read, mixed, delete, list, tables) against S3 endpoints, manage Spt Docker images, and inspect test results.

Exit codes:
  0   success
  1   run, start or scenario failure, a file that cannot be read, or an unreachable host
  2   argument error: an unknown command or flag, a bad or missing value, or a conflicting flag
  10  an update is available (update --check)
  20  integrity corruption found by verification`,
	SilenceUsage: true, // Don't auto-print usage on runtime errors
	PersistentPreRunE: func(_ *cobra.Command, _ []string) error {
		// Load .env files before logger so flags/env fallbacks can read them.
		// Local .env overrides $HOME/.env; neither overrides existing OS env.
		// Errors are non-fatal; they will be logged after logger init.
		res := config.LoadDotEnv()

		// Initialize logger after env is available
		if err := initializeLogger(); err != nil {
			return err
		}

		// Log .env loading summary (no values)
		if len(res.LoadedFiles) > 0 {
			logging.GetLogger().Info("loaded .env", "files", res.LoadedFiles)
		}
		for _, e := range res.Errors {
			logging.GetLogger().Warn(".env parse warning", "error", e.Error())
		}
		return nil
	},
	Run: func(cmd *cobra.Command, args []string) {
		if !isTesting && len(args) == 0 && cmd.Flags().ArgsLenAtDash() == -1 {
			if err := tui.StartTUI(); err != nil {
				cmd.PrintErrf("Error starting TUI: %v\n", err)
				os.Exit(1)
			}
		}
	},
}

// ExitCodeError carries a specific process exit code for command failures.
type ExitCodeError struct {
	Code  int
	Msg   string
	Cause error
}

func (e *ExitCodeError) Error() string {
	return e.Msg
}

func (e *ExitCodeError) Unwrap() error {
	return e.Cause
}

// Execute adds all child commands to the root command and sets flags appropriately.
// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() {
	os.Exit(executeRoot())
}

func executeRoot() int {
	return executeCommandCode(rootCmd, os.Args[1:])
}

func executeCommandCode(cmd *cobra.Command, args []string) int {
	ctx, stop := signal.NotifyContext(commandContext(cmd), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd.InitDefaultCompletionCmd()
	if completion, _, err := cmd.Find([]string{"completion"}); err == nil && completion.Name() == "completion" {
		for _, shell := range completion.Commands() {
			if shell.Annotations[argumentArgsAnnotation] != "" {
				continue
			}
			check := shell.Args
			if check == nil {
				check = cobra.NoArgs
			}
			shell.Args = argumentArgs(check)
			if shell.Annotations == nil {
				shell.Annotations = map[string]string{}
			}
			shell.Annotations[argumentArgsAnnotation] = "true"
		}
	}
	err := cmd.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	var exitErr *ExitCodeError
	if errors.As(err, &exitErr) {
		return exitErr.Code
	}
	// cmd.Find reports an unknown command without matching message text.
	if _, _, findErr := cmd.Find(args); findErr != nil {
		return constants.ExitCodeArgumentError
	}
	return 1
}

// argumentError classes err as a command-line argument error, which exits 2. An error that already
// carries an exit code keeps it, found through errors.As, so joined errors keep their code. Any other
// error is wrapped with its message and cause unchanged.
func argumentError(err error) error {
	if err == nil {
		return nil
	}
	var exitErr *ExitCodeError
	if errors.As(err, &exitErr) {
		return err
	}
	return &ExitCodeError{Code: constants.ExitCodeArgumentError, Msg: err.Error(), Cause: err}
}

// fileError classes err as a failure of a file the user named, which exits 1. An error that already
// carries an exit code keeps it, so an argument error inside the file's read stays 2.
func fileError(err error) error {
	if err == nil {
		return nil
	}
	var exitErr *ExitCodeError
	if errors.As(err, &exitErr) {
		return err
	}
	return &ExitCodeError{Code: constants.ExitCodeWorkloadFailure, Msg: err.Error(), Cause: err}
}

// argumentArgsAnnotation marks a command whose positional-argument check argumentArgs already wraps.
const argumentArgsAnnotation = "spt-argument-args"

// argumentArgs wraps a cobra positional-argument check so its failure exits 2.
func argumentArgs(check cobra.PositionalArgs) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		return argumentError(check(cmd, args))
	}
}

func commandContext(cmd *cobra.Command) context.Context {
	if cmd != nil {
		if ctx := cmd.Context(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

// initializeLogger sets up the slog logger based on command-line flags
func initializeLogger() error {
	// If debug flag is set, override log level
	if debug {
		logLevel = "debug"
	}

	// Parse log level
	var level slog.Level
	switch logLevel {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return argumentError(fmt.Errorf("invalid log level: %s", logLevel))
	}

	// Open log file
	flags := os.O_CREATE | os.O_WRONLY
	if logAppend {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}

	// #nosec G304: Accept user-specified log file path for CLI logging.
	file, err := os.OpenFile(logFile, flags, 0600)
	if err != nil {
		return fmt.Errorf("failed to open log file: %w", err)
	}

	// Create handler with options
	opts := &slog.HandlerOptions{
		Level: level,
	}

	// Create text handler for file output
	handler := slog.NewTextHandler(file, opts)

	// Create logger
	Logger = slog.New(handler)

	// Set the logger in the logging package
	logging.SetLogger(Logger)

	// Log initial message
	Logger.Info("spt starting",
		"version", buildinfo.Version,
		"git_commit", buildinfo.Commit,
		"build_date", buildinfo.BuildDate,
		"log_level", logLevel,
		"log_file", logFile,
		"log_append", logAppend)

	return nil
}

func init() {
	// Here you will define your flags and configuration settings.
	// Cobra supports persistent flags, which, if defined here,
	// will be global for your application.

	// Logging flags
	rootCmd.PersistentFlags().BoolVar(&debug, "debug", false, "Run in debug mode (alias for --log-level debug)")
	rootCmd.PersistentFlags().StringVar(&logLevel, "log-level", "info", "Log level (debug, info, warn, error)")
	rootCmd.PersistentFlags().StringVar(&logFile, "log-file", "spt.log", "Log file path")
	rootCmd.PersistentFlags().BoolVar(&logAppend, "log-append", false, "Append to existing log file (default is to create new)")

	// Cobra also supports local flags, which will only run
	// when this action is called directly.
	rootCmd.Flags().BoolP("toggle", "t", false, "Help message for toggle")

	rootCmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error { return argumentError(err) })

	rootCmd.Version = buildinfo.Version
	rootCmd.SetVersionTemplate(fmt.Sprintf("spt version: %s\ncommit: %s\nbuilt: %s\n", buildinfo.Version, buildinfo.Commit, buildinfo.BuildDate))
}

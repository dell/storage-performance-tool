package cmd

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/config"
	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/engineinfo"
	"github.com/dell/storage-performance-tool/cli/internal/hostparse"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/internal/replay"
	"github.com/dell/storage-performance-tool/cli/internal/runcontrol"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/tui"
	"github.com/dell/storage-performance-tool/cli/tui/headless"
	"github.com/spf13/cobra"
)

var replayCmd = &cobra.Command{
	Use:          "replay",
	Short:        "Import archived run artifacts and generate an equivalent replay workload.",
	Args:         argumentArgs(cobra.NoArgs),
	SilenceUsage: true,
	PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
		_ = config.LoadDotEnv()
		if err := initializeLogger(); err != nil {
			return err
		}
		return argumentError(applyEnvDefaultsToRunFlags(cmd))
	},
	RunE: runReplay,
}

var (
	newReplaySingleHostOrchestrator = tui.NewMultiHostOrchestratorWithRMI
	newReplayMultiHostOrchestrator  = tui.NewMultiHostOrchestratorWithRMI
	startReplayRemoteHeadless       = headless.StartHeadlessModeWithOrchestratorContent
	startReplayRemoteTUI            = tui.StartTUIWithMultiHostRunOptions
	startReplayLocalHeadless        = headless.StartHeadlessModeWithScenarioContentAndParams
	startReplayLocalTUI             = tui.StartTUIWithScenarioRunOptions
	startReplayAutoResultsMonitor   = startAutoResultsMonitor
	newReplayRunID                  = func() int64 { return time.Now().UnixMilli() }
	confirmReplayLaunchCommand      = func(out io.Writer) error { return confirmReplayLaunch(out, os.OpenFile) }
	shouldReplayRunHeadless         = shouldRunHeadless
	connectReplayOrchestrator       = func(ctx context.Context, orchestrator *tui.MultiHostOrchestrator) error {
		return orchestrator.ConnectHosts(ctx)
	}
	newReplayEngineIdentityCollector = func() engineinfo.FleetCollector {
		return engineinfo.NewCollector(engineinfo.NewClient())
	}
	replayLocalEnginePlan       = localRunEngineParticipants
	replayDistributedEnginePlan = distributedRunEngineParticipants
)

func runReplay(cmd *cobra.Command, _ []string) error {
	generateOnly, _ := cmd.Flags().GetBool("generate-only")
	sourceURL, _ := cmd.Flags().GetString("from")
	if strings.TrimSpace(sourceURL) == "" {
		return argumentError(fmt.Errorf("--from URL is required"))
	}
	// Refuse a --network-mode typo, and normalise an accepted spelling for every route, before the
	// archive is fetched or any host is contacted.
	if err := normalizeNetworkModeFlag(cmd); err != nil {
		return argumentError(err)
	}
	registryPort, err := replayRMIRegistryPort(cmd)
	if err != nil {
		return err
	}
	endpoints, _ := cmd.Flags().GetStringSlice("endpoints")
	if endpoint, _ := cmd.Flags().GetString("endpoint"); strings.TrimSpace(endpoint) != "" && len(endpoints) == 0 {
		endpoints = []string{strings.TrimSpace(endpoint)}
	}
	accessKey, _ := cmd.Flags().GetString("access-key")
	secretKey, _ := cmd.Flags().GetString("secret-key")
	bucket, _ := cmd.Flags().GetString("bucket")
	authVersion, _ := cmd.Flags().GetInt("auth-version")
	testHosts, _ := cmd.Flags().GetString("test-hosts")
	label, _ := cmd.Flags().GetString("label")
	s3Driver, _ := cmd.Flags().GetString("s3-driver")
	// Replay merges these flags with archived settings; generation validates the effective result.
	endpointSelection, err := readEndpointSelectionFlags(cmd)
	if err != nil {
		return argumentError(err)
	}
	// Replay never keeps an archived NIC set; only this flag sets one (D61).
	out := cmd.OutOrStdout()
	interfaces, interfacesSource, err := readInterfaces(cmd)
	if err != nil {
		err = replay.InvalidInterfacesError(err)
		_, _ = fmt.Fprintf(out, "Replay failure class: %s\n", replay.ErrorClass(err))
		return argumentError(err)
	}

	hostInterfaces, hostInterfacesSource, err := readHostInterfaces(cmd)
	if err != nil {
		err = replay.InvalidInterfacesError(err)
		_, _ = fmt.Fprintf(out, "Replay failure class: %s\n", replay.ErrorClass(err))
		return argumentError(err)
	}

	generated, err := replay.Generate(cmd.Context(), replay.Options{
		SourceURL:   sourceURL,
		RunID:       newReplayRunID(),
		Endpoints:   endpoints,
		AccessKey:   accessKey,
		SecretKey:   secretKey,
		Bucket:      bucket,
		AuthVersion: authVersion,
		TestHosts:   testHosts,
		Label:       label,
		S3Driver:    s3Driver,

		EndpointSelection: endpointSelection,
		Interfaces:        interfaces,
		InterfacesSource:  interfacesSource,

		HostInterfaces:       hostInterfaces,
		HostInterfacesSource: hostInterfacesSource,
	})
	if err != nil {
		if generated != nil && strings.TrimSpace(generated.Preflight) != "" {
			_, _ = fmt.Fprintln(out, generated.Preflight)
		}
		_, _ = fmt.Fprintf(out, "Replay failure class: %s\n", replay.ErrorClass(err))
		if replay.IsInvalidSourceURL(err) {
			return argumentError(err)
		}
		return err
	}

	if generateOnly {
		outputDir, _ := cmd.Flags().GetString("output-dir")
		paths, err := replay.WriteGenerated(generated, outputDir)
		if err != nil {
			return fmt.Errorf("write generated replay artifacts: %w", err)
		}
		printReplayArtifacts(out, generated, paths)
		return nil
	}

	hostInfos, err := hostparse.ParseTestHosts(testHosts)
	if err != nil {
		return argumentError(fmt.Errorf("invalid test hosts: %w", err))
	}
	minHosts, _ := cmd.Flags().GetInt("min-hosts")
	if minHosts == 0 {
		minHosts = len(hostInfos)
	}
	if minHosts < 1 {
		return argumentError(fmt.Errorf("min-hosts must be at least 1"))
	}
	if minHosts > len(hostInfos) {
		return argumentError(fmt.Errorf("min-hosts (%d) cannot exceed total hosts (%d)", minHosts, len(hostInfos)))
	}
	attachExisting, _ := cmd.Flags().GetBool(flagAttachExistingWorkers)
	if attachExisting && len(hostInfos) < 2 {
		return argumentError(fmt.Errorf("--%s requires at least two hosts (entry + worker)", flagAttachExistingWorkers))
	}
	remoteSingleHost := len(hostInfos) == 1 && !hostInfos[0].IsLocal
	multiHostReplay := len(hostInfos) > 1
	orchestratedReplay := remoteSingleHost || multiHostReplay

	resultsOpts := buildResultsOptions(cmd)
	runToken := time.Now().UTC().Format("20060102.150405.000")
	plannedResultsRoot := filepath.Join(resultsOpts.ResultsDir, fmt.Sprintf("%s-%s", resultsOpts.Label, runToken))
	outputDir, _ := cmd.Flags().GetString("output-dir")
	generatedOutputDir := strings.TrimSpace(outputDir)
	includeDefaults := generatedOutputDir != ""
	if generatedOutputDir == "" {
		generatedOutputDir = plannedResultsRoot
	}
	paths, err := replay.WriteGeneratedWithOptions(generated, replay.WriteGeneratedOptions{
		OutputDir:       generatedOutputDir,
		IncludeDefaults: includeDefaults,
	})
	if err != nil {
		return fmt.Errorf("write generated replay artifacts: %w", err)
	}
	printReplayArtifacts(out, generated, paths)

	skipImagePull, _ := cmd.Flags().GetBool(flagSkipImagePull)
	if skipImagePull {
		_ = os.Setenv(constants.EnvSkipImagePull, "true")
		_, _ = fmt.Fprintln(out, skipImagePullMessage)
	} else {
		_ = os.Unsetenv(constants.EnvSkipImagePull)
	}
	if sptImageFlag, _ := cmd.Flags().GetString(flagSptImage); strings.TrimSpace(sptImageFlag) != "" {
		_ = os.Setenv(constants.EnvSptImage, strings.TrimSpace(sptImageFlag))
	}

	params := generated.Params
	minimalTUI, _ := cmd.Flags().GetBool("minimal")
	params.MinimalTUI = minimalTUI
	// The local engine takes the registry port from params, and the orchestrator gives it to every
	// remote and distributed engine. The default leaves every engine command unchanged.
	if registryPort != constants.DefaultRMIRegistryPort {
		params.RMIRegistryPort = registryPort
	}

	switch params.S3Driver {
	case scenario.S3DriverRdma:
		return fmt.Errorf("RDMA replay launch is not implemented yet")
	case scenario.S3DriverAws:
		_, _ = fmt.Fprintln(out, "Using AWS SDK S3 driver (s3-aws).")
	}
	_ = os.Unsetenv(constants.EnvRdmaEnabled)

	// The port check asks an operator only outside headless mode, so the mode
	// is settled before it.
	headlessMode := shouldReplayRunHeadless(cmd)
	if !orchestratedReplay {
		if err := checkPortConflicts(cmd, headlessMode); err != nil {
			return err
		}
	}

	sptImage := constants.EffectiveSptImage()
	apiPort := getAPIPort(cmd)
	networkMode, _ := cmd.Flags().GetString("network-mode")
	rmiPortStart, _ := cmd.Flags().GetInt("rmi-port-start")
	rmiPortCount, _ := cmd.Flags().GetInt("rmi-port-count")
	// The command context ends on Ctrl-C or SIGTERM. The host connection runs on it, as spt run's
	// does, so a signal during ssh, preflight, an image pull or --force cleanup cancels the connect.
	replayContext := commandContext(cmd)
	var replayOrchestrator *tui.MultiHostOrchestrator
	if orchestratedReplay {
		if multiHostReplay {
			if networkMode == constants.BridgeNetworkMode {
				_, _ = fmt.Fprintln(out, "WARNING: Bridge networking may not work for distributed replay; Java RMI requires host networking for inter-node communication.")
			}
			_, _ = fmt.Fprintf(out, "Multi-host replay: %d hosts, minimum required: %d\n", len(hostInfos), minHosts)
			if attachExisting {
				_, _ = fmt.Fprintln(out, "Attach mode enabled: expecting worker nodes prestarted with --run-node; replay will launch the entry node.")
			}
			replayOrchestrator = newReplayMultiHostOrchestrator(hostInfos, minHosts, tui.RMIConfig{
				NetworkMode: networkMode,
				PortStart:   rmiPortStart,
				PortCount:   rmiPortCount,
			})
			replayOrchestrator.SetAttachExistingWorkers(attachExisting)
		} else {
			_, _ = fmt.Fprintf(out, "Replay host: %s\n", hostInfos[0].Original)
			replayOrchestrator = newReplaySingleHostOrchestrator(hostInfos, 1, tui.RMIConfig{
				NetworkMode: networkMode,
				PortStart:   rmiPortStart,
				PortCount:   rmiPortCount,
			})
		}
		replayOrchestrator.SetNotifier(func(msg string) {
			_, _ = fmt.Fprintln(out, msg)
		})
		replayOrchestrator.SetImage(sptImage)
		replayOrchestrator.SetAPIPort(apiPort)
		replayOrchestrator.SetRMIRegistryPort(params.RMIRegistryPort)
		// Every orchestrated route (remote entry, distributed workers, a lone remote engine and
		// attach mode) collects Docker diagnostics into the replay's results directory, as spt
		// run's orchestrator does. The local route passes the same root through its run options.
		replayOrchestrator.SetResultsRoot(plannedResultsRoot)
		forceMode, _ := cmd.Flags().GetBool("force")
		replayOrchestrator.SetForceCleanup(forceMode)
		if err := connectReplayOrchestrator(replayContext, replayOrchestrator); err != nil {
			return fmt.Errorf("failed to connect to replay host(s): %w", err)
		}
	}

	if !headlessMode {
		if err := confirmReplayLaunchCommand(out); err != nil {
			return err
		}
	}

	autoTerminate, _ := cmd.Flags().GetInt("auto-terminate-seconds")
	tracePath, _ := cmd.Flags().GetString("trace-file")
	traceAppend, _ := cmd.Flags().GetBool("trace-append")
	traceOpts, err := prepareTraceOptions(tracePath, traceAppend, resultsOpts.AutoResults, plannedResultsRoot, runToken, out)
	if err != nil {
		return err
	}
	baseURL := replayBaseURL(apiPort, hostInfos)
	metadata := buildRunMetadata(runMetadataInput{
		WorkloadType:         "replay",
		Params:               params,
		ScenarioPath:         paths.Scenario,
		ResultsOptions:       resultsOpts,
		HostInfos:            hostInfos,
		TestHostsRaw:         testHosts,
		MinHosts:             minHosts,
		AttachExisting:       attachExisting,
		NetworkMode:          networkMode,
		RMIPortStart:         rmiPortStart,
		RMIPortCount:         rmiPortCount,
		APIPort:              apiPort,
		BaseURL:              baseURL,
		ExpectedStepIDs:      replayStepIDs(generated),
		SptImage:             sptImage,
		Command:              cmd,
		AutoTerminateSeconds: autoTerminate,
	})
	metadata.TraceFile = traceOpts.Path
	metadata.TraceAuto = traceOpts.Auto
	if replayOrchestrator != nil {
		metadata.metricContributors = replayOrchestrator.MetricContributorIDs
		metadata.executionHosts = lockedExecutionHosts(replayOrchestrator)
	}
	if plannedResultsRoot != "" {
		metadata.ResultsRoot = plannedResultsRoot
	}

	_, _ = fmt.Fprintf(out, "Launching replay against %d configured endpoint(s)...\n", len(params.Endpoints))
	_, _ = fmt.Fprintf(out, "Container: %s\n", sptImage)

	var replayMonitor *autoResultsMonitor
	var runSession *runcontrol.Session
	if resultsOpts.AutoResults {
		runSession = runcontrol.NewSession()
	}
	armMonitor := func() {
		if replayMonitor != nil {
			replayMonitor.Arm()
		}
	}
	launchHooks := tui.NewLaunchHooks(armMonitor)
	if runSession != nil {
		launchHooks = tui.NewSessionLaunchHooks(runSession, armMonitor)
	}
	forceMode, _ := cmd.Flags().GetBool("force")
	verbose, _ := cmd.Flags().GetBool("verbose")
	participantPlan := func() ([]engineinfo.ParticipantDescriptor, error) {
		if orchestratedReplay {
			return replayDistributedEnginePlan(replayOrchestrator, apiPort, false)
		}
		return replayLocalEnginePlan(apiPort)
	}
	launchHooks = attachEngineIdentityGate(
		launchHooks,
		newReplayEngineIdentityCollector(),
		engineIdentityGateOptions{
			force: forceMode, verbose: verbose,
			autoResults: resultsOpts.AutoResults, resultsRoot: plannedResultsRoot,
			runID: params.RunID, metadata: metadata, descriptors: participantPlan,
		},
	)
	finalizeReplaySession := func(ctx context.Context) {
		if runSession == nil {
			return
		}
		finalization := runSession.FinalizeResources(ctx)
		metadata.resourceFinalization = &finalization
		if err := finalization.Error(); err != nil {
			logging.GetLogger().Warn("Replay resource finalization encountered issues",
				"error", err.Error(), "disposition", finalization.Resources)
		}
	}
	startReplayAutoResults := func() {
		if replayMonitor != nil || !resultsOpts.AutoResults {
			return
		}
		replayMonitor = startReplayAutoResultsMonitor(
			replayContext, metadata.BaseURL, resultsOpts.Label, resultsOpts.ResultsDir,
			replayStepIDs(generated), params.RunID, resultsOpts.Debug,
			shutdownTargetHosts(hostInfos, attachExisting), apiPort,
			resultsOpts.ShutdownOnComplete, resultsOpts.ShutdownLingerSec, paths.Scenario,
			metadata, out, out, traceOpts.Path, finalizeReplaySession,
		)
		replayMonitor.BindSession(runSession)
	}
	defer func() {
		if replayMonitor != nil {
			replayMonitor.Cancel()
		}
	}()
	finalizeTraceArtifact := func() {
		if err := appendTraceToResultsManifest(plannedResultsRoot, traceOpts.Path); err != nil {
			logging.GetLogger().Debug("Failed to finalize replay trace artifact",
				"results_root", plannedResultsRoot,
				"trace_file", traceOpts.Path,
				"error", err.Error())
		}
	}
	// finishReplay joins auto-results and resolves the exit status on every
	// route. A replay the auto-terminate deadline stopped exits 0 unless a
	// scenario step FAILED or the stop was not confirmed.
	finishReplay := func(err error, cleaner replayContainerCleaner) error {
		autoTerminated, normalizedErr := normalizeHeadlessAutoTerminate(err, cleaner, 30*time.Second)
		if autoTerminated && !launchHooks.SessionManaged() {
			finalizeTraceArtifact()
			writeAutoTerminateClosing(out, autoTerminate, true, err, false, autoResultsOutcome{})
			return normalizedErr
		}
		outcome := waitForReplayAutoResults(replayMonitor, normalizedErr, launchHooks)
		finalizeTraceArtifact()
		writeAutoTerminateClosing(out, autoTerminate, autoTerminated, err, replayMonitor != nil, outcome)
		// A replay that had already ended at the deadline takes the normal rules.
		stoppedAtDeadline := autoTerminated || outcome.AutoTerminated
		if replayMonitor != nil {
			stoppedAtDeadline = outcome.AutoTerminated && outcome.AutoTerminateStop != autoTerminateRunAlreadyEnded
		}
		return resolveReplayRunError(normalizedErr, stoppedAtDeadline, len(replayStepIDs(generated)), outcome)
	}

	if orchestratedReplay {
		startReplayAutoResults()
		if headlessMode {
			delegateShutdownToAutoResults := resultsOpts.AutoResults && resultsOpts.ShutdownOnComplete
			options := buildHeadlessOptions(traceOpts, verbose, apiPort, autoTerminate, delegateShutdownToAutoResults, replayStepIDs(generated))
			options.ShutdownLingerSec = resultsOpts.ShutdownLingerSec
			options.Context = replayContext
			options.LaunchHooks = launchHooks
			if autoTerminate > 0 {
				_, _ = fmt.Fprintf(out, "Auto-terminate: will stop after %d seconds\n", autoTerminate)
			}
			err := startReplayRemoteHeadless(replayOrchestrator, sptImage, paths.Scenario, params, options, generated.ScenarioJS, generated.DefaultsYAML)
			var autoTerminateCleaner replayContainerCleaner = replayOrchestrator
			if launchHooks.SessionManaged() {
				autoTerminateCleaner = nil
			}
			return finishReplay(err, autoTerminateCleaner)
		}

		if multiHostReplay {
			_, _ = fmt.Fprintln(out, "Starting multi-host replay TUI...")
		} else {
			_, _ = fmt.Fprintln(out, "Starting remote-host TUI...")
		}
		if autoTerminate > 0 {
			_, _ = fmt.Fprintf(out, "Auto-terminate: will stop after %d seconds\n", autoTerminate)
		}
		err = startReplayRemoteTUI(
			replayOrchestrator, sptImage, paths.Scenario, params, tui.RunOptions{
				Context:              replayContext,
				Verbose:              verbose,
				AutoTerminateSeconds: autoTerminate,
				TracePath:            traceOpts.Path,
				TraceAppend:          traceOpts.Append,
				ScenarioContent:      generated.ScenarioJS,
				DefaultsContent:      generated.DefaultsYAML,
				LaunchHooks:          launchHooks,
			})
		return finishReplay(err, nil)
	}

	startReplayAutoResults()
	if headlessMode {
		options := buildHeadlessOptions(traceOpts, verbose, apiPort, autoTerminate, false, replayStepIDs(generated))
		options.ShutdownLingerSec = resultsOpts.ShutdownLingerSec
		options.Context = replayContext
		options.NetworkMode = networkMode
		options.ResultsRoot = plannedResultsRoot
		options.LaunchHooks = launchHooks
		if autoTerminate > 0 {
			_, _ = fmt.Fprintf(out, "Auto-terminate: will stop after %d seconds\n", autoTerminate)
		}
		err := startReplayLocalHeadless(sptImage, paths.Scenario, params, options, generated.ScenarioJS, generated.DefaultsYAML)
		return finishReplay(err, nil)
	}

	_, _ = fmt.Fprintln(out, "Starting TUI...")
	if autoTerminate > 0 {
		_, _ = fmt.Fprintf(out, "Auto-terminate: will stop after %d seconds\n", autoTerminate)
	}
	err = startReplayLocalTUI(
		sptImage, paths.Scenario, params, tui.RunOptions{
			Context:              replayContext,
			Verbose:              verbose,
			APIPort:              apiPort,
			NetworkMode:          networkMode,
			ResultsRoot:          plannedResultsRoot,
			AutoTerminateSeconds: autoTerminate,
			TracePath:            traceOpts.Path,
			TraceAppend:          traceOpts.Append,
			ScenarioContent:      generated.ScenarioJS,
			DefaultsContent:      generated.DefaultsYAML,
			LaunchHooks:          launchHooks,
		})
	return finishReplay(err, nil)
}

// replayRMIRegistryPort reads --rmi-registry-port and checks it and --api-port as spt run does:
// every engine of the replay serves both, so each must be a TCP port and they must differ. It also
// leaves the canonical --api-port in the flag for every later reader.
func replayRMIRegistryPort(cmd *cobra.Command) (int, error) {
	registryPort, err := cmd.Flags().GetInt(flagRMIRegistryPort)
	if err != nil {
		return 0, err
	}
	if err := validatePortFlag(flagRMIRegistryPort, registryPort); err != nil {
		return 0, err
	}
	apiPort, err := normalizeAPIPortFlag(cmd)
	if err != nil {
		return 0, err
	}
	if err := validateDistinctEnginePorts(apiPort, registryPort); err != nil {
		return 0, err
	}
	return registryPort, nil
}

// resolveReplayRunError exits 1, as spt run does, when the tracker saw the engine end the replay
// FAILED, whichever step failed: that step can still leave results, so the count below would pass
// it. Otherwise it exits 1 when a replay that ended on its own has fewer steps with results than
// its scenario runs. A scenario error after the first step ends the engine's run as COMPLETED, so
// nothing else shows it. It counts steps rather than matching names, because a step the archive
// didn't name runs under an ID the engine chose. A stop or an auto-terminate explains its own
// missing steps, and neither a tracker that failed nor a run with no summary can say how the
// replay ended. A replay whose engine was lost or stopped from outside exits 1 first, as spt run
// does (lostEngineRunError). A replay whose results summary could not be produced exits 1 last,
// so a missing step keeps its own message (summaryFailureError).
func resolveReplayRunError(runErr error, autoTerminated bool, expectedSteps int, outcome autoResultsOutcome) error {
	if stopErr := autoTerminateStopError(runErr, outcome); stopErr != nil {
		return stopErr
	}
	if failure := trackedFailureError(runErr, outcome.Tracker); failure != nil {
		return failure
	}
	if runErr != nil {
		return runErr
	}
	if lost := lostEngineRunError(outcome, autoTerminated); lost != nil {
		return lost
	}
	if !autoTerminated && outcome.TrackerErr == nil && outcome.SummaryRead &&
		outcome.StepsWithResults < expectedSteps &&
		(outcome.Tracker == nil || outcome.Tracker.FinalState != constants.StateStopped) {
		return &ExitCodeError{
			Code: constants.ExitCodeWorkloadFailure,
			Msg: fmt.Sprintf("only %d of the scenario's %d steps have results; the others never ran or left none, and the engine log says why",
				outcome.StepsWithResults, expectedSteps),
		}
	}
	return summaryFailureError(outcome, autoTerminated)
}

func waitForReplayAutoResults(
	monitor *autoResultsMonitor, launchErr error, hooks tui.LaunchHooks,
) autoResultsOutcome {
	if monitor == nil {
		return autoResultsOutcome{}
	}
	if launchErr != nil && !hooks.NormalEvidencePermitted() {
		// Untrusted accepted, unsubmitted, and unresolved launches must enter
		// bounded cleanup/salvage rather than wait for ordinary completion.
		monitor.Cancel()
	}
	// Each coordinator phase owns its own timeout, so this join cannot let one
	// phase consume another phase's cleanup budget.
	return <-monitor.done
}

type replayContainerCleaner interface {
	StopAllContainers(context.Context) error
}

func normalizeHeadlessAutoTerminate(err error, cleaner replayContainerCleaner, timeout time.Duration) (bool, error) {
	if err == nil {
		return false, nil
	}
	autoTerminated, cleanupComplete := headless.AutoTerminateState(err)
	if !autoTerminated {
		return false, err
	}
	if cleanupComplete {
		return true, nil
	}
	if stopErr := cleanupReplayContainers(cleaner, timeout); stopErr != nil {
		return true, errors.Join(err, stopErr)
	}
	return true, nil
}

// writeAutoTerminateClosing prints the closing line of a run or replay that
// the auto-terminate deadline ended. runnerAutoTerminated is the runner's
// result and runErr its raw error. With auto-results the monitor's outcome
// decides: a confirmed stop, a run that had already ended, or no line for an
// unconfirmed stop or a Ctrl-C during the stop. Without auto-results the
// runner, which stopped the run itself, decides.
func writeAutoTerminateClosing(
	out io.Writer, seconds int, runnerAutoTerminated bool, runErr error, autoResults bool, outcome autoResultsOutcome,
) {
	if !autoResults {
		if runnerAutoTerminated {
			_, _ = fmt.Fprintf(out, "Auto-terminate: the run was stopped at the %d s deadline\n", seconds)
		}
		return
	}
	// The TUI returns no error at the deadline; a Ctrl-C returns one.
	if !runnerAutoTerminated && (runErr != nil || !outcome.AutoTerminated) {
		return
	}
	endedOnItsOwn := outcome.Tracker != nil && outcome.Tracker.FinalState != constants.StateStopped
	switch {
	case outcome.AutoTerminateStop == autoTerminateStopConfirmed && !endedOnItsOwn:
		_, _ = fmt.Fprintf(out, "Auto-terminate: the run was stopped at the %d s deadline\n", seconds)
	case outcome.AutoTerminateStop == autoTerminateStopConfirmed, outcome.AutoTerminateStop == autoTerminateRunAlreadyEnded:
		_, _ = fmt.Fprintf(out, "Auto-terminate: the run had already ended at the %d s deadline\n", seconds)
	}
}

func cleanupReplayContainers(cleaner replayContainerCleaner, timeout time.Duration) error {
	if cleaner == nil {
		return nil
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return cleaner.StopAllContainers(ctx)
}

func replayBaseURL(apiPort string, hosts []*hostparse.HostInfo) string {
	if len(hosts) > 1 && hosts[0] != nil {
		return hosts[0].GetAPIURL(apiPort)
	}
	if len(hosts) == 1 && hosts[0] != nil && !hosts[0].IsLocal {
		return hosts[0].GetAPIURL(apiPort)
	}
	return fmt.Sprintf("http://localhost:%s", apiPort)
}

func printReplayArtifacts(out io.Writer, generated *replay.Generated, paths replay.OutputPaths) {
	_, _ = fmt.Fprintln(out, generated.Preflight)
	_, _ = fmt.Fprintln(out, "Generated files")
	_, _ = fmt.Fprintf(out, "  Directory: %s\n", paths.Dir)
	_, _ = fmt.Fprintf(out, "  Scenario: %s\n", paths.Scenario)
	if paths.Defaults == "" {
		_, _ = fmt.Fprintln(out, "  Defaults: in memory only")
	} else {
		_, _ = fmt.Fprintf(out, "  Defaults: %s\n", paths.Defaults)
	}
	_, _ = fmt.Fprintf(out, "  Metadata: %s\n", paths.Metadata)
}

func replayStepIDs(g *replay.Generated) []string {
	ids := make([]string, 0, len(g.Steps))
	for _, step := range g.Steps {
		if step.StepID != "" {
			ids = append(ids, step.StepID)
		}
	}
	return ids
}

type ttyOpenFunc func(name string, flag int, perm os.FileMode) (*os.File, error)

func confirmReplayLaunch(out io.Writer, openTTY ttyOpenFunc) error {
	_, _ = fmt.Fprintln(out, "Replay is ready. Press Enter to start, or q/Esc then Enter to abort.")
	tty, err := openTTY("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("replay confirmation requires an interactive terminal; rerun with --headless or --generate-only: %w", err)
	}
	defer func() { _ = tty.Close() }()

	input, readErr := bufio.NewReader(tty).ReadString('\n')
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return fmt.Errorf("read replay confirmation: %w", readErr)
	}
	answer := strings.TrimSpace(input)
	switch answer {
	case "":
		return nil
	case "q", "Q", "\x1b":
		return fmt.Errorf("replay aborted by user")
	default:
		return fmt.Errorf("replay aborted; press Enter to start or q/Esc to abort")
	}
}

func init() {
	rootCmd.AddCommand(replayCmd)

	replayCmd.Flags().String("from", "", "HTTP folder URL containing archived replay artifacts")
	replayCmd.Flags().Bool("generate-only", false, "Generate replay scenario/defaults/metadata without launching Spt")
	replayCmd.Flags().StringP("output-dir", "O", "", "Directory for generated replay artifacts (default: private temp directory)")
	replayCmd.Flags().StringSliceP("endpoints", "e", []string{}, "One or more local S3 endpoint URLs (comma-separated or repeatable)")
	replayCmd.Flags().String("endpoint", "", "Deprecated: alias for --endpoints (single value)")
	_ = replayCmd.Flags().MarkHidden("endpoint")
	replayCmd.Flags().StringP("access-key", "a", "", "The local S3 access key credential")
	replayCmd.Flags().StringP("secret-key", "s", "", "The local S3 secret key credential")
	replayCmd.Flags().StringP("bucket", "b", "", "The local bucket override (default: S3_BUCKET or archived bucket)")
	replayCmd.Flags().Int("auth-version", 4, "S3 authentication signature version (2 or 4; default 4)")
	replayCmd.Flags().String("test-hosts", "127.0.0.1", "Comma-separated local test host list for replay variable remapping")
	replayCmd.Flags().String("label", "replay", "Label prefix for generated canonical step IDs")
	replayCmd.Flags().String("s3-driver", "default", "S3 driver selection: default, netty, aws, or rdma")
	registerEndpointSelectionFlags(replayCmd.Flags())
	replayCmd.Flags().Bool("headless", false, "Force headless (non-interactive) mode")
	replayCmd.Flags().Bool("minimal", false, "Start TUI with only the live stats panel visible")
	replayCmd.Flags().Int("auto-terminate-seconds", 0, "Stop the replay N seconds after the CLI has connected to the hosts, covering engine start-up, launch and the run; exits 0 if the replay was healthy up to the deadline and the stop is confirmed (0 = unlimited)")
	replayCmd.Flags().Bool("force", false, "Resolve port conflicts and permit known engine build mismatches; does not override invalid build information or collection failures")
	replayCmd.Flags().String("api-port", "", "Spt API port for every engine in the replay (defaults to 9999)")
	replayCmd.Flags().Int("min-hosts", 0, "Minimum number of replay hosts that must connect (default: all hosts)")
	replayCmd.Flags().Bool(flagAttachExistingWorkers, false, "Attach to prestarted worker nodes, which must serve the replay's --api-port and --rmi-registry-port; replay still launches the entry node")
	replayCmd.Flags().String("network-mode", "host", "Docker network mode: 'host' (default, required for RMI) or 'bridge'")
	replayCmd.Flags().StringArray(flagHostInterfaces, nil, "Replace --interfaces on one host: <host>=<value>, with <value> auto, a comma-separated list, or none to turn NICs off there; repeat for more hosts")
	replayCmd.Flags().String(flagInterfaces, "", "Spread each engine's connections over a NIC set: auto, or interface names, IPv4 addresses or RDMA devices (comma-separated; default S3 driver, host networking; env: SPT_INTERFACES); archived NIC sets are ignored")
	replayCmd.Flags().Int("rmi-port-start", 40000, rmiPortStartUsage)
	replayCmd.Flags().Int("rmi-port-count", 10, rmiPortCountUsage)
	replayCmd.Flags().Int(flagRMIRegistryPort, constants.DefaultRMIRegistryPort, rmiRegistryPortUsage)
	replayCmd.Flags().Bool(flagSkipImagePull, false, skipImagePullFlagHelp)
	replayCmd.Flags().String(flagSptImage, "", "Override the engine image ref (env: SPT_IMAGE)")
	replayCmd.Flags().String("trace-file", "", "Save all output to specified trace file")
	replayCmd.Flags().Bool("trace-append", false, "Append to existing trace file (default: overwrite)")
	replayCmd.Flags().Bool("verbose", false, "Show detailed Docker API calls, debug information, and textual live metrics")
	replayCmd.Flags().Bool("auto-results", true, "Automatically retrieve results artifacts at end of replay")
	replayCmd.Flags().String("results-dir", "./results", "Directory to write retrieved replay results artifacts")
	replayCmd.Flags().Bool("auto-results-debug", false, "Enable verbose debug logs for replay auto-results completion detection")
	replayCmd.Flags().Bool("shutdown-on-complete", true, "After fetching results, request /shutdown on Spt; with --attach-existing, on the entry node only")
	replayCmd.Flags().Int("shutdown-linger", 5, "Seconds to wait for /status linger after /shutdown")
}

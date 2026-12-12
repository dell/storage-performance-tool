package com.dell.spt.base.load.step;

import static com.dell.spt.base.Constants.KEY_CLASS_NAME;
import static com.dell.spt.base.Constants.KEY_STEP_ID;
import static com.dell.spt.base.Exceptions.throwUncheckedIfInterrupted;
import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;
import static org.apache.logging.log4j.CloseableThreadContext.put;

import com.dell.spt.base.config.RunIdentityConfig;
import com.dell.spt.base.data.DataDedupeConfig;
import com.github.akurilov.confuse.impl.BasicConfig;
import com.github.akurilov.commons.collection.TreeUtil;
import com.dell.spt.base.load.step.client.LoadStepClient;
import com.dell.spt.base.config.NicSetConfig;
import com.dell.spt.base.config.RangeReadConfig;
import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.concurrent.DaemonBase;
import com.dell.spt.base.concurrent.JvmExit;
import com.dell.spt.base.buildinfo.EngineBuildInfoPublisher;
import com.dell.spt.base.buildinfo.EngineBuildInfoProvider;
import com.dell.spt.base.config.ConfigFormat;
import com.dell.spt.base.config.ConfigUtil;
import com.dell.spt.base.config.HttpVersioningSynonym;
import com.dell.spt.base.config.TimeUtil;
import com.dell.spt.base.util.BinarySizeFormat;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.integrity.IntegrityConfig;
import com.dell.spt.base.integrity.IntegrityCsvArtifacts;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.deletion.StandaloneDeleteConfig;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManager;
import com.dell.spt.base.metrics.MetricsConstants;
import com.dell.spt.base.metrics.context.MetricsContext;
import com.dell.spt.base.metrics.snapshot.AllMetricsSnapshot;
import com.github.akurilov.commons.reflection.TypeUtil;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.logging.log4j.Level;

public abstract class LoadStepBase extends DaemonBase implements LoadStep, Runnable {
	private static final long DURATION_STOP_PHASE_MIN_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(2);
	/** How many times a run closes a standalone DELETE in duration mode before it gives up. */
	protected static final int DURATION_RUN_CLOSE_ATTEMPT_LIMIT = 3;

	protected final Config config;
	protected final List<Extension> extensions;
	protected final List<Config> ctxConfigs;
	protected final MetricsManager metricsMgr;
	protected final List<MetricsContext<? extends AllMetricsSnapshot>> metricsContexts = new ArrayList<>();
	private final ReentrantLock metricsUnregisterLock = new ReentrantLock();

	private final AtomicLong timeLimitSec = new AtomicLong(Long.MAX_VALUE);
	private final boolean integrityModeEnabled;
	private final boolean standaloneDeleteDurationMode;
	private final boolean standaloneDeleteEnabled;
	private final boolean standaloneDeletePreValidationEnabled;
	private final boolean standaloneDeletePostVerificationEnabled;
	private final Map<String, RetainedDurationPhase<?>> retainedDurationPhases = new HashMap<>();
	private volatile long startTimeSec = -1;
	private volatile Throwable runFailure;
	private volatile List<? extends AllMetricsSnapshot> completedRunMetricsSnapshots;
	// Whether run() will close this step again after the stop or close now running.
	private volatile boolean runClosesAgain;
	// Set when a start reaches this step: one stopped or closed before it never ran.
	private volatile boolean startReached;
	// Set when a start reaches init(): a start that fails from there on made the step's resources.
	private volatile boolean startStepEntered;

	protected LoadStepBase(
					final Config config,
					final List<Extension> extensions,
					final List<Config> ctxConfigs,
					final MetricsManager metricsMgr) {
		this(config, extensions, ctxConfigs, metricsMgr, false);
	}

	/**
	 * With {@code deferRegistration}, the subclass calls {@link #registerForCloseAll()} as the last
	 * statement of its constructor, so a signal while its fields are still unset does not close it
	 * half-built.
	 * Otherwise this constructor registers the step at its end.
	 */
	protected LoadStepBase(
					final Config config,
					final List<Extension> extensions,
					final List<Config> ctxConfigs,
					final MetricsManager metricsMgr,
					final boolean deferRegistration) {
		super(true);
		try {
			final var buildInfo = EngineBuildInfoProvider.global();
			this.config = buildInfo.copyWithProjectedVersion(config);
			this.extensions = extensions;
			this.ctxConfigs = ctxConfigs == null ? null
							: ctxConfigs.stream().map(buildInfo::copyWithProjectedVersion).collect(Collectors.toList());
			// Before anything reads or records the step configuration, so drivers, worker slices and config.yaml agree.
			HttpVersioningSynonym.resolve(this.config, this.ctxConfigs);
			this.metricsMgr = metricsMgr;
			// Script bindings eagerly construct dormant client prototypes for every operation/step type.
			// Validate local steps immediately, and clients only when selected for execution.
			if (!(this instanceof LoadStepClient<?>)) {
				validateRangeConfiguration();
				validateNicSetConfiguration();
			}
			try {
				this.integrityModeEnabled = IntegrityConfig.validateLoadStep(this.config).enabled();
			} catch (final RuntimeException e) {
				throw new IntegrityTerminalException(
								IntegrityTerminalException.Category.CONFIGURATION,
								safeStepId(config),
								"invalid storage.integrity configuration",
								e);
			}
			final StandaloneDeleteConfig standaloneDelete = StandaloneDeleteConfig.from(
							this.config.configVal("load"));
			this.standaloneDeleteEnabled = standaloneDelete.enabled();
			this.standaloneDeleteDurationMode = standaloneDelete.durationMode();
			this.standaloneDeletePreValidationEnabled = standaloneDelete.preValidation();
			this.standaloneDeletePostVerificationEnabled = standaloneDelete.postVerification();
			Loggers.CONFIG.info(ConfigUtil.toMaskedString(this.config, ConfigFormat.YAML, resolveStepTypeName()));
		} catch (final RuntimeException | Error e) {
			// A subclass's registration must not follow: the exit hook must not close a half-built step.
			abandonRegistration();
			throw e;
		}
		if (!deferRegistration) {
			registerForCloseAll();
		}
	}

	private void validateRangeConfiguration() {
		validateRangeConfig(this.config);
		if (this.ctxConfigs != null) {
			this.ctxConfigs.forEach(context -> {
				final var merged = TreeUtil.reduceForest(
								List.of(Config.deepToMap(this.config), Config.deepToMap(context)));
				validateRangeConfig(new BasicConfig(
								this.config.pathSep(), this.config.schema(), merged));
			});
		}
	}

	/** Checks the requested NIC set's entries before any bucket or engine work starts. */
	private void validateNicSetConfiguration() {
		NicSetConfig.interfaces(this.config.configVal("storage"));
		NicSetConfig.nodeInterfaces(this.config);
		if (this.ctxConfigs != null) {
			this.ctxConfigs.forEach(context -> {
				final var merged = TreeUtil.reduceForest(
								List.of(Config.deepToMap(this.config), Config.deepToMap(context)));
				final var effective = new BasicConfig(this.config.pathSep(), this.config.schema(), merged);
				NicSetConfig.interfaces(effective.configVal("storage"));
				NicSetConfig.nodeInterfaces(effective);
			});
		}
	}

	/** Checks the target ratio settings of the base and every context configuration before any target is touched. */
	private void validateDedupeConfiguration() {
		final var configs = new ArrayList<Config>();
		configs.add(this.config);
		if (this.ctxConfigs != null) {
			this.ctxConfigs.forEach(context -> {
				final var merged = TreeUtil.reduceForest(
								List.of(Config.deepToMap(this.config), Config.deepToMap(context)));
				configs.add(new BasicConfig(this.config.pathSep(), this.config.schema(), merged));
			});
		}
		final var anyActive = configs.stream()
						.anyMatch(candidate -> DataDedupeConfig.settings(DataDedupeConfig.itemDataConfig(candidate)).active());
		configs.forEach(candidate -> {
			if (anyActive) {
				// Refused here even on a ratio-off configuration, since the step's configs share one salt.
				DataDedupeConfig.explicitSalt(DataDedupeConfig.itemDataConfig(candidate));
			}
			validateDedupeConfig(candidate);
		});
	}

	private static void validateDedupeConfig(final Config config) {
		final var itemData = DataDedupeConfig.itemDataConfig(config);
		final var settings = DataDedupeConfig.settings(itemData);
		if (!settings.active()) {
			return;
		}
		final var input = itemData.configVal("input");
		final var inputFile = input.stringVal("file");
		if (inputFile != null && !inputFile.isEmpty()) {
			throw IllegalConfigurationException.publicFailure(
							"item.data.dedupe.ratio must be 0 when item.data.input.file is set");
		}
		final var layerSizeRaw = input.configVal("layer").val("size");
		final long layerSize;
		try {
			layerSize = layerSizeRaw instanceof String
							? BinarySizeFormat.parseFixedSize((String) layerSizeRaw)
							: TypeUtil.typeConvert(layerSizeRaw, int.class);
		} catch (final RuntimeException e) {
			throw IllegalConfigurationException.publicFailure(
							"item.data.input.layer.size must be one size when item.data.dedupe.ratio is set");
		}
		DataDedupeConfig.validateUnit(settings.unitBytes(), layerSize);
	}

	private void validateRangeConfig(final Config value) {
		if (RangeReadConfig.validate(value) != null
						&& ConfigUtil.MIXED_LOAD_STEP_TYPE.equals(resolveStepTypeName())) {
			throw new IllegalConfigurationException("load.op.read.range does not support MixedLoad");
		}
	}

	private String resolveStepTypeName() {
		try {
			return getTypeName();
		} catch (final Exception e) {
			return null;
		}
	}

	@Override
	public final String loadStepId() {
		return config.stringVal("load-step-id");
	}

	@Override
	public final long runId() {
		return config.longVal("run-id");
	}

	@Override
	public final List<? extends AllMetricsSnapshot> metricsSnapshots() {
		final var completedSnapshots = completedRunMetricsSnapshots;
		if (completedSnapshots != null) {
			return completedSnapshots;
		}
		return currentMetricsSnapshots();
	}

	private List<? extends AllMetricsSnapshot> currentMetricsSnapshots() {
		MetricsContext ctx;
		AllMetricsSnapshot snapshot;
		final var count = metricsContexts.size();
		final List<AllMetricsSnapshot> metricsSnapshots = new ArrayList<>(count);
		for (var i = 0; i < count; i++) {
			ctx = metricsContexts.get(i);
			if (null != ctx) {
				ctx.refreshLastSnapshot();
				snapshot = ctx.lastSnapshot();
				if (null != snapshot) {
					metricsSnapshots.add(snapshot);
				}
			}
		}
		return metricsSnapshots;
	}

	/**
	 * Returns the first failure observed by the most recent {@link #run()} call, including failures
	 * swallowed to preserve the legacy behavior of ordinary load steps. A failure to start isn't one
	 * of those: it ends the run. A call refused because the step has already run leaves this as it was.
	 */
	public final Throwable runFailure() {
		return runFailure;
	}

	@Override
	public final void run() {
		// Before the resets: the refused call leaves the record of the run that did happen.
		if (isClosed()) {
			refuseStartAtJvmExit();
			throw new RunTerminalException(
							IntegrityTerminalException.Category.EXECUTION,
							loadStepId(),
							"this step object has already run; a step object runs once. "
											+ "Build a step with config() for each run and call run() on a step that has not run.",
							null);
		}
		runFailure = null;
		completedRunMetricsSnapshots = null;
		RunTerminalException terminalCause = null;
		// Set when the flag was set before the close or by its end. An InterruptedException that is
		// already propagating skips the code after the finally block, so it alone carries the stop.
		boolean stoppedAtClose = false;
		// The run's close follows the start and the await, with its retries in duration mode.
		runClosesAgain = standaloneDeleteDurationMode;
		try {
			start();
			try {
				final boolean completedBeforeDeadline = await(timeLimitSec.get(), TimeUnit.SECONDS);
				if (standaloneDeleteDurationMode && completedBeforeDeadline) {
					terminalCause = standaloneDeleteEarlyExhaustionFailure();
				}
			} catch (final RuntimeException e) {
				terminalCause = lifecycleTerminalFailure(
								IntegrityTerminalException.Category.EXECUTION,
								"failed to await metadata-mode step",
								e);
				if (terminalCause == null) {
					recordRunFailure(e);
					LogUtil.exception(Level.WARN, e, "Failed to await \"{}\"", toString());
				}
			}
		} catch (final InterruptedException e) {
			recordRunFailure(e);
			throwUnchecked(e);
		} catch (final Throwable cause) {
			throwUncheckedIfInterrupted(cause);
			terminalCause = lifecycleTerminalFailure(
							IntegrityTerminalException.Category.EXECUTION,
							"metadata-mode step execution failed",
							cause);
			if (terminalCause == null) {
				recordRunFailure(cause);
				if (cause instanceof IllegalStateException) {
					LogUtil.exception(Level.ERROR, cause, "Failed to start \"{}\"", toString());
				} else {
					LogUtil.exception(Level.ERROR, cause, "Load step execution failure \"{}\"", toString());
				}
				// Every runtime failure of the await is handled above, so this is a failure to start.
				terminalCause = startFailure(cause);
			}
		} finally {
			// The window ends where the run does, before the freeze, on normal and exceptional exits.
			closeSteadyWindows("run exit");
			boolean closesNext = false;
			try {
				try {
					completedRunMetricsSnapshots = List.copyOf(currentMetricsSnapshots());
				} catch (final Throwable metricsFailure) {
					throwUncheckedIfInterrupted(metricsFailure);
					completedRunMetricsSnapshots = List.of();
					recordRunFailure(metricsFailure);
				}
				closesNext = true;
			} finally {
				if (!closesNext) {
					// A stop request here skips the close: what a stop left to it is written now.
					endRunWithoutClose();
				}
			}
			// The stop may leave the interrupt set; the close runs with it clear so it still writes the
			// step's artifacts, and the stop ends the run after it (below).
			final boolean interruptedBeforeClose = Thread.interrupted();
			Throwable closeCause = closeAfterRun();
			if (closeCause == null) {
				// A close that completed may keep the failed outcome an earlier stop wrote: the run ends with it.
				closeCause = failureKeptByClose();
			}
			stoppedAtClose = Thread.interrupted() || interruptedBeforeClose;
			if (closeCause != null) {
				throwUncheckedIfInterrupted(closeCause);
				final var cleanupFailure = lifecycleTerminalFailure(
								IntegrityTerminalException.Category.CLEANUP,
								"metadata-mode step cleanup failed",
								closeCause);
				if (cleanupFailure != null) {
					if (terminalCause == null) {
						terminalCause = cleanupFailure;
					} else if (cleanupFailure != terminalCause) {
						terminalCause.addSuppressed(cleanupFailure);
					}
				} else {
					recordRunFailure(closeCause);
					stopAfterFailedClose();
					LogUtil.trace(Loggers.ERR, Level.WARN, closeCause, "Failed to close \"{}\"", toString());
				}
			}
		}
		if (terminalCause != null) {
			recordRunFailure(terminalCause);
			if (stoppedAtClose) {
				// The terminal failure is what the run reports; the flag still tells the caller it was stopped.
				Thread.currentThread().interrupt();
			}
			throw terminalCause;
		}
		if (stoppedAtClose) {
			// A stop after the await ended: the step is closed, and the scenario ends here as it would
			// mid-step. The flag stays clear, as when the await's own InterruptedException ends the run.
			final var stopped = new InterruptedException(loadStepId() + ": stopped while closing");
			recordRunFailure(stopped);
			throwUnchecked(stopped);
		}
	}

	/**
	 * Closes the Steady-State Window of every metrics context of this step at an end event, on
	 * the calling thread, before the caller's stop-path action reaches any context. Contexts that
	 * measure no window, such as an Entry Node's distributed contexts, ignore it.
	 */
	protected final void closeSteadyWindows(final String cause) {
		for (final var metricsCtx : List.copyOf(metricsContexts)) {
			try {
				metricsCtx.closeSteadyWindow(cause);
			} catch (final RuntimeException e) {
				LogUtil.exception(Level.WARN, e, "{}: failed to close the steady-state window", loadStepId());
			}
		}
		afterSteadyWindowsClosed();
	}

	/** Called once every aggregate window of this step has closed, before the stop-path action. */
	protected void afterSteadyWindowsClosed() {}

	private void recordRunFailure(final Throwable failure) {
		if (failure == null || failure == runFailure) {
			return;
		}
		// A terminal failure wrapping the recorded one adds only what it suppressed, and keeping it would make a cycle.
		if (runFailure != null && failure.getCause() == runFailure) {
			for (final Throwable suppressed : failure.getSuppressed()) {
				recordRunFailure(suppressed);
			}
			return;
		}
		if (runFailure == null) {
			runFailure = failure;
			return;
		}
		for (final Throwable suppressed : runFailure.getSuppressed()) {
			if (suppressed == failure) {
				return;
			}
		}
		runFailure.addSuppressed(failure);
	}

	private Throwable closeAfterRun() {
		final int attemptLimit = standaloneDeleteDurationMode
						? DURATION_RUN_CLOSE_ATTEMPT_LIMIT
						: 1;
		boolean closed = false;
		try {
			Throwable firstFailure = null;
			Throwable stopRequest = null;
			for (var attempt = 0; attempt < attemptLimit; attempt++) {
				runClosesAgain = standaloneDeleteDurationMode && attempt < attemptLimit - 1;
				try {
					close();
					closed = true;
					return null;
				} catch (final Throwable closeCause) {
					if (closeCause instanceof InterruptedException) {
						// A stop request ends the retries, not their cleanup below; it ends the run after it.
						stopRequest = closeCause;
						break;
					}
					if (firstFailure == null) {
						firstFailure = closeCause;
					} else if (closeCause != firstFailure) {
						firstFailure.addSuppressed(closeCause);
					}
				}
			}
			runClosesAgain = false;
			// The cleanup runs with the interrupt clear, so it can still deliver its calls; it is set again after.
			final boolean interrupted = Thread.interrupted();
			try {
				if (standaloneDeleteDurationMode) {
					// A normal run has no caller left to perform another explicit close. Cancel any
					// still-owned lifecycle resources after the bounded retries so they cannot leak.
					try {
						cancelDurationRunCleanupResourcesAfterExhaustion();
					} catch (final Throwable cleanupCause) {
						throwUncheckedIfInterrupted(cleanupCause);
						if (firstFailure == null) {
							firstFailure = cleanupCause;
						} else if (cleanupCause != firstFailure) {
							firstFailure.addSuppressed(cleanupCause);
						}
					} finally {
						closeRetainedDurationPhases();
					}
				} else {
					closeRetainedDurationPhases();
				}
			} finally {
				if (interrupted) {
					Thread.currentThread().interrupt();
				}
			}
			if (stopRequest != null) {
				if (firstFailure != null) {
					stopRequest.addSuppressed(firstFailure);
				}
				throwUnchecked(stopRequest);
			}
			return firstFailure;
		} finally {
			runClosesAgain = false;
			if (!closed) {
				// No close of this run settled the step, as when one is stopped: what waited for one is written now.
				endRunWithoutClose();
			}
		}
	}

	private void endRunWithoutClose() {
		runClosesAgain = false;
		if (standaloneDeleteDurationMode) {
			writeOutputLeftToTheRunsClose();
		}
	}

	/**
	 * Whether {@link #run()} closes this step again after the stop or close now running: true from
	 * the start of a duration-mode run to the close attempt before its last, false otherwise. A stop
	 * whose metrics output needs a later close to be complete may leave it to that close while this is
	 * true; the run's last close attempt, or {@link #writeOutputLeftToTheRunsClose()}, writes it.
	 */
	protected final boolean runClosesAgain() {
		return runClosesAgain;
	}

	/**
	 * The failure that a close which completed kept from an earlier stop of this step, as when that
	 * stop wrote the outcome {@code failed} before the cleanup could settle: {@link #run()} ends with
	 * it although its close returned. Null by default and when no close kept one.
	 */
	protected Throwable failureKeptByClose() {
		return null;
	}

	/**
	 * Called once a duration-mode run ends without a close that closed the step, as when its close
	 * attempts run out or a stop request ends one: writes any output a stop left to a later close, and
	 * releases what only that close would have released. It must not throw.
	 */
	protected void writeOutputLeftToTheRunsClose() {}

	/** Stops the step after a failed close outside a terminal failure; a failure it throws ends the run. */
	protected void stopAfterFailedClose() {
		doStop();
	}

	/** Cancels subclass-owned duration resources after the bounded run cleanup is exhausted. */
	protected void cancelDurationRunCleanupResourcesAfterExhaustion() {}

	/** Called when {@link #doStart} refuses this step because the JVM is exiting. */
	protected void onStartRefusedAtJvmExit() {}

	/**
	 * Whether a start reached this step. An entry that a stop cut between creating a slice and
	 * starting it stops and closes that slice without it.
	 */
	protected final boolean startReached() {
		return startReached;
	}

	/**
	 * Whether a start got past its configuration checks and bucket provisioning to {@link #init()}.
	 * It stays false for a step never started, or whose start ended before init().
	 */
	protected final boolean startStepEntered() {
		return startStepEntered;
	}

	/**
	 * The shutdown hook ends the running step without stopping the scenario, which reaches its next
	 * step here. Ending as a stop, this step touches neither the target nor a result directory.
	 */
	private void refuseStartAtJvmExit() {
		if (JvmExit.begun()) {
			onStartRefusedAtJvmExit();
			throwUnchecked(new InterruptedException(loadStepId() + ": not started, the engine is exiting"));
		}
	}

	@Override
	protected void doStart() throws IllegalStateException {

		startReached = true;
		refuseStartAtJvmExit();
		try {
			startStep();
		} catch (final Throwable cause) {
			final var stop = startStop(cause);
			if (stop == null) {
				throw cause;
			}
			// Here, not in run(): the shutdown hook's close waits for this start, so the line is queued
			// before the hook drains the logs.
			if (JvmExit.claimStartStopReport()) {
				try (final var logCtx = put(KEY_STEP_ID, loadStepId()).put(KEY_CLASS_NAME, getClass().getSimpleName())) {
					Loggers.MSG.info("{}: step start stopped, the engine is exiting", loadStepId());
				}
			}
			throwUnchecked(stop);
		}
	}

	/**
	 * The stop that ended a start with {@code cause}, or null when it is a failure of the start. An
	 * interrupt can surface as any failure of what it cut short; a typed terminal failure stays one.
	 */
	private InterruptedException startStop(final Throwable cause) {
		if (cause instanceof InterruptedException interrupted) {
			return interrupted;
		}
		if (!Thread.currentThread().isInterrupted() || RunTerminalException.find(cause) != null) {
			return null;
		}
		final var stop = new InterruptedException(loadStepId() + ": stopped while starting");
		stop.initCause(cause);
		return stop;
	}

	private void startStep() {
		validateRangeConfiguration();
		validateNicSetConfiguration();
		validateDedupeConfiguration();
		// A configured id is tested on this node before the target is touched, so a refused step leaves
		// its buckets as they were. An auto-generated id is known only after init().
		if (!config.boolVal("load-step-idAutoGenerated")) {
			refuseStepIdInUseHere(false);
		}
		provisionTargetBuckets();
		startStepEntered = true;
		init();
		// Before anything the step writes: a refused step leaves the earlier step's files, its build
		// record among them, as they were. The other nodes are reached only after the target checks.
		refuseStepIdInUseHere(true);
		EngineBuildInfoPublisher.global().publishForStep(loadStepId());

		try (final var logCtx = put(KEY_STEP_ID, loadStepId()).put(KEY_CLASS_NAME, getClass().getSimpleName())) {

			seedIntegrityArtifactHeaders();
			doStartWrapped();

			final long t;
			final var loadStepLimitTimeRaw = config.val("load-step-limit-time");
			if (loadStepLimitTimeRaw instanceof String) {
				t = TimeUtil.getTimeInSeconds((String) loadStepLimitTimeRaw);
			} else {
				t = TypeUtil.typeConvert(loadStepLimitTimeRaw, long.class);
			}
			if (t > 0) {
				timeLimitSec.set(t);
			}
			if (!loadIntervalDeferred()) {
				startTimeSec = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());
			}

		} catch (final Throwable cause) {
			throw startFailed(cause);
		}

		if (!loadIntervalDeferred()) {
			startMetricsContexts();
		}
	}

	private void refuseStepIdInUseHere(final boolean nodes) {
		try (final var logCtx = put(KEY_STEP_ID, loadStepId()).put(KEY_CLASS_NAME, getClass().getSimpleName())) {
			refuseStepIdInUse(nodes);
		} catch (final Throwable cause) {
			throw startFailed(cause);
		}
	}

	private RuntimeException startFailed(final Throwable cause) {
		final var stop = startStop(cause);
		if (stop != null) {
			throwUnchecked(stop);
		}
		final var terminalCause = lifecycleTerminalFailure(
						IntegrityTerminalException.Category.EXECUTION,
						"metadata-mode step failed to start",
						cause);
		if (terminalCause != null) {
			return terminalCause;
		}
		recordRunFailure(cause);
		LogUtil.exception(Level.WARN, cause, "{} step failed to start", loadStepId());
		return startFailure(cause);
	}

	/**
	 * Refuses the step when an earlier step with the same id left in this log directory a file the
	 * step would refuse to replace at its close (see {@link StepIdFiles}). It is called before the
	 * target buckets for a configured id, with {@code nodes} false, and again after {@link #init()},
	 * with {@code nodes} true, before the build record and anything else the step writes; only that
	 * call may reach the step's other nodes. Both calls test the same files, so a repeat is harmless.
	 *
	 * @throws StepIdInUseException naming the first such file
	 * @throws StepIdCheckException when a file cannot be tested, here or on another node, so the step
	 *     cannot tell whether an earlier step left it
	 */
	protected void refuseStepIdInUse(final boolean nodes) {}

	/** Whether the Load Interval starts later than {@link #doStart()}, at the admission barrier's release. */
	protected boolean loadIntervalDeferred() {
		return false;
	}

	/** Starts a deferred Load Interval: the elapsed time and the metrics contexts, with their steady cuts. */
	protected final void startLoadInterval() {
		startTimeSec = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());
		startMetricsContexts();
	}

	private void startMetricsContexts() {
		// The API is initialized before /run defaults arrive. Bind identity to the
		// effective step configuration so reused APIs and remote workers report it.
		final String clusterId = RunIdentityConfig.clusterId(config);
		for (final MetricsContext<?> metricsContext : metricsContexts) {
			if (clusterId != null && !clusterId.isBlank()) {
				metricsContext.metadata().put(MetricsConstants.METADATA_CLUSTER_ID, clusterId);
			}
			metricsContext.start();
			metricsMgr.register(metricsContext);
		}
	}

	protected abstract void doStartWrapped();

	/**
	 * Controller-side setup that must finish before metrics contexts exist, before the
	 * configuration is sliced and before any slice starts. Local slices do nothing here.
	 */
	protected void provisionTargetBuckets() {}

	/**
	 * Initializes the actual configuration and metrics contexts
	 *
	 * @throws IllegalStateException if initialization fails
	 */
	protected abstract void init() throws IllegalStateException;

	protected abstract void initMetrics(
					final int originIndex,
					final OpType opType,
					final int concurrency,
					final Config metricsConfig,
					final SizeInBytes itemDataSize,
					final boolean outputColorFlag);

	protected final boolean effectiveVerifyFlag(
					final boolean verifyFlag, final boolean dedupable, final String stepId) {
		return effectiveVerifyFlag(verifyFlag, dedupable, 0.0, stepId);
	}

	protected final boolean effectiveVerifyFlag(
					final boolean verifyFlag, final boolean dedupable, final double dedupeRatio, final String stepId) {
		if (verifyFlag && dedupeRatio > 0.0) {
			Loggers.MSG.warn(
							"{}: item.data.verify=true is incompatible with item.data.dedupe.ratio={}; disabling verification",
							stepId, dedupeRatio);
			return false;
		}
		if (verifyFlag && !dedupable) {
			Loggers.MSG.warn(
							"{}: item.data.verify=true is incompatible with item.data.dedupable=false; disabling verification",
							stepId);
			return false;
		}
		return verifyFlag;
	}

	@Override
	protected void doStop() {

		// A signal runs this on the shutdown hook while the scenario thread runs it from await: one
		// caller at a time, so every context's terminal output is written before either goes on to close.
		metricsUnregisterLock.lock();
		try {
			metricsContexts.forEach(metricsMgr::unregister);
		} finally {
			metricsUnregisterLock.unlock();
		}

		// A step fenced before its deferred Load Interval has no elapsed time to account.
		if (startTimeSec < 0) {
			return;
		}
		final long t = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis()) - startTimeSec;
		if (t < 0) {
			Loggers.ERR.warn("Stopped earlier than started, won't account the elapsed time");
		} else if (t > timeLimitSec.get()) {
			Loggers.MSG.warn(
							"The elapsed time ({}[s]) is more than the limit ({}[s]), further resuming is not available",
							t,
							timeLimitSec.get());
			timeLimitSec.set(0);
		} else {
			timeLimitSec.addAndGet(-t);
		}
	}

	@Override
	protected void doClose() throws IOException {
		try {
			closeMetricsContexts();
		} finally {
			closeRetainedDurationPhases();
		}
	}

	protected final void closeMetricsContexts() {
		metricsContexts.forEach(MetricsContext::close);
	}

	/** Cancels phase calls only after terminal cleanup succeeds, preserving sticky retry ownership. */
	protected final void closeRetainedDurationPhases() {
		final List<RetainedDurationPhase<?>> retainedPhases;
		synchronized (this) {
			retainedPhases = List.copyOf(retainedDurationPhases.values());
			retainedDurationPhases.clear();
		}
		retainedPhases.forEach(RetainedDurationPhase::close);
	}

	private void seedIntegrityArtifactHeaders() {
		if (!integrityModeEnabled || !emitsOperationArtifacts()) {
			return;
		}
		final OpType opType = OpType.valueOf(config.stringVal("load-op-type").toUpperCase(Locale.ROOT));
		for (final var artifact : IntegrityCsvArtifacts.applicableHeaders(
						opType, true, multipartEnabled())) {
			switch (artifact.kind()) {
			case FAILURES -> Loggers.INTEGRITY_FAILURES.info(artifact.header());
			case PERFORMANCE -> Loggers.INTEGRITY_PERFORMANCE.info(artifact.header());
			case MULTIPART_LIFECYCLE -> Loggers.MULTIPART_LIFECYCLE.info(artifact.header());
			default -> throw new AssertionError("unsupported integrity artifact kind " + artifact.kind());
			}
		}
	}

	protected boolean emitsOperationArtifacts() {
		return true;
	}

	private boolean multipartEnabled() {
		final var threshold = config.val("item-data-ranges-threshold");
		return threshold instanceof String
						? BinarySizeFormat.parseFixedSize((String) threshold) > 0
						: TypeUtil.typeConvert(threshold, long.class) > 0;
	}

	protected final boolean integrityModeEnabled() {
		return integrityModeEnabled;
	}

	protected final boolean standaloneDeleteDurationMode() {
		return standaloneDeleteDurationMode;
	}

	protected final boolean standaloneDeleteEnabled() {
		return standaloneDeleteEnabled;
	}

	protected final boolean standaloneDeletePreValidationEnabled() {
		return standaloneDeletePreValidationEnabled;
	}

	protected final boolean standaloneDeletePostVerificationEnabled() {
		return standaloneDeletePostVerificationEnabled;
	}

	@FunctionalInterface
	protected interface DurationPhaseAction<T> {
		void execute(T handle) throws Exception;
	}

	protected record DurationPhaseAttempt(
					List<Throwable> failures, boolean interrupted, boolean completedAll) {
		public DurationPhaseAttempt {}

		public boolean succeeded() {
			return completedAll && failures.isEmpty() && !interrupted;
		}
	}

	/**
	 * Offers a duration-stop phase to every frozen handle without multiplying blocked calls on retry.
	 * Completed failures may be retried by the next explicit cleanup attempt; incomplete calls remain
	 * owned by this step and are only observed again. Retried calls for the same phase are serialized,
	 * while a distinct deadline-close phase may proceed when an earlier start call is stuck.
	 */
	protected final <T> DurationPhaseAttempt invokeRetainedDurationPhase(
					final String phaseKey,
					final List<T> handles,
					final DurationPhaseAction<T> action,
					final long deadlineNanos,
					final String threadNamePrefix) {
		final RetainedDurationPhase<T> phase;
		synchronized (this) {
			@SuppressWarnings("unchecked")
			final RetainedDurationPhase<T> retained = (RetainedDurationPhase<T>) retainedDurationPhases.get(phaseKey);
			if (retained == null) {
				phase = new RetainedDurationPhase<>(handles, threadNamePrefix);
				retainedDurationPhases.put(phaseKey, phase);
			} else {
				retained.requireSameHandles(handles);
				phase = retained;
			}
		}
		final DurationPhaseAttempt attempt = phase.attempt(action, deadlineNanos);
		if (attempt.succeeded()) {
			final boolean removed;
			synchronized (this) {
				removed = retainedDurationPhases.remove(phaseKey, phase);
			}
			if (removed) {
				phase.close();
			}
		}
		return attempt;
	}

	private static final class RetainedDurationPhase<T> implements AutoCloseable {
		private final List<T> handles;
		private final boolean[] completed;
		private final List<Future<Integer>> inFlight;
		private final Map<Future<Integer>, Integer> handleIndexes = new HashMap<>();
		private final ExecutorService executor;
		private final ExecutorCompletionService<Integer> completions;

		private RetainedDurationPhase(final List<T> handles, final String threadNamePrefix) {
			this.handles = List.copyOf(handles);
			completed = new boolean[handles.size()];
			inFlight = new ArrayList<>(handles.size());
			for (int i = 0; i < handles.size(); i++) {
				inFlight.add(null);
			}
			// Lifecycle hooks may enter synchronized extension/RMI code and pin a virtual-thread
			// carrier indefinitely. One daemon platform thread per frozen handle preserves fair
			// delivery while keeping the retained phase bound at O(handle count).
			executor = Executors.newThreadPerTaskExecutor(
							Thread.ofPlatform().daemon().name(threadNamePrefix, 0).factory());
			completions = new ExecutorCompletionService<>(executor);
		}

		private void requireSameHandles(final List<T> candidates) {
			if (handles.size() != candidates.size()) {
				throw new IllegalStateException("duration phase handle set changed during cleanup retry");
			}
			for (int i = 0; i < handles.size(); i++) {
				if (handles.get(i) != candidates.get(i)) {
					throw new IllegalStateException("duration phase handle identity changed during cleanup retry");
				}
			}
		}

		private synchronized DurationPhaseAttempt attempt(
						final DurationPhaseAction<T> action, final long deadlineNanos) {
			for (int i = 0; i < handles.size(); i++) {
				if (completed[i] || inFlight.get(i) != null) {
					continue;
				}
				final int handleIndex = i;
				final Future<Integer> future = completions.submit(() -> {
					action.execute(handles.get(handleIndex));
					return handleIndex;
				});
				inFlight.set(i, future);
				handleIndexes.put(future, i);
			}

			final List<Throwable> failures = new ArrayList<>();
			boolean interrupted = false;
			while (hasInFlight()) {
				final Future<Integer> future;
				try {
					final long remainingNanos = DurationTime.remainingNanos(
									deadlineNanos, System.nanoTime());
					if (remainingNanos == 0) {
						failures.add(new TimeoutException("duration stop phase exceeded its deadline"));
						break;
					}
					future = completions.poll(remainingNanos, TimeUnit.NANOSECONDS);
					if (future == null) {
						failures.add(new TimeoutException("duration stop phase exceeded its deadline"));
						break;
					}
				} catch (final InterruptedException e) {
					interrupted = true;
					failures.add(e);
					break;
				}
				final Integer handleIndex = handleIndexes.remove(future);
				if (handleIndex == null) {
					continue;
				}
				inFlight.set(handleIndex, null);
				try {
					future.get();
					completed[handleIndex] = true;
				} catch (final ExecutionException e) {
					failures.add(e.getCause());
				} catch (final InterruptedException e) {
					interrupted = true;
					failures.add(e);
					break;
				}
			}
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
			return new DurationPhaseAttempt(
							List.copyOf(failures), interrupted, allCompleted());
		}

		private boolean hasInFlight() {
			return inFlight.stream().anyMatch(future -> future != null);
		}

		private boolean allCompleted() {
			for (final boolean handleCompleted : completed) {
				if (!handleCompleted) {
					return false;
				}
			}
			return true;
		}

		@Override
		public synchronized void close() {
			inFlight.stream()
							.filter(future -> future != null)
							.forEach(future -> future.cancel(true));
			executor.shutdownNow();
		}
	}

	protected final IntegrityTerminalException standaloneDeleteEarlyExhaustionFailure() {
		return terminalFailure(
						IntegrityTerminalException.Category.EXECUTION,
						"Standalone DELETE inventory slice exhausted before the requested duration; "
										+ "increase --seed-objects for a seeded run or provide/select a larger frozen inventory",
						null);
	}

	/**
	 * A step that didn't start ends the run, unless a stop interrupted it, which is that stop. A
	 * configuration refusal's public message is shown; any other cause is left to the log.
	 */
	private RunTerminalException startFailure(final Throwable cause) {
		if (Thread.currentThread().isInterrupted()) {
			throwUnchecked(new InterruptedException(loadStepId() + ": stopped while starting"));
		}
		final var refusal = IllegalConfigurationException.findPublic(cause);
		if (refusal != null) {
			return new RunTerminalException(
							IntegrityTerminalException.Category.CONFIGURATION,
							loadStepId(),
							"step failed to start: " + refusal.publicMessage(),
							cause);
		}
		return new RunTerminalException(
						IntegrityTerminalException.Category.EXECUTION,
						loadStepId(),
						"step failed to start; see the engine log",
						cause);
	}

	/**
	 * Returns the terminal failure a lifecycle phase ends with, or null when the cause is ordinary
	 * and keeps the legacy non-throwing behavior. A generic typed cause keeps its own category and
	 * message, also in metadata mode; any other failure of a metadata-mode step becomes the given
	 * integrity failure.
	 */
	private RunTerminalException lifecycleTerminalFailure(
					final IntegrityTerminalException.Category category,
					final String integrityMessage,
					final Throwable cause) {
		final var typed = RunTerminalException.find(cause);
		if (typed instanceof IntegrityTerminalException || (typed == null && integrityModeEnabled)) {
			return terminalFailure(category, integrityMessage, cause);
		}
		return typed == null ? null : typed.withStepId(loadStepId());
	}

	protected final IntegrityTerminalException terminalFailure(
					final IntegrityTerminalException.Category category,
					final String message,
					final Throwable cause) {
		final var existing = IntegrityTerminalException.find(cause);
		return existing == null
						? new IntegrityTerminalException(category, loadStepId(), message, cause)
						: existing.withStepId(loadStepId());
	}

	protected final IntegrityTerminalException appendTerminalFailure(
					final IntegrityTerminalException current,
					final IntegrityTerminalException.Category category,
					final String message,
					final Throwable cause) {
		final var failure = terminalFailure(category, message, cause);
		if (current == null) {
			return failure;
		}
		if (failure != current) {
			current.addSuppressed(failure);
		}
		return current;
	}

	/**
	 * Bounds one lifecycle RPC/context phase independently from the request-drain budget.
	 * A two-second floor lets a zero-drain configuration close and recover admission while
	 * retaining room for the generator's one-second cooperative task-stop wait.
	 */
	protected final long durationStopPhaseDeadlineNanos() {
		final long configuredNanos = TimeUnit.SECONDS.toNanos(
						Math.max(0, config.intVal("load-op-wait-limit")));
		return durationDeadlineNanos(
						Math.max(DURATION_STOP_PHASE_MIN_TIMEOUT_NANOS, configuredNanos));
	}

	/** Returns a monotonic deadline using signed-difference-safe nanoTime arithmetic. */
	protected static long durationDeadlineNanos(final long budgetNanos) {
		return durationDeadlineNanos(System.nanoTime(), budgetNanos);
	}

	/** Returns a deadline relative to an existing monotonic boundary. */
	protected static long durationDeadlineNanos(
					final long boundaryNanos, final long budgetNanos) {
		return DurationTime.deadlineAfter(boundaryNanos, budgetNanos);
	}

	private static String safeStepId(final Config config) {
		try {
			return config.stringVal("load-step-id");
		} catch (final RuntimeException ignored) {
			return null;
		}
	}

	protected int avgPeriod(final Config metricsConfig) {
		final Object metricsAvgPeriodRaw = metricsConfig.val("average-period");
		if (metricsAvgPeriodRaw instanceof String) {
			return (int) TimeUtil.getTimeInSeconds((String) metricsAvgPeriodRaw);
		} else {
			return TypeUtil.typeConvert(metricsAvgPeriodRaw, int.class);
		}
	}
}

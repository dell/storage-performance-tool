package com.dell.spt.base.load.step.client;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.concurrent.ServiceTaskExecutor;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.integrity.IntegrityManifestCompletion;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.ItemType;
import com.dell.spt.base.load.step.DurationAwaitStatus;
import com.dell.spt.base.load.step.LoadStep;
import com.dell.spt.base.load.step.LoadStepFactory;
import com.dell.spt.base.load.step.linear.LinearLoadStepClient;
import com.dell.spt.base.load.step.service.LoadStepManagerServiceImpl;
import com.dell.spt.base.load.step.service.LoadStepService;
import com.dell.spt.base.load.step.service.LoadStepServiceImpl;
import com.dell.spt.base.load.step.service.file.FileManagerServiceImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.deletion.DeleteArtifacts;
import com.dell.spt.base.item.op.deletion.DeleteObjectLifecycleSnapshot;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManager;
import com.dell.spt.base.metrics.MetricsManagerImpl;
import com.dell.spt.base.metrics.MetricsConstants;
import com.dell.spt.base.load.step.client.metrics.MetricsAggregator;
import com.dell.spt.base.metrics.context.DistributedMetricsContext;
import com.dell.spt.base.metrics.context.MetricsContext;
import com.dell.spt.base.metrics.snapshot.AllMetricsSnapshot;
import com.dell.spt.base.metrics.snapshot.ConcurrencyMetricSnapshot;
import com.dell.spt.base.metrics.snapshot.DeleteMetricsSnapshot;
import com.dell.spt.base.metrics.snapshot.DistributedAllMetricsSnapshot;
import com.dell.spt.base.metrics.snapshot.RateMetricSnapshot;
import com.dell.spt.base.metrics.snapshot.TimingMetricSnapshot;
import com.dell.spt.base.svc.ServiceUtil;
import com.github.akurilov.confuse.Config;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.rmi.RemoteException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;

/**
 * Comprehensive unit tests for LoadStepClientBase.
 * 
 * Tests cover constructor behavior, configuration access, initialization logic,
 * copy instance functionality, lifecycle management, and error handling.
 */
@DisplayName("LoadStepClientBase Tests")
class LoadStepClientBaseTest {
	private static final int BLOCKING_PHASE_WIDTH = 8;
	private static final long TRAILING_SLICE_CLIENT_AWAIT_SECONDS = 30;
	private static final long BLOCKING_PROBE_SETUP_TIMEOUT_SECONDS = 15;
	private static final long TRAILING_SLICE_COMPLETION_TIMEOUT_SECONDS = 2;
	private static final String REAL_RMI_STEP_TYPE = "duration-rmi-test";

	private Config testConfig;
	private List<Extension> extensions;
	private List<Config> ctxConfigs;
	private MetricsManager mockMetricsManager;

	@TempDir
	Path tempDir;

	@BeforeEach
	void setUp() {
		testConfig = TestConfigBuilder.config();
		extensions = Collections.emptyList();
		ctxConfigs = Collections.emptyList();
		mockMetricsManager = mock(MetricsManager.class);
	}

	@SuppressWarnings("unchecked")
	private TestLoadStepClient clientWithLocalSlice(final LoadStep slice) {
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn("test-load-step");
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(slice);
		testConfig.val("item-data-input-compressibility", 0.0);
		testConfig.val("item-data-dedupable", false);
		testConfig.val("item-data-verify", false);
		return new TestLoadStepClient(testConfig, List.of(factory), ctxConfigs, mockMetricsManager);
	}

	private static final String STOPPED_STEP_REFUSAL = "this step object has been stopped and cannot be started again; a step object runs once. "
					+ "Build a new step from a prototype with config() and run that.";

	private static void assertStoppedStepRefusal(final TestLoadStepClient client, final RunTerminalException failure) {
		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
		assertEquals(client.loadStepId(), failure.stepId());
		assertEquals(STOPPED_STEP_REFUSAL, failure.getMessage());
	}

	/** A NOOP step: it has no lifecycle artifact, which a mocked slice would not write. */
	private TestLoadStepClient noopClientWithLocalSlice(final LoadStep slice) {
		testConfig.val("load-op-type", "noop");
		return clientWithLocalSlice(slice);
	}

	@SuppressWarnings("unchecked")
	private static int stepSliceCount(final LoadStepClientBase<?> client) throws Exception {
		final Field field = LoadStepClientBase.class.getDeclaredField("stepSlices");
		field.setAccessible(true);
		return ((List<LoadStep>) field.get(client)).size();
	}

	@Test
	void aStoppedStepRefusesAnotherStartAndStillCloses() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		final var client = noopClientWithLocalSlice(slice);
		client.start();
		client.stop();
		final var slices = stepSliceCount(client);

		final var failure = assertThrows(RunTerminalException.class, client::start);

		assertStoppedStepRefusal(client, failure);
		assertTrue(client.isStopped(), "the refused start leaves the step stopped");
		assertEquals(1, client.getInitCallCount());
		assertEquals(slices, stepSliceCount(client));
		verify(slice, times(1)).start();
		client.close();
		assertTrue(client.isClosed());
		verify(slice, times(1)).close();
	}

	@Test
	void runOnAStoppedStepEndsTheRunWithTheRefusalAndClosesTheStep() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		final var client = noopClientWithLocalSlice(slice);
		client.start();
		client.stop();

		final var failure = assertThrows(RunTerminalException.class, client::run);

		assertStoppedStepRefusal(client, failure);
		assertSame(failure, client.runFailure());
		assertEquals(1, client.getInitCallCount());
		verify(slice, times(1)).start();
		assertTrue(client.isClosed());
		verify(slice, times(1)).close();
	}

	@Test
	void aStepStoppedBeforeItStartedIsRefusedTheSameWay() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		final var client = noopClientWithLocalSlice(slice);
		client.stop();

		final var failure = assertThrows(RunTerminalException.class, client::start);

		assertStoppedStepRefusal(client, failure);
		assertEquals(0, client.getInitCallCount());
		verify(slice, never()).start();
		client.close();
		assertTrue(client.isClosed());
	}

	@Test
	void aStepStoppedAndClosedWithoutARestartIsNotRefused() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		final var client = noopClientWithLocalSlice(slice);
		client.start();
		client.stop();
		assertDoesNotThrow(client::close);
		assertTrue(client.isClosed());
		assertNull(client.runFailure());
	}

	private static final String STEP_ID_GENERATED = "load-step-idAutoGenerated";

	private static Map<String, Object> stepIdArgs(final String stepId) {
		return Map.of("load", Map.of("step", Map.of("id", stepId)));
	}

	/** A started step whose id the engine generated, or the user set; its slice is a mock. */
	private TestLoadStepClient startedClient(final boolean idGenerated) throws Exception {
		testConfig.val("load-step-id", "first-step-id");
		testConfig.val(STEP_ID_GENERATED, idGenerated);
		// As a prototype has none: config() refuses a step that has contexts.
		ctxConfigs = null;
		final var client = noopClientWithLocalSlice(mock(LoadStep.class));
		client.start();
		assertFalse(client.getEffectiveConfig().boolVal(STEP_ID_GENERATED), "slices need the id as set");
		return client;
	}

	@Test
	void aConfigCopyOfAStartedStepGeneratesItsOwnId() throws Exception {
		final var client = startedClient(true);
		try {
			final var copy = client.config(Map.of());

			assertTrue(copy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
			assertTrue(copy.config(Map.of()).getEffectiveConfig().boolVal(STEP_ID_GENERATED), "a copy of the copy too");
			assertFalse(client.getEffectiveConfig().boolVal(STEP_ID_GENERATED), "the step keeps its own state");
			assertEquals("first-step-id", client.loadStepId());
		} finally {
			client.close();
		}
	}

	@Test
	void anAppendCopyOfAStartedStepGeneratesItsOwnId() throws Exception {
		final var client = startedClient(true);
		try {
			final var copy = client.append(Map.of());

			assertTrue(copy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
			assertEquals(1, copy.getCtxConfigsCount());
			assertTrue(copy.getCtxConfigs().get(0).boolVal(STEP_ID_GENERATED));
			assertFalse(client.getEffectiveConfig().boolVal(STEP_ID_GENERATED), "the step keeps its own state");
		} finally {
			client.close();
		}
	}

	@Test
	void anIdInAnAppendedContextDoesNotNameTheCopyOfAStartedStep() throws Exception {
		final var client = startedClient(true);
		try {
			final var copy = client.append(stepIdArgs("context-id"));

			assertTrue(copy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
			assertEquals("context-id", copy.getCtxConfigs().get(0).stringVal("load-step-id"));
		} finally {
			client.close();
		}
	}

	@Test
	void aConfigCopyOfAStartedStepKeepsTheIdItsArgsSet() throws Exception {
		final var client = startedClient(true);
		try {
			final var copy = client.config(stepIdArgs("own-id"));

			assertEquals("own-id", copy.loadStepId());
			assertFalse(copy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
		} finally {
			client.close();
		}
	}

	@Test
	void copiesOfAStartedStepKeepAUserSetId() throws Exception {
		final var client = startedClient(false);
		try {
			final var configCopy = client.config(Map.of());
			final var appendCopy = client.append(Map.of());

			assertEquals("first-step-id", configCopy.loadStepId());
			assertFalse(configCopy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
			assertEquals("first-step-id", appendCopy.loadStepId());
			assertFalse(appendCopy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
			assertFalse(appendCopy.getCtxConfigs().get(0).boolVal(STEP_ID_GENERATED));
		} finally {
			client.close();
		}
	}

	@Test
	void copiesOfAnUnusedStepKeepItsIdState() {
		testConfig.val("load-step-id", "unused-step-id");
		testConfig.val(STEP_ID_GENERATED, true);
		ctxConfigs = null;
		final var client = noopClientWithLocalSlice(mock(LoadStep.class));

		final var configCopy = client.config(Map.of());
		final var appendCopy = client.append(Map.of());

		assertEquals("unused-step-id", configCopy.loadStepId());
		assertTrue(configCopy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
		assertEquals("unused-step-id", appendCopy.loadStepId());
		assertTrue(appendCopy.getEffectiveConfig().boolVal(STEP_ID_GENERATED));
		assertTrue(appendCopy.getCtxConfigs().get(0).boolVal(STEP_ID_GENERATED));
	}

	@Test
	void anIdInAnAppendedMapMarksItsContextIdAsSet() {
		testConfig.val("load-step-id", "none-initial");
		testConfig.val(STEP_ID_GENERATED, true);
		ctxConfigs = null;
		final var client = noopClientWithLocalSlice(mock(LoadStep.class));

		final var copy = client.append(stepIdArgs("context-id")).append(Map.of());

		assertEquals("context-id", copy.getCtxConfigs().get(0).stringVal("load-step-id"));
		assertFalse(copy.getCtxConfigs().get(0).boolVal(STEP_ID_GENERATED), "the context's id is set");
		assertEquals("none-initial", copy.getCtxConfigs().get(1).stringVal("load-step-id"));
		assertTrue(copy.getCtxConfigs().get(1).boolVal(STEP_ID_GENERATED), "as copied from the base");
		assertTrue(copy.getEffectiveConfig().boolVal(STEP_ID_GENERATED), "the base still generates its id");
		assertEquals("none-initial", copy.loadStepId());
	}

	@Test
	void anAppendedMapThatSetsAnIdAndTheFlagKeepsItsId() {
		testConfig.val("load-step-id", "none-initial");
		testConfig.val(STEP_ID_GENERATED, true);
		ctxConfigs = null;
		final var client = noopClientWithLocalSlice(mock(LoadStep.class));

		final var copy = client.append(
						Map.of("load", Map.of("step", Map.of("id", "take-this-context-id", "idAutoGenerated", true))));

		assertEquals("take-this-context-id", copy.getCtxConfigs().get(0).stringVal("load-step-id"));
		assertFalse(copy.getCtxConfigs().get(0).boolVal(STEP_ID_GENERATED), "a map that sets an id has its id set");
	}

	@Test
	void aSliceThatFailsToStartFailsTheRun() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		when(slice.start()).thenThrow(new IllegalStateException("No item input available"));
		final var client = clientWithLocalSlice(slice);
		final var failure = assertThrows(RunTerminalException.class, client::run);
		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
		assertEquals("engine 1 of 1 did not start; see the engine log", failure.getMessage());
	}

	@Test
	void aSliceFailureThatAlreadyHasACauseKeepsIt() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		when(slice.start()).thenThrow(new RunTerminalException(
						IntegrityTerminalException.Category.INPUT, "items file line 7 is blank", null));
		final var client = clientWithLocalSlice(slice);
		final var failure = assertThrows(RunTerminalException.class, client::run);
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertEquals("items file line 7 is blank", failure.getMessage());
	}

	// The client lists an input path into the engines' items files before any engine builds its load
	// generator, so the copy layout check runs here, on the step's own configuration.
	@Test
	void aCopyOntoItsOwnSourceFailsTheRunBeforeAnyEngineStarts() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		testConfig.val("storage-driver-type", "fs");
		testConfig.val("load-op-type", "create");
		testConfig.val("item-input-file", null);
		testConfig.val("item-input-path", tempDir.resolve("src").toString());
		testConfig.val("item-output-path", tempDir.toString());
		final var client = clientWithLocalSlice(slice);

		final var failure = assertThrows(RunTerminalException.class, client::run);

		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
		assertTrue(failure.getMessage().startsWith("The copy output path \"" + tempDir + "\" is the item input path"),
						failure.getMessage());
		verify(slice, never()).start();
	}

	/** The step types that keep {@code create} as the type of a configuration whose input they list. */
	private enum StepShape {
		/** Operations mixed by weight, as the mixed step: the input is only the GET and STAT pool. */
		MIXED,
		/** Each context runs its own sub-load, as the weighted step; the base is unused. */
		WEIGHTED,
		/** Each context runs a sub-step, as the pipeline step; only the first reads its input. */
		PIPELINE
	}

	private static final class ShapedClient extends TestLoadStepClient {
		private final StepShape shape;

		ShapedClient(final StepShape shape, final Config config, final List<Extension> extensions,
						final List<Config> ctxConfigs, final MetricsManager metricsMgr) {
			super(config, extensions, ctxConfigs, metricsMgr);
			this.shape = shape;
		}

		@Override
		protected boolean mixesOperations() {
			return shape == StepShape.MIXED;
		}

		@Override
		protected boolean controlsOperations(final int contextIndex) {
			return shape == StepShape.MIXED ? contextIndex == BASE_CONFIG : contextIndex != BASE_CONFIG;
		}

		@Override
		protected boolean suppliesItems(final int contextIndex) {
			return shape == StepShape.PIPELINE ? contextIndex == 0 : controlsOperations(contextIndex);
		}
	}

	@SuppressWarnings("unchecked")
	private ShapedClient shapedClientWithLocalSlice(final StepShape shape, final LoadStep slice) {
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn("test-load-step");
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(slice);
		return new ShapedClient(shape, testConfig, List.of(factory), ctxConfigs, mockMetricsManager);
	}

	/** Sets an {@code fs} copy of {@code tempDir/src} onto {@code tempDir}, which empties every source. */
	private Config fsCopyOntoItsSource(final Config config, final String opType) {
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		config.val("storage-driver-type", "fs");
		config.val("load-op-type", opType);
		config.val("item-input-file", null);
		config.val("item-input-path", tempDir.resolve("src").toString());
		config.val("item-output-path", tempDir.toString());
		return config;
	}

	/** A slice that reports its start, so a run that reaches the engines fails as an engine failure. */
	private static LoadStep sliceThatReportsItsStart() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		when(slice.start()).thenThrow(new IllegalStateException("the engine was started"));
		return slice;
	}

	private static void assertTheEngineWasStarted(final LoadStep slice, final RunTerminalException failure)
					throws Exception {
		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category(), failure.getMessage());
		assertEquals("engine 1 of 1 did not start; see the engine log", failure.getMessage());
		verify(slice).start();
	}

	// A mixed step keeps the default create type, but its PUTs name new items: the listed input is
	// only its pool, so an output path equal to the pool's path is not a copy onto the source.
	@Test
	void aMixedStepWhosePoolPathIsItsOutputPathIsNotRefused() throws Exception {
		final var slice = sliceThatReportsItsStart();
		fsCopyOntoItsSource(testConfig, "create");
		final var client = shapedClientWithLocalSlice(StepShape.MIXED, slice);

		assertTheEngineWasStarted(slice, assertThrows(RunTerminalException.class, client::run));
	}

	// The weighted step runs its contexts and leaves the base unused, so only a context that copies is
	// refused, whatever the base says.
	@Test
	void aWeightedStepIsCheckedOnlyInItsContextsThatCopy() throws Exception {
		fsCopyOntoItsSource(testConfig, "create");
		ctxConfigs = List.of(fsCopyOntoItsSource(TestConfigBuilder.config(), "read"),
						fsCopyOntoItsSource(TestConfigBuilder.config(), "noop"));
		final var reads = sliceThatReportsItsStart();
		assertTheEngineWasStarted(reads, assertThrows(RunTerminalException.class,
						shapedClientWithLocalSlice(StepShape.WEIGHTED, reads)::run));

		ctxConfigs = List.of(fsCopyOntoItsSource(TestConfigBuilder.config(), "read"),
						fsCopyOntoItsSource(TestConfigBuilder.config(), "create"));
		final var copies = sliceThatReportsItsStart();
		final var failure = assertThrows(RunTerminalException.class,
						shapedClientWithLocalSlice(StepShape.WEIGHTED, copies)::run);
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category(), failure.getMessage());
		verify(copies, never()).start();
	}

	// Each later pipeline sub-step reads the results of the one before, not its item input, so only the
	// first sub-step is checked.
	@Test
	void aPipelineIsCheckedOnlyInItsFirstSubStep() throws Exception {
		fsCopyOntoItsSource(testConfig, "create");
		ctxConfigs = List.of(fsCopyOntoItsSource(TestConfigBuilder.config(), "read"),
						fsCopyOntoItsSource(TestConfigBuilder.config(), "create"));
		final var later = sliceThatReportsItsStart();
		assertTheEngineWasStarted(later, assertThrows(RunTerminalException.class,
						shapedClientWithLocalSlice(StepShape.PIPELINE, later)::run));

		ctxConfigs = List.of(fsCopyOntoItsSource(TestConfigBuilder.config(), "create"),
						fsCopyOntoItsSource(TestConfigBuilder.config(), "read"));
		final var first = sliceThatReportsItsStart();
		final var failure = assertThrows(RunTerminalException.class,
						shapedClientWithLocalSlice(StepShape.PIPELINE, first)::run);
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category(), failure.getMessage());
		verify(first, never()).start();
	}

	// A linear step that does not create lists its input as the items it reads or changes.
	@Test
	void aLinearStepThatDoesNotCreateIsNotRefused() throws Exception {
		for (final var opType : List.of("read", "noop")) {
			setUp();
			final var slice = sliceThatReportsItsStart();
			fsCopyOntoItsSource(testConfig, opType);
			final var client = clientWithLocalSlice(slice);

			assertTheEngineWasStarted(slice, assertThrows(RunTerminalException.class, client::run));
		}
	}

	@Test
	void aFailureOnOneEngineOfSeveralSaysWhichEngine() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final var typed = new RunTerminalException(
						IntegrityTerminalException.Category.INPUT, "items file line 7 is blank", null);
		final var failure = client.sliceStartFailure(new IllegalStateException("wrapped", typed), 1, 2);
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertEquals("engine 2 of 2: items file line 7 is blank", failure.getMessage());
		assertEquals(client.loadStepId(), failure.stepId());

		final var untyped = client.sliceStartFailure(new IllegalStateException("host:1099 refused"), 1, 3);
		assertEquals(IntegrityTerminalException.Category.EXECUTION, untyped.category());
		assertEquals("engine 2 of 3 did not start; see the engine log", untyped.getMessage());
	}

	@Test
	void aSliceFailureUnderTheBarrierKeepsItsCategoryAndNamesItsEngine() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final var typed = new RunTerminalException(
						IntegrityTerminalException.Category.INPUT, "items file line 7 is blank", null);
		final var input = client.barrierStartFailure(new IllegalStateException("wrapped", typed), "entry", 0, 2);
		assertEquals(IntegrityTerminalException.Category.INPUT, input.category());
		assertEquals(client.loadStepId(), input.stepId());
		assertEquals("Step " + client.loadStepId() + " did not start: entry: items file line 7 is blank", input.getMessage());

		final var other = client.barrierStartFailure(new IllegalStateException("refused"), "198.51.100.12:1099", 1, 2);
		assertEquals(IntegrityTerminalException.Category.EXECUTION, other.category());
		assertEquals("Step " + client.loadStepId() + " did not start: 198.51.100.12:1099: see the engine log", other.getMessage());

		// A worker's own exception crosses RMI inside a ServerException; its text stays in the entry's log.
		final var remote = client.barrierStartFailure(
						new java.rmi.ServerException(
										"RemoteException occurred in server thread", new IllegalStateException("boom 192.0.2.7 token=abc")),
						"198.51.100.12:1099", 1, 2);
		assertEquals(IntegrityTerminalException.Category.EXECUTION, remote.category());
		assertEquals("Step " + client.loadStepId() + " did not start: 198.51.100.12:1099: see the engine log", remote.getMessage());
		for (final String leak : List.of("boom", "192.0.2.7", "RemoteException")) {
			assertFalse(remote.getMessage().contains(leak), remote.getMessage());
		}

		final var typedRemote = client.barrierStartFailure(
						new java.rmi.ServerException("RemoteException occurred in server thread", typed), "198.51.100.12:1099", 1, 2);
		assertEquals(IntegrityTerminalException.Category.INPUT, typedRemote.category());
		assertEquals(
						"Step " + client.loadStepId() + " did not start: 198.51.100.12:1099: items file line 7 is blank",
						typedRemote.getMessage());

		final var unreachable = client.barrierStartFailure(
						new java.rmi.ConnectException("Connection refused to host: 198.51.100.12"), "198.51.100.12:1099", 1, 2);
		assertEquals(
						"Step " + client.loadStepId() + " did not start: 198.51.100.12:1099: the engine could not be reached",
						unreachable.getMessage());
	}

	@Test
	void aStopThatCutsASliceStartShortStaysAStop() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		when(slice.start()).thenAnswer(call -> {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("closed by the stop");
		});
		final var client = clientWithLocalSlice(slice);
		try {
			assertThrows(InterruptedException.class, client::run);
		} finally {
			Thread.interrupted();
		}
	}

	@Test
	void aStopWhileResolvingANodeIsAStopAndNotAResolveFailure() throws Exception {
		final var client = clientWithUnresolvableNode();
		Thread.currentThread().interrupt();
		try {
			final Throwable stop = assertThrows(Throwable.class, () -> client.refuseStepIdInUse(true));
			assertInstanceOf(InterruptedException.class, stop);
			assertTrue(stop.getMessage().contains(UNRESOLVED_NODE), stop.getMessage());
		} finally {
			Thread.interrupted();
		}
	}

	@Test
	void aNodeThatCannotBeResolvedWithoutAStopIsAFailure() throws Exception {
		final var client = clientWithUnresolvableNode();
		final var failure = assertThrows(IllegalStateException.class, () -> client.refuseStepIdInUse(true));
		assertTrue(failure.getMessage().contains(UNRESOLVED_NODE), failure.getMessage());
	}

	private static final String UNRESOLVED_NODE = "198.51.100.20:1099";

	private static TestLoadStepClient clientWithUnresolvableNode() throws Exception {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "unresolved-node-step");
		config.val("load-step-idAutoGenerated", false);
		config.val("load-step-node-addrs", List.of(UNRESOLVED_NODE));
		return new TestLoadStepClient(config, List.of(), List.of(), mock(MetricsManager.class))
						.withNodeFileManagers(Map.of());
	}

	@Test
	void anEmptyItemsFileFailsAnyStepExceptADelete() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		items.configVal("input").val("file", tempDir.resolve("empty.csv").toString());
		final var failure = assertThrows(
						RunTerminalException.class, () -> client.requireAnItemFromAFile(items, OpType.READ));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertEquals("the items file has no items", failure.getMessage());
		assertDoesNotThrow(() -> client.requireAnItemFromAFile(items, OpType.DELETE));
	}

	@Test
	void anEmptyListingIsNotAnEmptyItemsFile() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		items.configVal("input").val("file", null);
		items.configVal("input").val("path", "/bucket");
		assertDoesNotThrow(() -> client.requireAnItemFromAFile(items, OpType.READ));
	}

	@Test
	void aMissingItemsFileFailsAnyStepExceptADelete() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		items.configVal("input").val("file", tempDir.resolve("missing.csv").toString());
		final Config slice = TestConfigBuilder.config();
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> client.distributeNoItemsIfNothingToDelete(items, OpType.READ, ItemType.DATA, List.of(slice), 1));
		assertEquals("the items file \"missing.csv\" could not be opened", failure.getMessage());
	}

	@Test
	void aDeleteOfAFileThatExistsButCantBeOpenedFails() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		final Path present = java.nio.file.Files.createFile(tempDir.resolve("unreadable.bin"));
		items.configVal("input").val("file", present.toString());
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> client.distributeNoItemsIfNothingToDelete(
										items, OpType.DELETE, ItemType.DATA, List.of(TestConfigBuilder.config()), 1));
		assertTrue(failure.getMessage().contains("could not be opened"));
	}

	@Test
	void anItemsPathThatCantBeUsedFailsEvenADelete() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		items.configVal("input").val("file", null);
		items.configVal("input").val("path", "/bucket");
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> client.distributeNoItemsIfNothingToDelete(
										items, OpType.DELETE, ItemType.DATA, List.of(TestConfigBuilder.config()), 1));
		assertEquals("the items input path could not be used", failure.getMessage());
	}

	@Test
	void noConfiguredItemsNeedNoInput() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		items.configVal("input").val("file", null);
		items.configVal("input").val("path", null);
		assertDoesNotThrow(() -> client.distributeNoItemsIfNothingToDelete(
						items, OpType.READ, ItemType.DATA, List.of(TestConfigBuilder.config()), 1));
	}

	@Test
	void theCleanupOfAFileNeverWrittenGivesEverySliceNoItems() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config items = TestConfigBuilder.config().configVal("item");
		items.configVal("input").val("file", tempDir.resolve("never-written.csv").toString());
		final Path slicePath = tempDir.resolve("slice");
		final com.dell.spt.base.load.step.file.FileManager fileManager = mock(com.dell.spt.base.load.step.file.FileManager.class);
		when(fileManager.newTmpFileName()).thenReturn(slicePath.toString());
		final Field fileMgrs = LoadStepClientBase.class.getDeclaredField("fileMgrs");
		fileMgrs.setAccessible(true);
		@SuppressWarnings("unchecked")
		final var managers = (List<com.dell.spt.base.load.step.file.FileManager>) fileMgrs.get(client);
		managers.add(fileManager);
		final Config slice = TestConfigBuilder.config();
		client.distributeNoItemsIfNothingToDelete(items, OpType.DELETE, ItemType.DATA, List.of(slice), 1);
		assertEquals(slicePath.toString(), slice.stringVal("item-input-file"));
	}

	private static List<String> remoteNodes(final int count) {
		final List<String> nodes = new ArrayList<>(count);
		for (int i = 0; i < count; i++) {
			nodes.add("198.51.100." + (12 + i) + ":1099");
		}
		return nodes;
	}

	private static List<Long> countLimits(final List<Config> slices) {
		return slices.stream().map(slice -> slice.longVal("load-op-limit-count")).toList();
	}

	/** The message of a count below the engine count, with the count and the engine count. */
	private static String countBelowEngines(final long count, final int engines) {
		return "the count limit (" + count + ") is below the number of engines (" + engines
						+ "), and each engine needs a count of at least 1: raise the count limit to at least " + engines
						+ " (--object-count, or --seed-objects for a seed step), or pass fewer --test-hosts";
	}

	@Test
	void aCountBelowTheEngineCountFailsTheRun() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = TestConfigBuilder.config();
		config.val("load-op-limit-count", 1L);
		final var failure = assertThrows(
						RunTerminalException.class, () -> client.sliceConfig(config, 2, remoteNodes(1), false, true));
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
		assertEquals(client.loadStepId(), failure.stepId());
		assertEquals(countBelowEngines(1, 2), failure.getMessage());

		config.val("load-op-limit-count", 2L);
		assertEquals(
						countBelowEngines(2, 3),
						assertThrows(
										RunTerminalException.class,
										() -> client.sliceConfig(config, 3, remoteNodes(2), false, true)).getMessage());
	}

	@Test
	void aCountOfAtLeastTheEngineCountGivesEveryEngineACount() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = TestConfigBuilder.config();
		config.val("load-op-limit-count", 4L);
		assertEquals(List.of(2L, 1L, 1L), countLimits(client.sliceConfig(config, 3, remoteNodes(2), false, true)));
		config.val("load-op-limit-count", 9L);
		assertEquals(List.of(3L, 2L, 2L, 2L), countLimits(client.sliceConfig(config, 4, remoteNodes(3), false, true)));
		config.val("load-op-limit-count", 2L);
		assertEquals(List.of(1L, 1L), countLimits(client.sliceConfig(config, 2, remoteNodes(1), false, true)));
		// Splits that gave every engine a count stay as they were.
		config.val("load-op-limit-count", 3L);
		assertEquals(List.of(2L, 1L), countLimits(client.sliceConfig(config, 2, remoteNodes(1), false, true)));
		config.val("load-op-limit-count", 10L);
		assertEquals(List.of(3L, 3L, 3L, 1L), countLimits(client.sliceConfig(config, 4, remoteNodes(3), false, true)));
		// An exact-output step keeps its balanced split.
		config.val("load-op-limit-count", 10L);
		assertEquals(List.of(3L, 3L, 2L, 2L), countLimits(client.sliceConfig(config, 4, remoteNodes(3), true, true)));
	}

	/** A count the step never uses is sliced as it always was: by ceiling, and refused nowhere. */
	@Test
	void aCountThatControlsNoOperationIsSlicedAsItWas() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = TestConfigBuilder.config();
		config.val("load-op-limit-count", 1L);
		assertEquals(List.of(1L, 0L), countLimits(client.sliceConfig(config, 2, remoteNodes(1), false, false)));
		config.val("load-op-limit-count", 2L);
		assertEquals(List.of(1L, 1L, 0L), countLimits(client.sliceConfig(config, 3, remoteNodes(2), false, false)));
		config.val("load-op-limit-count", 4L);
		assertEquals(List.of(2L, 2L, 0L), countLimits(client.sliceConfig(config, 3, remoteNodes(2), false, false)));
		config.val("load-op-limit-count", 10L);
		assertEquals(List.of(3L, 3L, 2L, 2L), countLimits(client.sliceConfig(config, 4, remoteNodes(3), true, false)));
	}

	@Test
	void aStepWithoutACountLimitIsNotRefused() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = TestConfigBuilder.config();
		config.val("load-op-limit-count", 0L);
		assertEquals(List.of(0L, 0L, 0L), countLimits(client.sliceConfig(config, 3, remoteNodes(2), false, true)));
		config.val("load-op-limit-count", 1L);
		assertEquals(List.of(1L), countLimits(client.sliceConfig(config, 1, List.of(), false, true)));
	}

	/** A linear step runs on its base configuration alone; each other step type says which it uses. */
	@Test
	void aLinearStepRunsOnItsBaseConfigurationAlone() throws Exception {
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		assertTrue(client.controlsOperations(LoadStepClientBase.BASE_CONFIG));
		assertTrue(client.suppliesItems(LoadStepClientBase.BASE_CONFIG));
		assertFalse(client.controlsOperations(0));
		assertFalse(client.suppliesItems(0));
	}

	private Config recycleCountRead(final String itemsFile) throws Exception {
		final Config config = TestConfigBuilder.config();
		config.val("item-input-file", itemsFile);
		config.val("load-op-type", "read");
		config.val("load-op-recycle-mode", true);
		config.val("load-op-limit-count", 2L);
		config.val("load-step-limit-time", 0);
		return config;
	}

	@Test
	void aCountBasedRecycleStepWithFewerItemsThanEnginesFails() throws Exception {
		testConfig.val("load-step-limit-time", 0);
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = recycleCountRead(tempDir.resolve("one.csv").toString());
		final var failure = assertThrows(
						RunTerminalException.class, () -> client.requireAnItemPerEngine(config, 1, 2));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertEquals(client.loadStepId(), failure.stepId());
		assertEquals(
						"the items file has 1 item for 2 engines; each engine needs at least one in a step limited by count: "
										+ "add items, or pass fewer --test-hosts",
						failure.getMessage());
		assertEquals(
						"the items file has 3 items for 4 engines; each engine needs at least one in a step limited by count: "
										+ "add items, or pass fewer --test-hosts",
						assertThrows(
										RunTerminalException.class,
										() -> client.requireAnItemPerEngine(config, 3, 4)).getMessage());
		config.val("item-input-file", null);
		config.val("item-input-path", "/bucket");
		assertEquals(
						"the item input has 1 item for 2 engines; each engine needs at least one in a step limited by count: "
										+ "add items, or pass fewer --test-hosts",
						assertThrows(
										RunTerminalException.class,
										() -> client.requireAnItemPerEngine(config, 1, 2)).getMessage());
	}

	@Test
	void anEngineWithoutItemsIsLeftAloneWhenTheStepEndsAnotherWay() throws Exception {
		testConfig.val("load-step-limit-time", 0);
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = recycleCountRead(tempDir.resolve("one.csv").toString());
		assertThrows(RunTerminalException.class, () -> client.requireAnItemPerEngine(config, 1, 2));
		assertDoesNotThrow(() -> client.requireAnItemPerEngine(config, 2, 2), "an item for each engine");
		assertDoesNotThrow(() -> client.requireAnItemPerEngine(config, 0, 2), "no items at all");
		config.val("load-op-recycle-mode", false);
		assertDoesNotThrow(() -> client.requireAnItemPerEngine(config, 1, 2), "not recycled");
		config.val("load-op-recycle-mode", true);
		config.val("load-op-limit-count", 0L);
		assertDoesNotThrow(() -> client.requireAnItemPerEngine(config, 1, 2), "no count limit");

		// The step's time limit ends it, whichever of its configurations the items come from.
		config.val("load-op-limit-count", 2L);
		testConfig.val("load-step-limit-time", "5s");
		final var timed = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		assertDoesNotThrow(() -> timed.requireAnItemPerEngine(config, 1, 2), "the step's time limit");
	}

	/** Only the step's own time limit ends it; one in a context's configuration is never enforced. */
	@Test
	void aContextsTimeLimitAloneDoesNotLeaveAnEngineWithoutItemsAlone() throws Exception {
		testConfig.val("load-step-limit-time", 0);
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config context = recycleCountRead(tempDir.resolve("one.csv").toString());
		context.val("load-step-limit-time", "2s");
		assertThrows(RunTerminalException.class, () -> client.requireAnItemPerEngine(context, 1, 2));
	}

	/** The step fails where its time limit is read, as it always has, and not with this check's error. */
	@Test
	void aTimeLimitThatCantBeReadLeavesTheCheckOut() throws Exception {
		testConfig.val("load-step-limit-time", "500ms");
		final var client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = recycleCountRead(tempDir.resolve("one.csv").toString());
		assertDoesNotThrow(() -> client.requireAnItemPerEngine(config, 1, 2));
	}

	/** Each engine loads its own share to pick from, so random items need one per engine under any limit. */
	@Test
	void randomItemsNeedAnItemOnEveryEngineWhetherLimitedByCountOrByTime() throws Exception {
		testConfig.val("load-step-limit-time", 0);
		final var counted = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		final Config config = recycleCountRead(tempDir.resolve("one.csv").toString());
		config.val("load-op-recycle-mode", false);
		config.val("load-op-randomItems", true);
		final var failure = assertThrows(
						RunTerminalException.class, () -> counted.requireAnItemPerEngine(config, 1, 2));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertEquals(counted.loadStepId(), failure.stepId());
		assertEquals(
						"the items file has 1 item for 2 engines; with --random-objects each engine needs at least one: "
										+ "add items, or pass fewer --test-hosts",
						failure.getMessage());

		// A duration step with no count limit is refused the same way.
		config.val("load-op-limit-count", 0L);
		testConfig.val("load-step-limit-time", "5s");
		final var timed = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		assertEquals(
						failure.getMessage(),
						assertThrows(RunTerminalException.class, () -> timed.requireAnItemPerEngine(config, 1, 2))
										.getMessage());

		assertDoesNotThrow(() -> timed.requireAnItemPerEngine(config, 2, 2), "an item for each engine");
		assertDoesNotThrow(() -> timed.requireAnItemPerEngine(config, 0, 2), "no items at all is checked elsewhere");
		config.val("load-op-randomItems", false);
		assertDoesNotThrow(() -> timed.requireAnItemPerEngine(config, 1, 2), "in order, a duration step runs as before");
	}

	@Test
	void randomItemsAreRequestedOnlyWhenTheSettingIsOn() throws Exception {
		final Config config = recycleCountRead(tempDir.resolve("one.csv").toString());
		assertFalse(LoadStepClientBase.randomItemsRequested(config), "off by default");
		config.val("load-op-randomItems", true);
		assertTrue(LoadStepClientBase.randomItemsRequested(config));
	}

	/** A random-items read checks each item it distributes, so a refused row fails it before any engine reads. */
	@Test
	void onlyARandomItemsReadOfSuppliedItemsChecksTheItemsItDistributes() throws Exception {
		final Config config = recycleCountRead(tempDir.resolve("one.csv").toString());
		assertNull(LoadStepClientBase.distributedItemCheck(config, OpType.READ, true, false), "off by default");
		config.val("load-op-randomItems", true);
		assertNull(LoadStepClientBase.distributedItemCheck(config, OpType.READ, false, false), "supplies no items");
		assertNull(LoadStepClientBase.distributedItemCheck(config, OpType.DELETE, true, false), "not a read");
		assertNull(LoadStepClientBase.distributedItemCheck(config, OpType.READ, true, true), "a mixed step");
		final var check = LoadStepClientBase.distributedItemCheck(config, OpType.READ, true, false);
		assertDoesNotThrow(() -> check.accept(new IntegrityManifestDataItem("bucket", "key", 10, null)));
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> check.accept(new IntegrityManifestDataItem("bucket", "key", 10, "v1")));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
	}

	@Test
	void metadataSliceRunIdMustMatchBeforeStart() throws Exception {
		final LoadStep slice = mock(LoadStep.class);
		when(slice.runId()).thenReturn(77L);
		assertDoesNotThrow(() -> LoadStepClientBase.requireMatchingRunId(slice, 77L));

		when(slice.runId()).thenReturn(78L);
		final var mismatch = assertThrows(
						IntegrityTerminalException.class,
						() -> LoadStepClientBase.requireMatchingRunId(slice, 77L));
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, mismatch.category());
		assertTrue(mismatch.getMessage().contains("expected 77, actual 78"));
	}

	@Test
	void metadataSliceRunIdMustBePositive() {
		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> LoadStepClientBase.requireMatchingRunId(mock(LoadStep.class), 0L));
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
	}

	@Test
	void durationClientFailsWhenAnyOneOfMultipleSlicesExhaustsEarly() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep exhausted = mock(LoadStep.class);
		final LoadStep stillActive = mock(LoadStep.class);
		when(exhausted.await(anyLong(), any(java.util.concurrent.TimeUnit.class))).thenReturn(true);
		when(stillActive.await(anyLong(), any(java.util.concurrent.TimeUnit.class))).thenReturn(false);
		addStepSlice(client, exhausted);
		addStepSlice(client, stillActive);

		final String durationValidityStatus = "overall run already failed duration validity; failure-budget status only";
		final CapturingMessageAppender appender = new CapturingMessageAppender(durationValidityStatus);
		appender.start();
		final var logger = LoggerContext.getContext(false).getLogger(Loggers.MSG.getName());
		logger.addAppender(appender);
		try {
			final var failure = assertThrows(
							IntegrityTerminalException.class,
							() -> client.await(1, java.util.concurrent.TimeUnit.SECONDS));
			assertTrue(failure.getMessage().contains("inventory slice exhausted before the requested duration"));
			assertDoesNotThrow(client::close);
			assertTrue(appender.awaitTarget(1, TimeUnit.SECONDS));
			final List<String> messages = appender.messages();
			assertTrue(messages.stream().anyMatch(message -> message.contains(durationValidityStatus)));
			assertFalse(messages.stream().anyMatch(message -> message.contains(
							"Standalone DELETE completed cleanly")));
		} finally {
			logger.removeAppender(appender);
			appender.stop();
		}
	}

	@Test
	void durationClientFailsClosedWhenAnyRemoteSliceBecomesUnreachable() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep unavailable = mock(LoadStep.class);
		final LoadStep stillActive = mock(LoadStep.class);
		when(unavailable.await(anyLong(), any(java.util.concurrent.TimeUnit.class)))
						.thenThrow(new RemoteException("lost worker"));
		when(stillActive.await(anyLong(), any(java.util.concurrent.TimeUnit.class))).thenReturn(false);
		addStepSlice(client, unavailable);
		addStepSlice(client, stillActive);

		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> client.await(1, java.util.concurrent.TimeUnit.SECONDS));
		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
	}

	@Test
	void durationAwaitUsesShortControlPlanePollsAndAcceptsTheWorkerDeadlineVerdict() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		final AtomicLong longestAwaitNanos = new AtomicLong();
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			final long requestedNanos = invocation.getArgument(1, TimeUnit.class)
							.toNanos(invocation.getArgument(0));
			longestAwaitNanos.accumulateAndGet(requestedNanos, Math::max);
			if (requestedNanos > TimeUnit.SECONDS.toNanos(1)) {
				throw new RemoteException("simulated shipped RMI response timeout");
			}
			return false;
		});
		addStepSlice(client, slice);

		assertDoesNotThrow(() -> client.await(30, TimeUnit.SECONDS));
		assertTrue(longestAwaitNanos.get() <= TimeUnit.SECONDS.toNanos(1));
		verify(slice, atLeastOnce()).durationAwaitStatus();
	}

	@Test
	void durationControllerDeadlineStartsAfterEveryWorkerArmAcknowledges() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep delayedWorker = mock(LoadStep.class);
		final AtomicLong workerDeadlineNanos = new AtomicLong(Long.MAX_VALUE);
		final AtomicLong workerArmedAtNanos = new AtomicLong();
		doAnswer(invocation -> {
			Thread.sleep(250);
			final long armedAtNanos = System.nanoTime();
			final long durationNanos = invocation.getArgument(0, Long.class);
			if (workerArmedAtNanos.compareAndSet(0, armedAtNanos)) {
				workerDeadlineNanos.set(armedAtNanos + durationNanos);
			}
			return null;
		}).when(delayedWorker).startDurationInterval(anyLong());
		when(delayedWorker.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		when(delayedWorker.durationAwaitStatus()).thenReturn(DurationAwaitStatus.REACHED_DEADLINE);
		when(delayedWorker.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addStepSlice(client, delayedWorker);

		assertDoesNotThrow(() -> client.await(200, TimeUnit.MILLISECONDS));
		final Field drainDeadlineField = LoadStepClientBase.class.getDeclaredField(
						"durationDrainDeadlineNanos");
		drainDeadlineField.setAccessible(true);
		final long controllerDeadlineNanos = drainDeadlineField.getLong(client)
						- TimeUnit.SECONDS.toNanos(1);
		assertTrue(
						controllerDeadlineNanos - workerArmedAtNanos.get() >= TimeUnit.MILLISECONDS.toNanos(150),
						() -> "the common controller deadline was established before the worker arm barrier: "
										+ "worker=" + workerDeadlineNanos.get() + ", controller="
										+ controllerDeadlineNanos);
		assertDoesNotThrow(client::close);
		assertNoLiveThreads(
						"spt-delete-duration-prepare-",
						"spt-delete-duration-start-",
						"spt-delete-await-",
						"spt-delete-admission-close-",
						"spt-delete-duration-verdict-",
						"spt-delete-recovery-",
						"spt-delete-drain-",
						"spt-delete-verification-",
						"spt-delete-terminal-validation-",
						"spt-delete-shutdown-",
						"spt-delete-step-stop-");
	}

	@Test
	void preValidationIsAWorkerBarrierBeforeAnyTimedAdmissionCanOpen() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-delete-preValidation", true);
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep first = mock(LoadStep.class);
		final LoadStep failing = mock(LoadStep.class);
		addStepSlice(client, first);
		addStepSlice(client, failing);
		final AtomicInteger started = new AtomicInteger();
		doAnswer(invocation -> {
			started.incrementAndGet();
			return null;
		}).when(first).startDeleteInventoryPreValidation();
		doAnswer(invocation -> {
			started.incrementAndGet();
			return null;
		}).when(failing).startDeleteInventoryPreValidation();
		when(first.isDeleteInventoryPreValidationComplete()).thenAnswer(invocation -> {
			assertEquals(2, started.get(), "a worker was polled before every pre-validation started");
			return true;
		});
		when(failing.isDeleteInventoryPreValidationComplete()).thenThrow(
						new RemoteException("strict pre-validation failed"));
		final IntegrityTerminalException failure = assertThrows(
						IntegrityTerminalException.class,
						client::validateDeleteInventoriesBeforeAdmission);

		assertTrue(failure.getMessage().contains("pre-validation"));
		verify(first).skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
		verify(failing).skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
		verify(first, never()).startDurationInterval(anyLong());
		verify(failing, never()).startDurationInterval(anyLong());
		verify(first, never()).releaseObjectFailureBudgetAdmission();
		verify(failing, never()).releaseObjectFailureBudgetAdmission();
	}

	@Test
	void strictPreFailureWaitsForEveryPendingPeerToFinishItsMandatoryPass() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-delete-preValidation", true);
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep pending = mock(LoadStep.class);
		final LoadStep failing = mock(LoadStep.class);
		addStepSlice(client, pending);
		addStepSlice(client, failing);
		final AtomicInteger pendingPolls = new AtomicInteger();
		when(pending.isDeleteInventoryPreValidationComplete())
						.thenAnswer(invocation -> pendingPolls.incrementAndGet() > 1);
		when(failing.isDeleteInventoryPreValidationComplete()).thenThrow(
						new RemoteException("strict pre-validation failed"));

		final IntegrityTerminalException failure = assertThrows(
						IntegrityTerminalException.class,
						client::validateDeleteInventoriesBeforeAdmission);

		assertTrue(failure.getMessage().contains("pre-validation"));
		assertEquals(2, pendingPolls.get(),
						"a peer failure released the distributed barrier before the pending full pass completed");
		verify(pending).skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
		verify(failing).skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
	}

	@Test
	void failedStrictPreAbortPropagationCannotFallThroughToPostVerification() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-delete-preValidation", true);
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep locallyPassing = mock(LoadStep.class);
		final LoadStep locallyFailing = mock(LoadStep.class);
		addStepSlice(client, locallyPassing);
		addStepSlice(client, locallyFailing);
		when(locallyPassing.isDeleteInventoryPreValidationComplete()).thenReturn(true);
		when(locallyFailing.isDeleteInventoryPreValidationComplete()).thenThrow(
						new RemoteException("strict pre-validation failed"));
		doThrow(new RemoteException("abort propagation unavailable"))
						.when(locallyPassing)
						.skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
		when(locallyPassing.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		when(locallyFailing.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		when(locallyPassing.isDeleteInventoryVerificationCompleteForStepStop()).thenReturn(true);
		when(locallyFailing.isDeleteInventoryVerificationCompleteForStepStop()).thenReturn(true);

		final IntegrityTerminalException failure = assertThrows(
						IntegrityTerminalException.class,
						client::validateDeleteInventoriesBeforeAdmission);
		assertTrue(java.util.Arrays.stream(failure.getSuppressed())
						.anyMatch(suppressed -> suppressed.getMessage().contains("propagate strict pre-validation abort")));

		assertDoesNotThrow(client::doShutdown);
		verify(locallyPassing, never()).verifyDeleteInventoryForStepStop();
		verify(locallyFailing, never()).verifyDeleteInventoryForStepStop();
	}

	/** A slice closes its verification evidence when it stops, so that has to come after post-verification. */
	@Test
	void awaitRunsPostVerificationBeforeItStopsTheSlicesAfterPreValidation() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-delete-preValidation", true);
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		addStepSlice(client, slice);

		client.validateDeleteInventoriesBeforeAdmission();
		assertTrue(client.await(30, TimeUnit.SECONDS));

		final var order = org.mockito.Mockito.inOrder(slice);
		order.verify(slice).verifyDeleteInventoryForStepStop();
		order.verify(slice).stop();
	}

	/** Without pre-validation a slice verifies during its own shutdown, as it always has. */
	@Test
	void awaitLeavesTheStopOrderAloneWithoutPreValidation() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		addStepSlice(client, slice);

		assertTrue(client.await(30, TimeUnit.SECONDS));

		verify(slice).stop();
		verify(slice, never()).verifyDeleteInventoryForStepStop();
	}

	/** One poller, as on an entry with fewer CPUs than slices: a queued slice must not restart the limit. */
	@Test
	void awaitEndsAtTheTimeLimitWhenSlicesOutnumberThePollers() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						testConfig, extensions, ctxConfigs, mockMetricsManager);
		final List<AtomicInteger> polls = new ArrayList<>();
		for (int i = 0; i < 3; i++) {
			final AtomicInteger slicePolls = new AtomicInteger();
			polls.add(slicePolls);
			final LoadStep slice = mock(LoadStep.class);
			when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
				slicePolls.incrementAndGet();
				Thread.sleep(1);
				return false;
			});
			addRawStepSlice(client, slice);
		}

		final long startedNanos = System.nanoTime();
		final boolean completed = awaitOnOnePoller(client, 1, TimeUnit.SECONDS);
		final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);

		assertFalse(completed);
		assertTrue(elapsedMillis >= 950, "returned before the limit, after " + elapsedMillis + " ms");
		// The first slice holds the only poller to the limit. Each later one gets its single poll, not a new limit.
		assertTrue(polls.stream().allMatch(slicePolls -> slicePolls.get() > 0), "a slice was never polled: " + polls);
		assertTrue(polls.stream().filter(slicePolls -> slicePolls.get() > 1).count() <= 1, "polled past the limit: " + polls);
	}

	/** Only a poll reports a slice's terminal failure, so a slice queued until the limit must still get one. */
	@Test
	void aSliceQueuedUntilTheLimitStillReportsItsTerminalFailure() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						testConfig, extensions, ctxConfigs, mockMetricsManager);
		final IntegrityTerminalException terminal = new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION, "slice failed");
		final AtomicReference<LoadStep> firstPolled = new AtomicReference<>();
		for (int i = 0; i < 3; i++) {
			final LoadStep slice = mock(LoadStep.class);
			when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
				if (firstPolled.compareAndSet(null, slice) || firstPolled.get() == slice) {
					Thread.sleep(1);
					return false;
				}
				throw terminal;
			});
			addRawStepSlice(client, slice);
		}

		final ExecutionException failure = assertThrows(
						ExecutionException.class, () -> awaitOnOnePoller(client, 200, TimeUnit.MILLISECONDS));

		assertNotNull(IntegrityTerminalException.find(failure), "the slice's failure was lost");
	}

	@Test
	void awaitWithNoTimeAllowedPollsNoSlice() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						testConfig, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		addRawStepSlice(client, slice);

		assertFalse(awaitOnOnePoller(client, 0, TimeUnit.SECONDS));

		verify(slice, never()).await(anyLong(), any(TimeUnit.class));
	}

	@Test
	void awaitCompletesEverySliceBeforeTheLimitWithFewerPollersThanSlices() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						testConfig, extensions, ctxConfigs, mockMetricsManager);
		final List<LoadStep> slices = new ArrayList<>();
		for (int i = 0; i < 3; i++) {
			final LoadStep slice = mock(LoadStep.class);
			when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(false, true);
			slices.add(slice);
			addRawStepSlice(client, slice);
		}

		assertTrue(awaitOnOnePoller(client, 30, TimeUnit.SECONDS));

		for (final LoadStep slice : slices) {
			verify(slice, times(2)).await(1, TimeUnit.MILLISECONDS);
		}
	}

	/**
	 * A count-limited step passes this timeout: it saturates in milliseconds and must not overflow.
	 * Each slice needs a second poll, which an overflowed deadline would not give it.
	 */
	@Test
	void awaitWithTheLargestTimeoutReturnsAsSoonAsEverySliceIsDone() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						testConfig, extensions, ctxConfigs, mockMetricsManager);
		for (int i = 0; i < 3; i++) {
			final LoadStep slice = mock(LoadStep.class);
			when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(false, true);
			addRawStepSlice(client, slice);
		}

		assertTrue(awaitOnOnePoller(client, Long.MAX_VALUE, TimeUnit.SECONDS));
	}

	/** A parallel stream run inside a pool uses that pool, whatever the CPU count of the test host. */
	private static boolean awaitOnOnePoller(
					final LoadStepClientBase<?> client, final long timeout, final TimeUnit timeUnit)
					throws Exception {
		final ForkJoinPool poller = new ForkJoinPool(1);
		try {
			return poller.submit(() -> client.await(timeout, timeUnit)).get(30, TimeUnit.SECONDS);
		} finally {
			poller.shutdownNow();
		}
	}

	@Test
	void globallySuccessfulPreValidationStillRunsConfiguredPostVerification() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-delete-preValidation", true);
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep first = mock(LoadStep.class);
		final LoadStep second = mock(LoadStep.class);
		addStepSlice(client, first);
		addStepSlice(client, second);

		client.validateDeleteInventoriesBeforeAdmission();
		assertDoesNotThrow(client::doShutdown);

		verify(first).verifyDeleteInventoryForStepStop();
		verify(second).verifyDeleteInventoryForStepStop();
		verify(first, never()).skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
		verify(second, never()).skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure();
	}

	@Test
	@org.junit.jupiter.api.Timeout(value = 5)
	void blockedPreValidationCompletionPollHasABoundedControlPlaneWait() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-delete-preValidation", true);
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep blocked = mock(LoadStep.class);
		addStepSlice(client, blocked);
		when(blocked.isDeleteInventoryPreValidationComplete()).thenAnswer(invocation -> {
			Thread.sleep(TimeUnit.SECONDS.toMillis(10));
			return true;
		});
		final long started = System.nanoTime();
		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class,
							client::validateDeleteInventoriesBeforeAdmission);
			assertTrue(failure.getMessage().contains("pre-validation"));
			assertTrue(
							System.nanoTime() - started < TimeUnit.SECONDS.toNanos(3),
							"verification completion held an unbounded controller wait");
		} finally {
			client.close();
		}
	}

	private static void assertNoLiveThreads(final String... namePrefixes)
					throws InterruptedException {
		final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		List<Thread> liveThreads;
		do {
			liveThreads = Thread.getAllStackTraces().keySet().stream()
							.filter(Thread::isAlive)
							.filter(thread -> java.util.Arrays.stream(namePrefixes)
											.anyMatch(thread.getName()::startsWith))
							.toList();
			if (liveThreads.isEmpty()) {
				return;
			}
			Thread.sleep(10);
		} while (System.nanoTime() < deadlineNanos);
		fail("duration client lifecycle threads remain live: "
						+ liveThreads.stream()
										.map(thread -> thread.getName() + " " + java.util.Arrays.toString(thread.getStackTrace()))
										.toList());
	}

	@Test
	void durationAwaitUsesShortPollsThroughRealRmiForALongRequestedInterval() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep local = mock(LoadStep.class);
		when(local.loadStepId()).thenReturn("real-rmi-duration");
		when(local.durationAwaitStatus()).thenReturn(DurationAwaitStatus.REACHED_DEADLINE);
		when(local.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		final AtomicLong longestAwaitNanos = new AtomicLong();
		when(local.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			final long requestedNanos = invocation.getArgument(1, TimeUnit.class)
							.toNanos(invocation.getArgument(0));
			longestAwaitNanos.accumulateAndGet(requestedNanos, Math::max);
			if (requestedNanos > TimeUnit.SECONDS.toNanos(1)) {
				throw new RemoteException("simulated shipped RMI response timeout");
			}
			return false;
		});
		final String originalHost = System.getProperty("java.rmi.server.hostname");
		System.setProperty("java.rmi.server.hostname", "127.0.0.1");
		LoadStepServiceImpl service = null;
		try {
			final int port;
			try (ServerSocket socket = new ServerSocket(0)) {
				socket.setReuseAddress(true);
				port = socket.getLocalPort();
			}
			service = newRealDurationService(local, port);
			final LoadStepService remote = ServiceUtil.resolve(
							"127.0.0.1", port, service.name(), LoadStepService.class);
			addRawStepSlice(client, remote);

			assertDoesNotThrow(() -> client.await(30, TimeUnit.SECONDS));
			assertTrue(longestAwaitNanos.get() <= TimeUnit.SECONDS.toNanos(1));
			verify(local, atLeastOnce())
							.enforceDispatchedOperationsDeadlineForStepStop(anyLong());
			assertDoesNotThrow(client::close);
			assertTrue(client.isClosed());
		} finally {
			if (service != null && !service.isClosed()) {
				service.close();
			}
			ServiceUtil.shutdown();
			if (originalHost == null) {
				System.clearProperty("java.rmi.server.hostname");
			} else {
				System.setProperty("java.rmi.server.hostname", originalHost);
			}
		}
	}

	@Test
	void compatibilityWorkerFailsClosedWhenItCannotEnforceTheControllerDeadline() {
		final LoadStep compatibilityWorker = mock(LoadStep.class, CALLS_REAL_METHODS);

		final RemoteException failure = assertThrows(
						RemoteException.class,
						() -> compatibilityWorker.enforceDispatchedOperationsDeadlineForStepStop(1L));

		assertTrue(failure.getMessage().contains("does not support"));
		final RemoteException abortFailure = assertThrows(
						RemoteException.class,
						compatibilityWorker::skipDeleteInventoryPostVerificationAfterStrictPreValidationFailure);
		assertTrue(abortFailure.getMessage().contains("does not support"));
	}

	/** A worker's final counts overrule the deadline verdict the controller already holds, and keep their message. */
	@Test
	void finalCountsFoundExhaustedOverruleAReachedDeadlineVerdict() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						durationConfig(), extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.REACHED_DEADLINE);
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doThrow(new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION,
						"Standalone DELETE inventory slice exhausted before the requested duration"))
						.when(slice).validateTerminalStateForStepStop();
		addStepSlice(client, slice);

		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> client.await(1, TimeUnit.MILLISECONDS));

		assertTrue(failure.getMessage().contains("exhausted before the requested duration"), failure.getMessage());
		assertDoesNotThrow(client::close);
	}

	@Test
	void terminalValidationFailureInvalidatesButStillClosesEveryReachableSlice() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-delete-postVerification", true);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep unresolved = mock(LoadStep.class);
		when(unresolved.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		when(unresolved.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doThrow(new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION,
						"unresolved dispatched request"))
						.when(unresolved).validateTerminalStateForStepStop();
		addStepSlice(client, unresolved);

		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> client.await(1, TimeUnit.MILLISECONDS));

		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
		assertTrue(failure.getMessage().contains("unresolved dispatched request"));
		verify(unresolved).recoverQueuedOperationsForStepStop();
		verify(unresolved).startDispatchedOperationsDrainForStepStop(anyLong());
		verify(unresolved).verifyDeleteInventoryForStepStop();
		verify(unresolved).validateTerminalStateForStepStop();
		verify(unresolved).shutdown();
		verify(unresolved).stop();
		assertDoesNotThrow(client::close);
		verify(unresolved).close();
		assertTrue(client.isClosed());
	}

	@Test
	void durationAwaitArmsEverySliceBeforeAnySliceMayRun() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep first = mock(LoadStep.class);
		final LoadStep delayedLast = mock(LoadStep.class);
		final CountDownLatch preparationsEntered = new CountDownLatch(2);
		final CountDownLatch releaseLastPreparation = new CountDownLatch(1);
		final AtomicLong firstArmedAt = new AtomicLong();
		final AtomicLong lastArmedAt = new AtomicLong();
		final AtomicLong firstDurationNanos = new AtomicLong();
		final AtomicLong lastDurationNanos = new AtomicLong();
		doAnswer(invocation -> {
			firstDurationNanos.set(invocation.getArgument(0));
			preparationsEntered.countDown();
			return null;
		}).when(first).prepareDurationInterval(anyLong());
		doAnswer(invocation -> {
			lastDurationNanos.set(invocation.getArgument(0));
			preparationsEntered.countDown();
			assertTrue(releaseLastPreparation.await(1, TimeUnit.SECONDS));
			return null;
		}).when(delayedLast).prepareDurationInterval(anyLong());
		doAnswer(invocation -> {
			firstArmedAt.set(System.nanoTime());
			return null;
		}).when(first).startDurationInterval(anyLong());
		doAnswer(invocation -> {
			lastArmedAt.set(System.nanoTime());
			return null;
		}).when(delayedLast).startDurationInterval(anyLong());
		when(first.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		when(delayedLast.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		addStepSlice(client, first);
		addStepSlice(client, delayedLast);

		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(50, TimeUnit.MILLISECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});
		try {
			assertTrue(preparationsEntered.await(1, TimeUnit.SECONDS));
			verify(first, never()).startDurationInterval(anyLong());
			verify(delayedLast, never()).startDurationInterval(anyLong());
			verify(first, never()).await(anyLong(), any(TimeUnit.class));
			verify(delayedLast, never()).await(anyLong(), any(TimeUnit.class));
		} finally {
			releaseLastPreparation.countDown();
			awaitThread.join(TimeUnit.SECONDS.toMillis(2));
		}

		assertFalse(awaitThread.isAlive());
		assertNull(awaitFailure.get());
		assertEquals(TimeUnit.MILLISECONDS.toNanos(50), firstDurationNanos.get());
		assertEquals(firstDurationNanos.get(), lastDurationNanos.get());
		verify(first).startDurationInterval(firstDurationNanos.get());
		verify(delayedLast).startDurationInterval(firstDurationNanos.get());
		assertTrue(
						Math.abs(firstArmedAt.get() - lastArmedAt.get()) < TimeUnit.SECONDS.toNanos(1),
						"duration arm RPCs were serialized instead of coordinated");
	}

	@Test
	void durationPublicStopCoordinatesEverySliceWithBoundedWorkersAndOneDrainBudget() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-delete-postVerification", true);
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final int sliceCount = BLOCKING_PHASE_WIDTH + 2;
		final AtomicInteger admissionsClosed = new AtomicInteger();
		final AtomicInteger queuesRecovered = new AtomicInteger();
		final AtomicInteger phaseViolations = new AtomicInteger();
		final AtomicInteger activeDrains = new AtomicInteger();
		final AtomicInteger maxActiveDrains = new AtomicInteger();
		final AtomicLong minimumDrainBudgetNanos = new AtomicLong(Long.MAX_VALUE);
		final List<LoadStep> slices = new java.util.ArrayList<>(sliceCount);

		for (int i = 0; i < sliceCount; i++) {
			final LoadStep slice = mock(LoadStep.class);
			when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
			doAnswer(invocation -> {
				admissionsClosed.incrementAndGet();
				return null;
			}).when(slice).closeOperationAdmissionForStepStop();
			doAnswer(invocation -> {
				if (admissionsClosed.get() != sliceCount) {
					phaseViolations.incrementAndGet();
				}
				queuesRecovered.incrementAndGet();
				return null;
			}).when(slice).recoverQueuedOperationsForStepStop();
			doAnswer(invocation -> {
				if (queuesRecovered.get() != sliceCount) {
					phaseViolations.incrementAndGet();
				}
				final long budgetNanos = invocation.getArgument(0);
				minimumDrainBudgetNanos.accumulateAndGet(budgetNanos, Math::min);
				final int active = activeDrains.incrementAndGet();
				maxActiveDrains.accumulateAndGet(active, Math::max);
				try {
					Thread.sleep(Math.min(100, TimeUnit.NANOSECONDS.toMillis(budgetNanos)));
				} finally {
					activeDrains.decrementAndGet();
				}
				return null;
			}).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());
			slices.add(slice);
			addStepSlice(client, slice);
		}

		final long startedNanos = System.nanoTime();
		assertDoesNotThrow(client::stop);
		final long elapsedNanos = System.nanoTime() - startedNanos;

		assertEquals(sliceCount, admissionsClosed.get());
		assertEquals(sliceCount, queuesRecovered.get());
		assertEquals(0, phaseViolations.get());
		assertTrue(maxActiveDrains.get() > 1);
		assertTrue(maxActiveDrains.get() > BLOCKING_PHASE_WIDTH);
		assertTrue(maxActiveDrains.get() <= sliceCount);
		assertTrue(minimumDrainBudgetNanos.get() > 0);
		assertTrue(elapsedNanos < TimeUnit.SECONDS.toNanos(1));
		for (final LoadStep slice : slices) {
			verify(slice).verifyDeleteInventoryForStepStop();
			verify(slice).shutdown();
			verify(slice).stop();
		}
		assertDoesNotThrow(client::close);
	}

	@Test
	void durationStopPreservesAdmissionFailureWithoutCrossingRecoveryBarrier() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final int sliceCount = BLOCKING_PHASE_WIDTH + 1;
		final List<LoadStep> slices = new java.util.ArrayList<>(sliceCount);
		for (int i = 0; i < sliceCount; i++) {
			final LoadStep slice = mock(LoadStep.class);
			if (i == 0) {
				doAnswer(invocation -> {
					throw new RemoteException("admission unavailable");
				}).when(slice).closeOperationAdmissionForStepStop();
			}
			slices.add(slice);
			addStepSlice(client, slice);
		}

		assertDoesNotThrow(client::stop);
		for (final LoadStep slice : slices) {
			verify(slice).closeOperationAdmissionForStepStop();
			verify(slice, never()).recoverQueuedOperationsForStepStop();
			verify(slice, never()).startDispatchedOperationsDrainForStepStop(anyLong());
			verify(slice, never()).shutdown();
			verify(slice, never()).stop();
		}
		final var failure = assertThrows(IntegrityTerminalException.class, client::close);
		assertTrue(failure.getMessage().contains("close operation admission"));
		for (final LoadStep slice : slices) {
			verify(slice, never()).close();
		}
	}

	@Test
	void durationFailedCloseRetainsSlicesForSafeCleanupRetry() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicInteger admissionAttempts = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		doAnswer(invocation -> {
			if (admissionAttempts.incrementAndGet() == 1) {
				throw new RemoteException("transient admission failure");
			}
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addStepSlice(client, slice);

		assertDoesNotThrow(client::stop);
		assertThrows(IntegrityTerminalException.class, client::close);
		verify(slice, never()).close();

		assertDoesNotThrow(client::close);
		verify(slice, times(2)).closeOperationAdmissionForStepStop();
		verify(slice).recoverQueuedOperationsForStepStop();
		verify(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		verify(slice).shutdown();
		verify(slice).stop();
		verify(slice).close();
		assertTrue(client.isClosed());
	}

	@Test
	void durationAggregationFailureRetainsAggregatorUntilCanonicalCompletionPublishes() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		addStepSlice(client, mock(LoadStep.class));
		final AtomicInteger attempts = new AtomicInteger();
		final AtomicInteger publications = new AtomicInteger();
		final Path completion = tempDir.resolve(DeleteArtifacts.COMPLETION_FILE_NAME);
		addDeleteArtifactAggregator(client, () -> {
			if (attempts.incrementAndGet() == 1) {
				throw new IOException("transient DELETE aggregation failure");
			}
			Files.writeString(completion, "complete\n");
			publications.incrementAndGet();
		});

		assertDoesNotThrow(client::stop);
		final var failure = assertThrows(IntegrityTerminalException.class, client::close);
		assertEquals(IntegrityTerminalException.Category.AGGREGATION, failure.category());
		assertFalse(Files.exists(completion));

		assertDoesNotThrow(client::close);
		assertDoesNotThrow(client::close);
		assertEquals(2, attempts.get());
		assertEquals(1, publications.get());
		assertEquals("complete\n", Files.readString(completion));
		assertTrue(client.isClosed());
	}

	@Test
	void durationRunRetriesTransientCleanupAndClosesRetainedSliceThreads() throws Exception {
		final Config config = durationConfig();
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		final AtomicInteger admissionAttempts = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.REACHED_DEADLINE);
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		when(slice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		doAnswer(invocation -> {
			if (admissionAttempts.incrementAndGet() == 1) {
				throw new RemoteException("transient admission failure");
			}
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn("test-load-step");
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(slice);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, List.of(factory), ctxConfigs, mockMetricsManager);

		final var failure = assertThrows(IntegrityTerminalException.class, client::run);

		assertTrue(failure.getMessage().contains("inventory slice exhausted before the requested duration"));
		verify(slice, times(2)).closeOperationAdmissionForStepStop();
		verify(slice).recoverQueuedOperationsForStepStop();
		verify(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		verify(slice).shutdown();
		verify(slice).stop();
		verify(slice).close();
		assertTrue(client.isClosed());
		assertNoLiveThreads(
						"spt-delete-duration-prepare-",
						"spt-delete-duration-start-",
						"spt-delete-await-",
						"spt-delete-admission-close-",
						"spt-delete-duration-verdict-",
						"spt-delete-recovery-",
						"spt-delete-drain-",
						"spt-delete-verification-",
						"spt-delete-terminal-validation-",
						"spt-delete-shutdown-",
						"spt-delete-step-stop-",
						"spt-delete-step-close-");
	}

	@Test
	void durationRepeatedRecoveryFailureRetainsSlicesUntilFullCleanupRetry() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicInteger recoveryAttempts = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		doAnswer(invocation -> {
			if (recoveryAttempts.incrementAndGet() <= 2) {
				throw new RemoteException("transient recovery failure");
			}
			return null;
		}).when(slice).recoverQueuedOperationsForStepStop();
		addStepSlice(client, slice);

		assertDoesNotThrow(client::stop);
		assertThrows(IntegrityTerminalException.class, client::close);
		verify(slice, never()).close();

		assertThrows(IntegrityTerminalException.class, client::close);
		verify(slice, never()).close();

		assertDoesNotThrow(client::close);
		verify(slice, times(3)).closeOperationAdmissionForStepStop();
		verify(slice, times(3)).recoverQueuedOperationsForStepStop();
		verify(slice).close();
		assertTrue(client.isClosed());
	}

	@ParameterizedTest
	@EnumSource(RemoteCleanupFailurePhase.class)
	void durationCleanupRetriesOnlyTheFailedSliceForEveryLaterPhase(
					final RemoteCleanupFailurePhase failedPhase) throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicInteger attempts = new AtomicInteger();
		final LoadStep failing = mock(LoadStep.class);
		final LoadStep healthy = mock(LoadStep.class);
		configureOneShotFailure(failing, failedPhase, attempts);
		addStepSlice(client, failing);
		addStepSlice(client, healthy);

		assertDoesNotThrow(client::stop);
		assertThrows(IntegrityTerminalException.class, client::close);
		assertDoesNotThrow(client::close);

		verifyRemotePhase(failing, failedPhase, times(2));
		verifyRemotePhase(healthy, failedPhase, times(1));
		assertTrue(client.isClosed());
	}

	@Test
	void durationAwaitRejectsRemoteEarlyExhaustionDeliveredAfterDeadline() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep exhaustedAfterDeadline = mock(LoadStep.class);
		doAnswer(invocation -> {
			Thread.sleep(20);
			return true;
		}).when(exhaustedAfterDeadline).await(anyLong(), any(TimeUnit.class));
		addStepSlice(client, exhaustedAfterDeadline);
		when(exhaustedAfterDeadline.durationAwaitStatus())
						.thenReturn(DurationAwaitStatus.EXHAUSTED_BEFORE_DEADLINE);

		assertThrows(IntegrityTerminalException.class, () -> client.await(1, TimeUnit.MILLISECONDS));
	}

	@Test
	void durationAwaitAcceptsSourceVerdictReachedDespiteLateProbeDelivery() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep reachedDeadline = mock(LoadStep.class);
		doAnswer(invocation -> {
			Thread.sleep(20);
			return true;
		}).when(reachedDeadline).await(anyLong(), any(TimeUnit.class));
		addStepSlice(client, reachedDeadline);

		assertFalse(client.await(1, TimeUnit.MILLISECONDS));
	}

	@Test
	void durationAwaitFailsClosedWhenAWorkerCannotProvideDurationEvidence() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep missingEvidence = mock(LoadStep.class);
		when(missingEvidence.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		addStepSlice(client, missingEvidence);
		when(missingEvidence.durationAwaitStatus()).thenReturn(DurationAwaitStatus.NOT_STARTED);

		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> client.await(1, TimeUnit.MILLISECONDS));

		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
	}

	@Test
	void durationVerdictRpcFailureStillReconcilesAndClosesEveryReachableSlice() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep missingEvidence = mock(LoadStep.class);
		when(missingEvidence.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		addStepSlice(client, missingEvidence);
		when(missingEvidence.durationAwaitStatus())
						.thenThrow(new RemoteException("duration verdict unavailable"));

		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> client.await(1, TimeUnit.MILLISECONDS));

		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
		verify(missingEvidence).closeOperationAdmissionForStepStop();
		verify(missingEvidence).recoverQueuedOperationsForStepStop();
		verify(missingEvidence).startDispatchedOperationsDrainForStepStop(anyLong());
		verify(missingEvidence).shutdown();
		verify(missingEvidence).stop();
		assertDoesNotThrow(client::close);
		verify(missingEvidence).close();
		assertTrue(client.isClosed());
	}

	@Test
	void durationAwaitFailsBoundedlyAndRetainsAHungVerdictWithoutDuplicateSubmission() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch verdictEntered = new CountDownLatch(1);
		final CountDownLatch releaseVerdict = new CountDownLatch(1);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		addStepSlice(client, slice);
		doAnswer(invocation -> {
			verdictEntered.countDown();
			while (releaseVerdict.getCount() > 0) {
				try {
					releaseVerdict.await();
				} catch (final InterruptedException ignored) {
					// Model an RMI status call which ignores controller-side cancellation.
				}
			}
			return DurationAwaitStatus.REACHED_DEADLINE;
		}).when(slice).durationAwaitStatus();

		try {
			final long startedNanos = System.nanoTime();
			assertThrows(
							IntegrityTerminalException.class,
							() -> client.await(1, TimeUnit.MILLISECONDS));
			assertTrue(verdictEntered.await(1, TimeUnit.SECONDS));
			assertTrue(System.nanoTime() - startedNanos < TimeUnit.SECONDS.toNanos(3));
			assertDoesNotThrow(client::close);
			verify(slice).durationAwaitStatus();
		} finally {
			releaseVerdict.countDown();
		}

		verify(slice).durationAwaitStatus();
		assertTrue(client.isClosed());
	}

	@Test
	void durationRecoveryOffersEverySliceOnceAndRetainsBlockedCallsAcrossRetry() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final int sliceCount = BLOCKING_PHASE_WIDTH + 2;
		final CountDownLatch blockersEntered = new CountDownLatch(BLOCKING_PHASE_WIDTH);
		final CountDownLatch trailingEntered = new CountDownLatch(2);
		final CountDownLatch releaseBlockers = new CountDownLatch(1);
		final CountDownLatch retryAdmissionCompleted = new CountDownLatch(1);
		final AtomicInteger admissionCalls = new AtomicInteger();
		final List<LoadStep> slices = new ArrayList<>(sliceCount);
		for (int i = 0; i < sliceCount; i++) {
			final int index = i;
			final LoadStep slice = mock(LoadStep.class);
			doAnswer(invocation -> {
				if (admissionCalls.incrementAndGet() == 2 * sliceCount) {
					retryAdmissionCompleted.countDown();
				}
				return null;
			}).when(slice).closeOperationAdmissionForStepStop();
			doAnswer(invocation -> {
				if (index < BLOCKING_PHASE_WIDTH) {
					blockersEntered.countDown();
					while (releaseBlockers.getCount() > 0) {
						try {
							releaseBlockers.await();
						} catch (final InterruptedException ignored) {
							// Model a black-holed RPC which ignores cancellation.
						}
					}
				} else {
					trailingEntered.countDown();
				}
				return null;
			}).when(slice).recoverQueuedOperationsForStepStop();
			slices.add(slice);
			addStepSlice(client, slice);
		}

		final AtomicReference<Throwable> retryFailure = new AtomicReference<>();
		try {
			assertDoesNotThrow(client::stop);
			assertTrue(blockersEntered.await(5, TimeUnit.SECONDS));
			assertTrue(trailingEntered.await(1, TimeUnit.SECONDS));
			assertThrows(IntegrityTerminalException.class, client::close);
			final Thread retry = Thread.ofPlatform().start(() -> {
				try {
					client.close();
				} catch (final Throwable failure) {
					retryFailure.set(failure);
				}
			});
			assertTrue(retryAdmissionCompleted.await(1, TimeUnit.SECONDS));
			for (final LoadStep slice : slices) {
				verify(slice, times(1)).recoverQueuedOperationsForStepStop();
				verify(slice, never()).startDispatchedOperationsDrainForStepStop(anyLong());
			}
			releaseBlockers.countDown();
			retry.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(retry.isAlive());
			assertNull(retryFailure.get());
			assertTrue(client.isClosed());
		} finally {
			releaseBlockers.countDown();
		}
	}

	@Test
	void durationAwaitUsesOneControllerDeadlineAndProbesSlicesQueuedBeyondWorkerBound() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		for (int i = 0; i < BLOCKING_PHASE_WIDTH; i++) {
			final LoadStep active = mock(LoadStep.class);
			doAnswer(invocation -> {
				Thread.sleep(5);
				return false;
			}).when(active).await(anyLong(), any(TimeUnit.class));
			addStepSlice(client, active);
		}
		final AtomicLong exhaustedProbeNanos = new AtomicLong();
		final LoadStep exhaustedBeyondWorkerBound = mock(LoadStep.class);
		doAnswer(invocation -> {
			exhaustedProbeNanos.compareAndSet(0, System.nanoTime());
			return true;
		}).when(exhaustedBeyondWorkerBound).await(anyLong(), any(TimeUnit.class));
		addStepSlice(client, exhaustedBeyondWorkerBound);
		final LoadStep activeBeyondWorkerBound = mock(LoadStep.class);
		when(activeBeyondWorkerBound.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		addStepSlice(client, activeBeyondWorkerBound);

		final long startedNanos = System.nanoTime();
		final long deadlineNanos = startedNanos + TimeUnit.MILLISECONDS.toNanos(200);
		final var failure = assertThrows(
						IntegrityTerminalException.class,
						() -> client.await(200, TimeUnit.MILLISECONDS));
		final long elapsedNanos = System.nanoTime() - startedNanos;

		assertTrue(failure.getMessage().contains("inventory slice exhausted"));
		verify(exhaustedBeyondWorkerBound).await(anyLong(), any(TimeUnit.class));
		assertTrue(
						exhaustedProbeNanos.get() < deadlineNanos,
						"a queued slice was first probed only after the controller deadline");
		assertTrue(elapsedNanos < TimeUnit.SECONDS.toNanos(1));
	}

	@Test
	void durationAwaitCancelsBlockingPeersImmediatelyAfterOneSliceExhausts() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch blockingProbeEntered = new CountDownLatch(1);
		final CountDownLatch releaseBlockingProbe = new CountDownLatch(1);
		final CountDownLatch blockingProbeInterrupted = new CountDownLatch(1);
		final LoadStep blocking = mock(LoadStep.class);
		doAnswer(invocation -> {
			blockingProbeEntered.countDown();
			try {
				releaseBlockingProbe.await();
			} catch (final InterruptedException e) {
				blockingProbeInterrupted.countDown();
				throw e;
			}
			return false;
		}).when(blocking).await(anyLong(), any(TimeUnit.class));
		final LoadStep exhausted = mock(LoadStep.class);
		doAnswer(invocation -> {
			assertTrue(blockingProbeEntered.await(1, TimeUnit.SECONDS));
			return true;
		}).when(exhausted).await(anyLong(), any(TimeUnit.class));
		addStepSlice(client, blocking);
		addStepSlice(client, exhausted);

		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(10, TimeUnit.SECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});
		try {
			assertTrue(blockingProbeEntered.await(1, TimeUnit.SECONDS));
			awaitThread.join(TimeUnit.SECONDS.toMillis(2));
			assertFalse(awaitThread.isAlive(), "early exhaustion must not wait for a blocking peer");
			assertTrue(awaitFailure.get() instanceof IntegrityTerminalException);
			assertTrue(blockingProbeInterrupted.await(1, TimeUnit.SECONDS));
		} finally {
			releaseBlockingProbe.countDown();
			awaitThread.interrupt();
			awaitThread.join(TimeUnit.SECONDS.toMillis(2));
		}
	}

	@Test
	void durationAwaitProbesTrailingSliceBeyondUninterruptibleWorkerWave() throws Exception {
		final Config config = durationConfig();
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch blockersEntered = new CountDownLatch(BLOCKING_PHASE_WIDTH);
		final CountDownLatch releaseBlockers = new CountDownLatch(1);
		final AtomicReference<Thread> blockingProbeThread = new AtomicReference<>();
		for (int i = 0; i < BLOCKING_PHASE_WIDTH; i++) {
			final LoadStep blocker = mock(LoadStep.class);
			doAnswer(invocation -> {
				blockingProbeThread.compareAndSet(null, Thread.currentThread());
				blockersEntered.countDown();
				while (true) {
					try {
						releaseBlockers.await();
						return false;
					} catch (final InterruptedException ignored) {
						// Model a black-holed RMI probe which does not cooperate with cancellation.
					}
				}
			}).when(blocker).await(anyLong(), any(TimeUnit.class));
			addStepSlice(client, blocker);
		}
		final LoadStep exhausted = mock(LoadStep.class);
		doAnswer(invocation -> {
			// Establish the blocked leading wave before completing the trailing probe.
			// Otherwise successful early exhaustion may cancel probes before they start.
			assertTrue(blockersEntered.await(BLOCKING_PROBE_SETUP_TIMEOUT_SECONDS, TimeUnit.SECONDS),
							"all leading probes must enter before the trailing probe reports exhaustion");
			return true;
		}).when(exhausted).await(anyLong(), any(TimeUnit.class));
		addStepSlice(client, exhausted);

		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(TRAILING_SLICE_CLIENT_AWAIT_SECONDS, TimeUnit.SECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});
		try {
			assertTrue(blockersEntered.await(BLOCKING_PROBE_SETUP_TIMEOUT_SECONDS, TimeUnit.SECONDS));
			awaitThread.join(TimeUnit.SECONDS.toMillis(TRAILING_SLICE_COMPLETION_TIMEOUT_SECONDS));
			assertFalse(
							awaitThread.isAlive(),
							"uninterruptible leading probes starved a trailing exhausted slice");
			assertTrue(awaitFailure.get() instanceof IntegrityTerminalException);
			verify(exhausted).await(anyLong(), any(TimeUnit.class));
			assertTrue(
							blockingProbeThread.get().isVirtual(),
							"a cancellation-resistant remote probe retained a platform thread");
		} finally {
			releaseBlockers.countDown();
			awaitThread.interrupt();
			awaitThread.join(TimeUnit.SECONDS.toMillis(2));
		}
	}

	@Test
	void durationStopTimesOutBlockingAdmissionWithoutCrossingRecoveryBarrier() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch blockingAdmissionEntered = new CountDownLatch(1);
		final CountDownLatch releaseBlockingAdmission = new CountDownLatch(1);
		final CountDownLatch blockingAdmissionInterrupted = new CountDownLatch(1);
		final LoadStep blocking = mock(LoadStep.class);
		doAnswer(invocation -> {
			blockingAdmissionEntered.countDown();
			try {
				releaseBlockingAdmission.await();
			} catch (final InterruptedException e) {
				blockingAdmissionInterrupted.countDown();
				throw e;
			}
			return null;
		}).when(blocking).closeOperationAdmissionForStepStop();
		final LoadStep healthy = mock(LoadStep.class);
		addStepSlice(client, blocking);
		addStepSlice(client, healthy);

		final Thread stopThread = Thread.ofPlatform().start(client::stop);
		try {
			assertTrue(blockingAdmissionEntered.await(1, TimeUnit.SECONDS));
			stopThread.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(stopThread.isAlive(), "a blocking phase call must not stall distributed cleanup");
			assertFalse(blockingAdmissionInterrupted.await(100, TimeUnit.MILLISECONDS));
			verify(healthy, never()).recoverQueuedOperationsForStepStop();
			verify(healthy, never()).startDispatchedOperationsDrainForStepStop(anyLong());
			verify(healthy, never()).shutdown();
			verify(healthy, never()).stop();
			final var failure = assertThrows(IntegrityTerminalException.class, client::close);
			assertTrue(failure.getMessage().contains("close operation admission"));
			verify(blocking, never()).close();
			verify(healthy, never()).close();
			releaseBlockingAdmission.countDown();
			assertDoesNotThrow(client::close);
			assertTrue(client.isClosed());
		} finally {
			releaseBlockingAdmission.countDown();
			stopThread.interrupt();
			stopThread.join(TimeUnit.SECONDS.toMillis(2));
		}
	}

	@Test
	void durationAdmissionBarrierOffersClosureBeyondUninterruptibleWorkerWave() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch blockersEntered = new CountDownLatch(BLOCKING_PHASE_WIDTH);
		final CountDownLatch releaseBlockers = new CountDownLatch(1);
		for (int i = 0; i < BLOCKING_PHASE_WIDTH; i++) {
			final LoadStep blocker = mock(LoadStep.class);
			doAnswer(invocation -> {
				blockersEntered.countDown();
				while (true) {
					try {
						releaseBlockers.await();
						return null;
					} catch (final InterruptedException ignored) {
						// Model a black-holed RMI call which does not cooperate with cancellation.
					}
				}
			}).when(blocker).closeOperationAdmissionForStepStop();
			addStepSlice(client, blocker);
		}
		final CountDownLatch trailingAdmissionClosed = new CountDownLatch(1);
		final LoadStep trailing = mock(LoadStep.class);
		doAnswer(invocation -> {
			trailingAdmissionClosed.countDown();
			return null;
		}).when(trailing).closeOperationAdmissionForStepStop();
		addStepSlice(client, trailing);

		final Thread stopThread = Thread.ofPlatform().start(client::stop);
		try {
			assertTrue(blockersEntered.await(1, TimeUnit.SECONDS));
			assertTrue(
							trailingAdmissionClosed.await(1, TimeUnit.SECONDS),
							"a trailing slice never received the deadline admission-close signal");
			stopThread.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(stopThread.isAlive(), "an uninterruptible close RPC stalled the controller");
			verify(trailing, never()).recoverQueuedOperationsForStepStop();
		} finally {
			releaseBlockers.countDown();
			stopThread.interrupt();
			stopThread.join(TimeUnit.SECONDS.toMillis(2));
		}
	}

	@Test
	void durationDrainBudgetIncludesQueueRecoveryTime() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicLong drainBudgetNanos = new AtomicLong(Long.MAX_VALUE);
		final LoadStep slice = mock(LoadStep.class);
		doAnswer(invocation -> {
			Thread.sleep(700);
			return null;
		}).when(slice).recoverQueuedOperationsForStepStop();
		doAnswer(invocation -> {
			drainBudgetNanos.set(invocation.getArgument(0));
			return null;
		}).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		addStepSlice(client, slice);

		assertDoesNotThrow(client::stop);

		assertTrue(drainBudgetNanos.get() > 0);
		assertTrue(
						drainBudgetNanos.get() < TimeUnit.MILLISECONDS.toNanos(600),
						"queue recovery received time outside the one step-wide drain budget");
	}

	@Test
	void durationDrainBudgetStartsAtTheScheduledDeadlineBeforeAdmissionClosure() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicLong drainBudgetNanos = new AtomicLong(Long.MAX_VALUE);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.REACHED_DEADLINE);
		doAnswer(invocation -> {
			Thread.sleep(700);
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		doAnswer(invocation -> {
			drainBudgetNanos.set(invocation.getArgument(0));
			return null;
		}).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		addStepSlice(client, slice);

		assertDoesNotThrow(() -> client.await(1, TimeUnit.MILLISECONDS));

		assertTrue(drainBudgetNanos.get() > 0);
		assertTrue(
						drainBudgetNanos.get() < TimeUnit.MILLISECONDS.toNanos(600),
						"admission closure received time outside the scheduled-deadline drain budget");
	}

	@Test
	void durationDrainBudgetStartsBeforeDistributedVerdictCollection() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicLong drainBudgetNanos = new AtomicLong(Long.MAX_VALUE);
		final LoadStep slice = mock(LoadStep.class);
		addStepSlice(client, slice);
		doAnswer(invocation -> {
			Thread.sleep(700);
			return DurationAwaitStatus.REACHED_DEADLINE;
		}).when(slice).durationAwaitStatus();
		doAnswer(invocation -> {
			drainBudgetNanos.set(invocation.getArgument(0));
			return null;
		}).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());

		assertDoesNotThrow(client::stop);

		assertTrue(drainBudgetNanos.get() > 0);
		assertTrue(
						drainBudgetNanos.get() < TimeUnit.MILLISECONDS.toNanos(600),
						"duration verdict collection received time outside the one step-wide drain budget");
	}

	@Test
	void fixedObjectBudgetBreachStopsSchedulingDrainsAndReportsFinalOvershoot() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicBoolean admissionClosed = new AtomicBoolean();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(
						invocation -> admissionClosed.get());
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> admissionClosed.get()
						? new DeleteObjectLifecycleSnapshot(4, 4, 1, 3, 0, 0, 0, 1, true)
						: new DeleteObjectLifecycleSnapshot(2, 2, 1, 1, 0, 0, 0, 1, true));
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosed.set(true);
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		assertTrue(client.await(3, TimeUnit.SECONDS));
		final IntegrityTerminalException failure = assertThrows(
						IntegrityTerminalException.class, client::close);

		assertTrue(failure.getMessage().contains("operational failed objects=3"));
		assertTrue(failure.getMessage().contains("not a hard cap"));
		verify(slice).closeOperationAdmissionForStepStop();
		verify(slice).recoverQueuedOperationsForStepStop();
		verify(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		verify(slice).shutdown();
		assertNoLiveThreads("spt-delete-failure-budget-");
	}

	@Test
	void countBudgetFailureCancelsTimedOutRetainedStopPhase() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch admissionEntered = new CountDownLatch(1);
		final CountDownLatch releaseAdmission = new CountDownLatch(1);
		final AtomicBoolean admissionClosed = new AtomicBoolean();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(
						invocation -> admissionClosed.get());
		when(slice.deleteObjectLifecycle()).thenReturn(
						new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true));
		doAnswer(invocation -> {
			admissionClosed.set(true);
			admissionEntered.countDown();
			releaseAdmission.await();
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		try {
			assertTrue(client.await(3, TimeUnit.SECONDS));
			assertTrue(admissionEntered.await(1, TimeUnit.SECONDS));
			assertThrows(IntegrityTerminalException.class, client::close);

			assertNoLiveThreads("spt-delete-admission-close-");
		} finally {
			releaseAdmission.countDown();
		}
	}

	@Test
	void countStartPublishesUnslicedBudgetsAndReleasesEverySliceAsOnePublicBarrier() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-limit-fail-count", 1L);
		config.val("load-op-failureBudget-maxFailedObjects", 10L);
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		final CountDownLatch releasesEntered = new CountDownLatch(2);
		final LoadStep first = mock(LoadStep.class);
		final LoadStep second = mock(LoadStep.class);
		final List<Config> publishedConfigs = Collections.synchronizedList(new ArrayList<>());
		final AtomicInteger createdSlices = new AtomicInteger();
		for (final LoadStep slice : List.of(first, second)) {
			when(slice.loadStepId()).thenReturn("public-count-budget-slice");
			when(slice.metricsSnapshots()).thenAnswer(invocation -> new ArrayList<>());
			when(slice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
			when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
			doAnswer(invocation -> {
				releasesEntered.countDown();
				assertTrue(
								releasesEntered.await(1, TimeUnit.SECONDS),
								"a slice was released before every prepared participant entered the barrier");
				return null;
			}).when(slice).releaseObjectFailureBudgetAdmission();
		}
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(TestLoadStepExtension.TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenAnswer(invocation -> {
			publishedConfigs.add(invocation.getArgument(0));
			return createdSlices.getAndIncrement() == 0 ? first : second;
		});
		final int port;
		try (ServerSocket socket = new ServerSocket(0)) {
			socket.setReuseAddress(true);
			port = socket.getLocalPort();
		}
		config.val("load-step-node-addrs", List.of("127.0.0.1:" + port));
		final String originalHost = System.getProperty("java.rmi.server.hostname");
		System.setProperty("java.rmi.server.hostname", "127.0.0.1");
		final FileManagerServiceImpl fileService = new FileManagerServiceImpl(port);
		final LoadStepManagerServiceImpl stepManager = new LoadStepManagerServiceImpl(
						port, List.of(factory), mockMetricsManager);
		TestLoadStepClient client = null;
		try {
			fileService.start();
			stepManager.start();
			client = new TestLoadStepClient(
							config, List.of(factory), ctxConfigs, mockMetricsManager);

			client.start();

			assertEquals(2, publishedConfigs.size());
			assertEquals(
							List.of(1L, 1L),
							publishedConfigs.stream()
											.map(slice -> slice.longVal("load-op-limit-fail-count"))
											.toList());
			assertEquals(
							List.of(10L, 10L),
							publishedConfigs.stream()
											.map(slice -> slice.longVal("load-op-failureBudget-maxFailedObjects"))
											.toList());
			verify(first).releaseObjectFailureBudgetAdmission();
			verify(second).releaseObjectFailureBudgetAdmission();
		} finally {
			if (client != null && !client.isClosed()) {
				client.close();
			}
			if (!stepManager.isClosed()) {
				stepManager.close();
			}
			if (!fileService.isClosed()) {
				fileService.close();
			}
			ServiceUtil.shutdown();
			if (originalHost == null) {
				System.clearProperty("java.rmi.server.hostname");
			} else {
				System.setProperty("java.rmi.server.hostname", originalHost);
			}
		}
	}

	@Test
	void interruptionResistantCounterProbeDoesNotRetainPlatformThreadsAcrossCloseAndRestart()
					throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch snapshotEntered = new CountDownLatch(1);
		final CountDownLatch releaseSnapshot = new CountDownLatch(1);
		final AtomicInteger snapshotCalls = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			assertTrue(snapshotEntered.await(1, TimeUnit.SECONDS));
			return true;
		});
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			snapshotCalls.incrementAndGet();
			snapshotEntered.countDown();
			awaitIgnoringInterrupt(releaseSnapshot);
			return cleanDeleteLifecycle();
		});
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);
		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(2, TimeUnit.SECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});

		final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
		Thread closeThread = null;
		try {
			assertTrue(snapshotEntered.await(1, TimeUnit.SECONDS));
			Thread.sleep(350);
			assertEquals(1, snapshotCalls.get(), "a blocked worker must have only one retained probe");
			awaitThread.join(TimeUnit.SECONDS.toMillis(1));
			assertFalse(awaitThread.isAlive(), "a blocked counter RPC pinned budget monitor shutdown");
			assertNull(awaitFailure.get());

			closeThread = Thread.ofPlatform().start(() -> {
				try {
					client.close();
				} catch (final Throwable failure) {
					closeFailure.set(failure);
				}
			});
			closeThread.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(closeThread.isAlive(), "terminal counter collection exceeded its step-wide bound");
			assertInstanceOf(IntegrityTerminalException.class, closeFailure.get());
			assertNoLiveThreads("spt-delete-failure-budget-snapshot-");
			assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotFlightCount());
			assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotProbeTaskCount());

			final TestLoadStepClient restarted = new TestLoadStepClient(
							config, extensions, ctxConfigs, mockMetricsManager);
			final LoadStep restartedSlice = mock(LoadStep.class);
			when(restartedSlice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
			when(restartedSlice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
			when(restartedSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
			addRawStepSlice(restarted, restartedSlice);
			assertTrue(restarted.await(1, TimeUnit.SECONDS));
			final IntegrityTerminalException restartedFailure = assertThrows(
							IntegrityTerminalException.class, restarted::close);
			assertTrue(restartedFailure.getMessage().contains("counters are missing"));
			verify(restartedSlice, never()).deleteObjectLifecycle();
			assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotFlightCount());
			assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotProbeTaskCount());
			assertNoLiveThreads("spt-delete-failure-budget-snapshot-");
		} finally {
			releaseSnapshot.countDown();
			awaitThread.interrupt();
			awaitThread.join(TimeUnit.SECONDS.toMillis(2));
			if (closeThread != null) {
				closeThread.interrupt();
				closeThread.join(TimeUnit.SECONDS.toMillis(2));
			}
		}
		awaitFailureBudgetSnapshotProbeCount(0);
		final TestLoadStepClient recovered = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final LoadStep recoveredSlice = mock(LoadStep.class);
		when(recoveredSlice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(recoveredSlice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		when(recoveredSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(recovered, recoveredSlice);
		assertTrue(recovered.await(1, TimeUnit.SECONDS));
		assertDoesNotThrow(recovered::close);
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void countStartFailsBeforeAdmissionWhenPriorCounterFlightIsUnavailable() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		final TestLoadStepClient first = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch firstProbeEntered = new CountDownLatch(1);
		final CountDownLatch releaseFirstProbe = new CountDownLatch(1);
		final LoadStep firstSlice = mock(LoadStep.class);
		when(firstSlice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			assertTrue(firstProbeEntered.await(1, TimeUnit.SECONDS));
			return true;
		});
		when(firstSlice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			firstProbeEntered.countDown();
			awaitIgnoringInterrupt(releaseFirstProbe);
			return cleanDeleteLifecycle();
		});
		when(firstSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(first, firstSlice);
		assertTrue(first.await(2, TimeUnit.SECONDS));
		assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotFlightCount());

		final LoadStep nextSlice = mock(LoadStep.class);
		when(nextSlice.loadStepId()).thenReturn("count-readiness-slice");
		when(nextSlice.metricsSnapshots()).thenReturn(new ArrayList<>());
		when(nextSlice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		when(nextSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(TestLoadStepExtension.TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(nextSlice);
		final TestLoadStepClient next = new TestLoadStepClient(
						config, List.of(factory), ctxConfigs, mockMetricsManager);
		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class, next::start);
			assertTrue(failure.getMessage().contains("counter monitoring is not ready"));
			verify(nextSlice, never()).releaseObjectFailureBudgetAdmission();
			releaseFirstProbe.countDown();
			awaitFailureBudgetSnapshotProbeCount(0);
			final IntegrityTerminalException terminalFailure = assertThrows(
							IntegrityTerminalException.class, next::close);
			assertTrue(terminalFailure.getMessage().contains("counter monitoring was not ready"));
			assertFalse(terminalFailure.getMessage().contains("budget was exceeded earlier"));
		} finally {
			releaseFirstProbe.countDown();
			if (!next.isClosed()) {
				try {
					next.close();
				} catch (final RuntimeException ignored) {
					// The asserted startup failure is sticky during cleanup.
				}
			}
			if (!first.isClosed()) {
				first.close();
			}
		}
		awaitFailureBudgetSnapshotProbeCount(0);
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void countPercentageGraceBeginsAfterCounterReadinessAtAdmissionRelease() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-mode", "percentage");
		config.val("load-op-failureBudget-maxFailurePercent", 50.0);
		config.val("load-op-failureBudget-graceSeconds", 1L);
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		final AtomicReference<TestLoadStepClient> clientRef = new AtomicReference<>();
		final AtomicInteger snapshotCalls = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.loadStepId()).thenReturn("count-grace-release-slice");
		when(slice.metricsSnapshots()).thenReturn(new ArrayList<>());
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			if (snapshotCalls.incrementAndGet() == 1) {
				assertEquals(
								Long.MIN_VALUE,
								clientRef.get().failureBudgetEpochNanos(),
								"count percentage grace began during pre-admission counter readiness");
			}
			return new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true);
		});
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			assertNotEquals(
							Long.MIN_VALUE,
							clientRef.get().failureBudgetEpochNanos(),
							"count percentage grace was not armed at admission release");
			return null;
		}).when(slice).releaseObjectFailureBudgetAdmission();
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(TestLoadStepExtension.TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(slice);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, List.of(factory), ctxConfigs, mockMetricsManager);
		clientRef.set(client);

		try {
			assertDoesNotThrow(client::start);
			verify(slice).releaseObjectFailureBudgetAdmission();
			assertThrows(IntegrityTerminalException.class, client::close);
		} finally {
			if (!client.isClosed()) {
				try {
					client.close();
				} catch (final RuntimeException ignored) {
					// Completion must still enforce the percentage policy after grace-free startup.
				}
			}
		}
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void malformedCountCountersFailBeforeAdmissionAndRemainUnreleased() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.loadStepId()).thenReturn("malformed-count-readiness-slice");
		when(slice.metricsSnapshots()).thenReturn(new ArrayList<>());
		when(slice.deleteObjectLifecycle()).thenReturn(
						new DeleteObjectLifecycleSnapshot(1, 1, -1, 0, 2, 0, 0, 1, true));
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(TestLoadStepExtension.TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(slice);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, List.of(factory), ctxConfigs, mockMetricsManager);

		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class, client::start);
			assertTrue(failure.getMessage().contains("counters are invalid"));
			verify(slice, never()).releaseObjectFailureBudgetAdmission();
		} finally {
			if (!client.isClosed()) {
				try {
					client.close();
				} catch (final RuntimeException ignored) {
					// The asserted malformed-counter failure remains sticky during cleanup.
				}
			}
		}
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void malformedLiveCountersStopSchedulingAfterCountAdmission() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
		final AtomicInteger snapshotCalls = new AtomicInteger();
		final CountDownLatch admissionClosed = new CountDownLatch(1);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.loadStepId()).thenReturn("malformed-count-live-slice");
		when(slice.metricsSnapshots()).thenReturn(new ArrayList<>());
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> snapshotCalls.incrementAndGet() == 1
						? cleanDeleteLifecycle()
						: new DeleteObjectLifecycleSnapshot(1, 1, -1, 0, 2, 0, 0, 1, true));
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosed.countDown();
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(TestLoadStepExtension.TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(slice);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, List.of(factory), ctxConfigs, mockMetricsManager);

		try {
			client.start();
			verify(slice).releaseObjectFailureBudgetAdmission();
			assertTrue(
							admissionClosed.await(1, TimeUnit.SECONDS),
							"malformed live counters did not close scheduling");
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class, client::close);
			assertTrue(failure.getMessage().contains("counters are invalid"));
		} finally {
			if (!client.isClosed()) {
				try {
					client.close();
				} catch (final RuntimeException ignored) {
					// The asserted malformed-counter failure remains sticky during cleanup.
				}
			}
		}
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void nextRunWaitsWithinTerminalDeadlineForPriorFlightToExitBeforeSpawning() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient first = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch firstProbeEntered = new CountDownLatch(1);
		final CountDownLatch releaseFirstProbe = new CountDownLatch(1);
		final LoadStep firstSlice = mock(LoadStep.class);
		when(firstSlice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			firstProbeEntered.countDown();
			awaitIgnoringInterrupt(releaseFirstProbe);
			return cleanDeleteLifecycle();
		});
		when(firstSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(first, firstSlice);
		final AtomicReference<Throwable> firstCloseFailure = new AtomicReference<>();
		final Thread firstCloseThread = Thread.ofPlatform().start(() -> {
			try {
				first.close();
			} catch (final Throwable failure) {
				firstCloseFailure.set(failure);
			}
		});

		final Thread releaseThread = Thread.ofPlatform().unstarted(() -> {
			try {
				Thread.sleep(100);
			} catch (final InterruptedException interrupted) {
				Thread.currentThread().interrupt();
			} finally {
				releaseFirstProbe.countDown();
			}
		});
		try {
			assertTrue(firstProbeEntered.await(1, TimeUnit.SECONDS));
			final TestLoadStepClient next = new TestLoadStepClient(
							config, extensions, ctxConfigs, mockMetricsManager);
			final LoadStep nextSlice = mock(LoadStep.class);
			when(nextSlice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
			when(nextSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
			addRawStepSlice(next, nextSlice);
			releaseThread.start();

			assertDoesNotThrow(next::close);
			verify(nextSlice).deleteObjectLifecycle();
		} finally {
			releaseFirstProbe.countDown();
			if (releaseThread.isAlive()) {
				releaseThread.interrupt();
				releaseThread.join(TimeUnit.SECONDS.toMillis(2));
			}
			// The released probe's flight admits the next run before the first close has read its
			// result, so let the first close finish; an interrupt now would fail its collection.
			firstCloseThread.join(TimeUnit.SECONDS.toMillis(10));
			if (firstCloseThread.isAlive()) {
				firstCloseThread.interrupt();
				firstCloseThread.join(TimeUnit.SECONDS.toMillis(2));
				firstCloseFailure.compareAndSet(null, new AssertionError("the first close did not finish"));
			}
		}
		assertNull(firstCloseFailure.get());
		awaitFailureBudgetSnapshotProbeCount(0);
	}

	@Test
	void liveBlockedCounterProbeIsRetainedThroughTerminalEvaluationWithoutDuplication() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch snapshotEntered = new CountDownLatch(1);
		final CountDownLatch releaseSnapshot = new CountDownLatch(1);
		final AtomicInteger snapshotCalls = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			assertTrue(snapshotEntered.await(1, TimeUnit.SECONDS));
			return true;
		});
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			snapshotCalls.incrementAndGet();
			snapshotEntered.countDown();
			awaitIgnoringInterrupt(releaseSnapshot);
			return cleanDeleteLifecycle();
		});
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);

		assertTrue(client.await(2, TimeUnit.SECONDS));
		final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
		final Thread closeThread = Thread.ofPlatform().start(() -> {
			try {
				client.close();
			} catch (final Throwable failure) {
				closeFailure.set(failure);
			}
		});
		try {
			closeThread.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(closeThread.isAlive(), "terminal counter collection exceeded its step-wide bound");
			assertEquals(1, snapshotCalls.get(), "terminal evaluation duplicated the live blocked RPC");
			assertInstanceOf(IntegrityTerminalException.class, closeFailure.get());
			assertTrue(closeFailure.get().getMessage().contains("counters are missing"));
		} finally {
			releaseSnapshot.countDown();
			closeThread.interrupt();
			closeThread.join(TimeUnit.SECONDS.toMillis(2));
		}
		assertNoLiveThreads("spt-delete-failure-budget-snapshot-");
	}

	@Test
	void aFailedStopStageWithALiveCounterProbeStillWritesTheMetricsOutput() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final Map<String, Object> metadata = new HashMap<>();
		final MetricsContext<?> metricsContext = mock(MetricsContext.class);
		when(metricsContext.metadata()).thenReturn(metadata);
		client.addMetricsContextForTest(metricsContext);
		final CountDownLatch snapshotEntered = new CountDownLatch(1);
		final CountDownLatch releaseSnapshot = new CountDownLatch(1);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			assertTrue(snapshotEntered.await(1, TimeUnit.SECONDS));
			return true;
		});
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			snapshotEntered.countDown();
			awaitIgnoringInterrupt(releaseSnapshot);
			return cleanDeleteLifecycle();
		});
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);
		final Field aggregatorField = LoadStepClientBase.class.getDeclaredField("metricsAggregator");
		aggregatorField.setAccessible(true);
		try {
			// The await's stop defers the output to the close while the live probe runs.
			assertTrue(client.await(2, TimeUnit.SECONDS));
			verify(mockMetricsManager, never()).unregister(metricsContext);
			final IllegalStateException injected = new IllegalStateException("injected: metrics aggregator stop");
			final MetricsAggregator aggregator = mock(MetricsAggregator.class);
			doThrow(injected).when(aggregator).stop();
			aggregatorField.set(client, aggregator);

			// The close's stop fails with the probe still live, so the close is skipped: the output is written now.
			assertSame(injected, assertThrows(IllegalStateException.class, client::close));

			verify(mockMetricsManager, times(1)).unregister(metricsContext);
			assertEquals(
							MetricsConstants.DELETE_FAILURE_OUTCOME_FAILED,
							metadata.get(MetricsConstants.METADATA_DELETE_FAILURE_OUTCOME));
			assertFalse(client.isClosed());
		} finally {
			aggregatorField.set(client, null);
			releaseSnapshot.countDown();
			try {
				client.close();
			} catch (final IOException | RuntimeException ignored) {
				// Only the release of the probe and the collector matters here.
			}
		}
		awaitFailureBudgetSnapshotProbeCount(0);
	}

	@Test
	void aFailedStageOfAnIncompleteDurationStopStillWritesTheMetricsOutput() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						durationConfig(), extensions, ctxConfigs, mockMetricsManager);
		final MetricsContext<?> metricsContext = mock(MetricsContext.class);
		when(metricsContext.metadata()).thenReturn(new HashMap<>());
		client.addMetricsContextForTest(metricsContext);
		final IllegalStateException injected = new IllegalStateException("injected: outcome publish");
		doThrow(injected).when(mockMetricsManager).updateTerminalDeleteFailureOutcome(anyString(), anyString());
		addStepSlice(client, mock(LoadStep.class));

		// No admission barrier was reached: the stop takes the incomplete duration branch.
		assertSame(injected, assertThrows(IllegalStateException.class, client::doStop));

		verify(mockMetricsManager, times(1)).unregister(metricsContext);
	}

	@Test
	void terminalCollectionReprobesEverySliceAfterAPartialLiveFlight() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch blockedProbeEntered = new CountDownLatch(1);
		final CountDownLatch releaseBlockedProbe = new CountDownLatch(1);
		final AtomicInteger completedProbeCalls = new AtomicInteger();
		final AtomicInteger blockedProbeCalls = new AtomicInteger();
		final LoadStep completedSlice = mock(LoadStep.class);
		final LoadStep blockedSlice = mock(LoadStep.class);
		when(completedSlice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(blockedSlice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			assertTrue(blockedProbeEntered.await(1, TimeUnit.SECONDS));
			return true;
		});
		when(completedSlice.deleteObjectLifecycle()).thenAnswer(invocation -> completedProbeCalls.incrementAndGet() == 1
						? cleanDeleteLifecycle()
						: new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true));
		when(blockedSlice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			if (blockedProbeCalls.incrementAndGet() == 1) {
				blockedProbeEntered.countDown();
				awaitIgnoringInterrupt(releaseBlockedProbe);
			}
			return cleanDeleteLifecycle();
		});
		when(completedSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		when(blockedSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, completedSlice);
		addRawStepSlice(client, blockedSlice);
		final Thread releaseThread = Thread.ofPlatform().unstarted(() -> {
			try {
				Thread.sleep(100);
			} catch (final InterruptedException interrupted) {
				Thread.currentThread().interrupt();
			} finally {
				releaseBlockedProbe.countDown();
			}
		});

		try {
			assertTrue(client.await(2, TimeUnit.SECONDS));
			releaseThread.start();

			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class, client::close);
			assertTrue(failure.getMessage().contains("operational failed objects=1"));
			verify(completedSlice, times(2)).deleteObjectLifecycle();
			verify(blockedSlice, times(2)).deleteObjectLifecycle();
		} finally {
			releaseBlockedProbe.countDown();
			if (releaseThread.isAlive()) {
				releaseThread.interrupt();
				releaseThread.join(TimeUnit.SECONDS.toMillis(2));
			}
		}
		awaitFailureBudgetSnapshotProbeCount(0);
	}

	@Test
	void workerCounterSnapshotsRunConcurrentlyUnderOneTerminalDeadline() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch probesEntered = new CountDownLatch(2);
		final CountDownLatch releaseProbes = new CountDownLatch(1);
		final List<LoadStep> slices = List.of(mock(LoadStep.class), mock(LoadStep.class));
		for (final LoadStep slice : slices) {
			when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
				probesEntered.countDown();
				assertTrue(
								probesEntered.await(1, TimeUnit.SECONDS),
								"worker counter probes did not enter the shared collection phase concurrently");
				awaitIgnoringInterrupt(releaseProbes);
				return cleanDeleteLifecycle();
			});
			when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
			addRawStepSlice(client, slice);
		}
		final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
		final Thread closeThread = Thread.ofPlatform().start(() -> {
			try {
				client.close();
			} catch (final Throwable failure) {
				closeFailure.set(failure);
			}
		});

		try {
			assertTrue(probesEntered.await(1, TimeUnit.SECONDS));
			assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotFlightCount());
			assertEquals(2, LoadStepClientBase.activeFailureBudgetSnapshotProbeTaskCount());
			closeThread.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(closeThread.isAlive(), "worker counter probes exceeded one shared terminal deadline");
			assertInstanceOf(IntegrityTerminalException.class, closeFailure.get());
			assertTrue(closeFailure.get().getMessage().contains("counters are missing"));
			assertEquals(1, LoadStepClientBase.activeFailureBudgetSnapshotFlightCount());
			assertEquals(2, LoadStepClientBase.activeFailureBudgetSnapshotProbeTaskCount());
			for (final LoadStep slice : slices) {
				verify(slice).deleteObjectLifecycle();
			}
		} finally {
			releaseProbes.countDown();
			closeThread.interrupt();
			closeThread.join(TimeUnit.SECONDS.toMillis(2));
		}
		awaitFailureBudgetSnapshotProbeCount(0);
	}

	@Test
	void durationPercentageGraceStartsBeforeEveryWorkerAcknowledgesScheduling() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-mode", "percentage");
		config.val("load-op-failureBudget-maxFailurePercent", 10.0);
		config.val("load-op-failureBudget-graceSeconds", 1L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch delayedStartEntered = new CountDownLatch(1);
		final CountDownLatch releaseDelayedStart = new CountDownLatch(1);
		final CountDownLatch admissionClosed = new CountDownLatch(1);
		final LoadStep failedSlice = mock(LoadStep.class);
		final LoadStep delayedSlice = mock(LoadStep.class);
		when(failedSlice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(delayedSlice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(failedSlice.deleteObjectLifecycle()).thenReturn(
						new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true));
		when(delayedSlice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		when(failedSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		when(delayedSlice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			delayedStartEntered.countDown();
			assertTrue(releaseDelayedStart.await(3, TimeUnit.SECONDS));
			return null;
		}).when(delayedSlice).startDurationInterval(anyLong());
		doAnswer(invocation -> {
			admissionClosed.countDown();
			return null;
		}).when(failedSlice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, failedSlice);
		addRawStepSlice(client, delayedSlice);
		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(5, TimeUnit.SECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});

		try {
			assertTrue(delayedStartEntered.await(1, TimeUnit.SECONDS));
			assertTrue(
							admissionClosed.await(1500, TimeUnit.MILLISECONDS),
							"positive percentage grace started only after the delayed worker acknowledged scheduling");
		} finally {
			releaseDelayedStart.countDown();
			awaitThread.join(TimeUnit.SECONDS.toMillis(3));
			if (awaitThread.isAlive()) {
				awaitThread.interrupt();
				awaitThread.join(TimeUnit.SECONDS.toMillis(2));
			}
		}

		assertFalse(awaitThread.isAlive());
		if (awaitFailure.get() != null) {
			assertInstanceOf(IntegrityTerminalException.class, awaitFailure.get());
		}
		assertThrows(IntegrityTerminalException.class, client::close);
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void durationBudgetStopDuringAwaitReportsPolicyInsteadOfInventoryExhaustion() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch awaitEntered = new CountDownLatch(1);
		final CountDownLatch admissionClosed = new CountDownLatch(1);
		final AtomicLong admissionClosedNanos = new AtomicLong();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			awaitEntered.countDown();
			if (!admissionClosed.await(20, TimeUnit.MILLISECONDS)) {
				return false;
			}
			// As the real slice did before it told a stop from an exhaustion: the stop emptied its
			// queue and its await read that as the inventory running out. The controller must name
			// the budget whatever a stopped slice reports.
			throw new IntegrityTerminalException(
							IntegrityTerminalException.Category.EXECUTION,
							"Standalone DELETE inventory slice exhausted before the requested duration; "
											+ "increase --seed-objects for a seeded run or provide/select a larger frozen inventory");
		});
		when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.RUNNING);
		// The monitor cannot observe a breach until the controller has entered its await phase.
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> awaitEntered.getCount() == 0
						? new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true)
						: DeleteObjectLifecycleSnapshot.empty());
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosedNanos.compareAndSet(0, System.nanoTime());
			admissionClosed.countDown();
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class,
							() -> client.await(30, TimeUnit.SECONDS));
			final long returnedNanos = System.nanoTime();
			assertTrue(failure.getMessage().contains("failed-object budget exceeded"), failure.getMessage());
			assertFalse(failure.getMessage().contains("inventory slice exhausted"), failure.getMessage());
			assertTrue(admissionClosedNanos.get() != 0, "budget monitor did not close admission");
			final long afterAdmissionClosedMillis = TimeUnit.NANOSECONDS.toMillis(returnedNanos - admissionClosedNanos.get());
			assertTrue(
							afterAdmissionClosedMillis < 1_000,
							"await returned " + afterAdmissionClosedMillis + " ms after admission closed");
		} finally {
			final IntegrityTerminalException closeFailure = assertThrows(IntegrityTerminalException.class, client::close);
			assertTrue(closeFailure.getMessage().contains("failed-object budget exceeded"));
			assertFalse(closeFailure.getMessage().contains("inventory slice exhausted"));
			assertNoLiveThreads(
							"spt-delete-failure-budget-",
							"spt-delete-failure-budget-snapshot-",
							"spt-delete-duration-start-",
							"spt-delete-await-");
		}
		verify(slice, atLeastOnce()).await(anyLong(), any(TimeUnit.class));
	}

	/**
	 * The controller's side of a stop that is not the failure budget's: a slice whose await fails
	 * once admission closes ends the controller's await promptly with that slice's cause, instead
	 * of polling to the deadline. The mock supplies the slice's text, so this covers only the
	 * controller; {@code LoadStepLocalSteadyStopPathTest} joins a real slice to the controller.
	 */
	@Test
	void durationStopDuringAwaitEndsPromptlyWithTheSlicesFailure() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch awaitEntered = new CountDownLatch(1);
		final CountDownLatch admissionClosed = new CountDownLatch(1);
		final AtomicLong admissionClosedNanos = new AtomicLong();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			awaitEntered.countDown();
			if (!admissionClosed.await(20, TimeUnit.MILLISECONDS)) {
				return false;
			}
			throw new IntegrityTerminalException(
							IntegrityTerminalException.Category.EXECUTION,
							"Standalone DELETE input slice was stopped before the requested duration");
		});
		when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.RUNNING);
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosedNanos.compareAndSet(0, System.nanoTime());
			admissionClosed.countDown();
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		final AtomicReference<Throwable> stopFailure = new AtomicReference<>();
		final Thread stopThread = Thread.ofPlatform().unstarted(() -> {
			try {
				assertTrue(awaitEntered.await(5, TimeUnit.SECONDS), "the controller never awaited the slice");
				client.stop();
			} catch (final Throwable failure) {
				stopFailure.set(failure);
			}
		});
		stopThread.start();
		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class,
							() -> client.await(30, TimeUnit.SECONDS));
			final long returnedNanos = System.nanoTime();
			assertTrue(failure.getMessage().contains("stopped before the requested duration"), failure.getMessage());
			assertFalse(failure.getMessage().contains("exhausted"), failure.getMessage());
			assertTrue(admissionClosedNanos.get() != 0, "the stop did not close admission");
			final long afterAdmissionClosedMillis = TimeUnit.NANOSECONDS.toMillis(returnedNanos - admissionClosedNanos.get());
			assertTrue(
							afterAdmissionClosedMillis < 1_000,
							"await returned " + afterAdmissionClosedMillis + " ms after admission closed");
		} finally {
			stopThread.join(TimeUnit.SECONDS.toMillis(10));
			assertFalse(stopThread.isAlive(), "the stop did not return");
			try {
				client.close();
			} catch (final IntegrityTerminalException closeFailure) {
				// The stopped slice never confirmed its deadline, so the run fails; not as exhausted.
				assertFalse(closeFailure.getMessage().contains("exhausted"), closeFailure.getMessage());
			}
			assertNoLiveThreads("spt-delete-await-");
		}
		assertNull(stopFailure.get());
	}

	/** A slice failure that lands with a budget stop stays on the budget failure as evidence. */
	@Test
	void durationBudgetStopKeepsASlicesRemoteFailureAsSuppressed() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch awaitEntered = new CountDownLatch(1);
		final CountDownLatch admissionClosed = new CountDownLatch(1);
		final java.rmi.ConnectException engineLost = new java.rmi.ConnectException("worker engine lost");
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
			awaitEntered.countDown();
			if (!admissionClosed.await(20, TimeUnit.MILLISECONDS)) {
				return false;
			}
			throw engineLost;
		});
		when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.RUNNING);
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> awaitEntered.getCount() == 0
						? new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true)
						: DeleteObjectLifecycleSnapshot.empty());
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosed.countDown();
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class,
							() -> client.await(30, TimeUnit.SECONDS));
			assertTrue(failure.getMessage().contains("failed-object budget exceeded"), failure.getMessage());
			assertTrue(
							java.util.Arrays.stream(failure.getSuppressed()).anyMatch(suppressed -> causedBy(suppressed, engineLost)),
							"the budget failure lost the slice's remote failure: " + java.util.Arrays.toString(failure.getSuppressed()));
		} finally {
			assertThrows(IntegrityTerminalException.class, client::close);
			assertNoLiveThreads("spt-delete-failure-budget-", "spt-delete-await-");
		}
	}

	private static boolean causedBy(final Throwable failure, final Throwable cause) {
		for (Throwable current = failure; current != null; current = current.getCause()) {
			if (current == cause) {
				return true;
			}
		}
		return false;
	}

	@Test
	void durationBudgetStopDuringStartupReportsPolicyInsteadOfInventoryExhaustion() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 0);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch startEntered = new CountDownLatch(1);
		final CountDownLatch admissionClosed = new CountDownLatch(1);
		final LoadStep slice = mock(LoadStep.class);
		doAnswer(invocation -> {
			startEntered.countDown();
			// Admission closes only after the monitor records the failure. Hold startup here
			// so the controller must observe that failure before it can enter the await phase.
			assertTrue(admissionClosed.await(5, TimeUnit.SECONDS), "budget monitor did not close admission");
			return null;
		}).when(slice).startDurationInterval(anyLong());
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> startEntered.getCount() == 0
						? new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true)
						: DeleteObjectLifecycleSnapshot.empty());
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosed.countDown();
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		assertDurationBudgetFailureAndClose(client);
		verify(slice, never()).await(anyLong(), any(TimeUnit.class));
	}

	private static void assertDurationBudgetFailureAndClose(final TestLoadStepClient client) throws Exception {
		try {
			final IntegrityTerminalException failure = assertThrows(
							IntegrityTerminalException.class,
							() -> client.await(30, TimeUnit.SECONDS));
			assertTrue(failure.getMessage().contains("failed-object budget exceeded"));
			assertFalse(failure.getMessage().contains("inventory slice exhausted"));
		} finally {
			final IntegrityTerminalException closeFailure = assertThrows(IntegrityTerminalException.class, client::close);
			assertTrue(closeFailure.getMessage().contains("failed-object budget exceeded"));
			assertFalse(closeFailure.getMessage().contains("inventory slice exhausted"));
			assertNoLiveThreads(
							"spt-delete-failure-budget-",
							"spt-delete-failure-budget-snapshot-",
							"spt-delete-duration-start-",
							"spt-delete-await-");
		}
	}

	@Test
	void earlyDurationBudgetBreachTightensDistributedDrainForNonterminalDispatch() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch durationAwaitEntered = new CountDownLatch(1);
		final CountDownLatch drainsStarted = new CountDownLatch(2);
		final CountDownLatch nonterminalDrainsObserved = new CountDownLatch(2);
		final CountDownLatch releaseDrains = new CountDownLatch(1);
		final CountDownLatch terminalValidationCompleted = new CountDownLatch(2);
		final CountDownLatch shutdownCompleted = new CountDownLatch(2);
		final AtomicBoolean admissionClosed = new AtomicBoolean();
		final List<Long> drainBudgets = Collections.synchronizedList(new ArrayList<>());
		final LoadStep failedSlice = mock(LoadStep.class);
		final LoadStep dispatchedSlice = mock(LoadStep.class);
		for (final LoadStep slice : List.of(failedSlice, dispatchedSlice)) {
			when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
				durationAwaitEntered.countDown();
				if (!admissionClosed.get()) {
					Thread.sleep(10);
				}
				return admissionClosed.get();
			});
			doAnswer(invocation -> {
				admissionClosed.set(true);
				return null;
			}).when(slice).closeOperationAdmissionForStepStop();
			doAnswer(invocation -> {
				drainBudgets.add(invocation.getArgument(0));
				drainsStarted.countDown();
				return null;
			}).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());
			when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenAnswer(invocation -> {
				final boolean complete = releaseDrains.getCount() == 0;
				if (!complete) {
					nonterminalDrainsObserved.countDown();
				}
				return complete;
			});
			doAnswer(invocation -> {
				terminalValidationCompleted.countDown();
				return null;
			}).when(slice).validateTerminalStateForStepStop();
			doAnswer(invocation -> {
				shutdownCompleted.countDown();
				return null;
			}).when(slice).shutdown();
			addRawStepSlice(client, slice);
		}
		when(failedSlice.deleteObjectLifecycle()).thenAnswer(invocation -> durationAwaitEntered.getCount() == 0
						? new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true)
						: DeleteObjectLifecycleSnapshot.empty());
		when(dispatchedSlice.deleteObjectLifecycle()).thenAnswer(invocation -> releaseDrains.getCount() == 0
						? new DeleteObjectLifecycleSnapshot(1, 1, 0, 0, 0, 1, 0, 0, true)
						: new DeleteObjectLifecycleSnapshot(1, 0, 0, 0, 0, 0, 0, 0, false));
		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(10, TimeUnit.SECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});

		boolean breachRelativeDrain = false;
		boolean terminalValidationReached = false;
		boolean shutdownReached = false;
		try {
			assertTrue(durationAwaitEntered.await(1, TimeUnit.SECONDS));
			assertTrue(drainsStarted.await(3, TimeUnit.SECONDS));
			assertTrue(nonterminalDrainsObserved.await(1, TimeUnit.SECONDS));
			synchronized (drainBudgets) {
				breachRelativeDrain = drainBudgets.size() == 2
								&& drainBudgets.stream().allMatch(
												budget -> budget >= 0 && budget <= TimeUnit.SECONDS.toNanos(1));
			}
		} finally {
			releaseDrains.countDown();
			terminalValidationReached = terminalValidationCompleted.await(3, TimeUnit.SECONDS);
			shutdownReached = shutdownCompleted.await(3, TimeUnit.SECONDS);
			awaitThread.join(TimeUnit.SECONDS.toMillis(2));
			if (awaitThread.isAlive()) {
				awaitThread.interrupt();
				awaitThread.join(TimeUnit.SECONDS.toMillis(2));
			}
		}

		assertTrue(
						breachRelativeDrain,
						"an early budget breach retained the original duration deadline instead of the breach-relative drain bound");
		assertTrue(terminalValidationReached, "the distributed stop skipped terminal validation after the bounded drain");
		assertTrue(shutdownReached, "the distributed stop skipped worker shutdown after the bounded drain");
		assertFalse(awaitThread.isAlive());
		assertInstanceOf(IntegrityTerminalException.class, awaitFailure.get());
		verify(failedSlice).validateTerminalStateForStepStop();
		verify(dispatchedSlice).validateTerminalStateForStepStop();
		verify(failedSlice).shutdown();
		verify(dispatchedSlice).shutdown();
		assertThrows(IntegrityTerminalException.class, client::close);
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-",
						"spt-delete-drain-");
	}

	@Test
	void durationDeadlineStopAndBudgetBreachCoordinateOnlyOnceWithoutResettingDrain() throws Exception {
		final Config config = durationConfig();
		config.val("load-op-wait-limit", 1);
		config.val("load-op-failureBudget-maxFailedObjects", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch admissionEntered = new CountDownLatch(1);
		final CountDownLatch snapshotEntered = new CountDownLatch(1);
		final CountDownLatch releaseAdmission = new CountDownLatch(1);
		final CountDownLatch breachedSnapshotReturned = new CountDownLatch(1);
		final CountDownLatch breachDeadlinePropagated = new CountDownLatch(1);
		final List<Long> drainBudgets = Collections.synchronizedList(new ArrayList<>());
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(false);
		when(slice.durationAwaitStatus()).thenAnswer(invocation -> admissionEntered.getCount() == 0
						? DurationAwaitStatus.REACHED_DEADLINE
						: null);
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			snapshotEntered.countDown();
			assertTrue(admissionEntered.await(1, TimeUnit.SECONDS));
			breachedSnapshotReturned.countDown();
			return new DeleteObjectLifecycleSnapshot(1, 1, 0, 1, 0, 0, 0, 0, true);
		});
		doAnswer(invocation -> {
			admissionEntered.countDown();
			assertTrue(releaseAdmission.await(2, TimeUnit.SECONDS));
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		doAnswer(invocation -> {
			final long remainingNanos = invocation.getArgument(0);
			if (remainingNanos <= TimeUnit.SECONDS.toNanos(1)) {
				breachDeadlinePropagated.countDown();
			}
			return null;
		}).when(slice).enforceDispatchedOperationsDeadlineForStepStop(anyLong());
		doAnswer(invocation -> {
			drainBudgets.add(invocation.getArgument(0));
			return null;
		}).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);
		final AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
		final Thread awaitThread = Thread.ofPlatform().start(() -> {
			try {
				client.await(5, TimeUnit.SECONDS);
			} catch (final Throwable failure) {
				awaitFailure.set(failure);
			}
		});
		final AtomicReference<Throwable> stopFailure = new AtomicReference<>();
		Thread stopThread = null;

		try {
			assertTrue(snapshotEntered.await(1, TimeUnit.SECONDS));
			stopThread = Thread.ofPlatform().start(() -> {
				try {
					client.stop();
				} catch (final Throwable failure) {
					stopFailure.set(failure);
				}
			});
			assertTrue(admissionEntered.await(1, TimeUnit.SECONDS));
			assertTrue(breachedSnapshotReturned.await(1, TimeUnit.SECONDS));
			assertTrue(
							breachDeadlinePropagated.await(1, TimeUnit.SECONDS),
							"the worker cutoff was not tightened while admission closure was still blocked");
		} finally {
			releaseAdmission.countDown();
			if (stopThread != null) {
				stopThread.join(TimeUnit.SECONDS.toMillis(3));
			}
			awaitThread.interrupt();
			awaitThread.join(TimeUnit.SECONDS.toMillis(3));
		}

		assertFalse(stopThread.isAlive());
		assertNull(stopFailure.get());
		assertFalse(awaitThread.isAlive());
		assertEquals(1, drainBudgets.size(), "the stop race repeated the distributed drain phase");
		assertTrue(
						drainBudgets.get(0) >= 0
										&& drainBudgets.get(0) <= TimeUnit.SECONDS.toNanos(1),
						"the concurrent failure-budget breach did not tighten the distributed drain deadline");
		verify(slice).closeOperationAdmissionForStepStop();
		verify(slice, atLeastOnce()).enforceDispatchedOperationsDeadlineForStepStop(anyLong());
		verify(slice).recoverQueuedOperationsForStepStop();
		verify(slice).shutdown();
		assertThrows(IntegrityTerminalException.class, client::close);
		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void budgetMonitorMayStopAndStartAgainWithoutLeaking() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						countDeleteConfig(), extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(slice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);

		assertTrue(client.await(1, TimeUnit.SECONDS));
		assertTrue(client.await(1, TimeUnit.SECONDS));
		assertDoesNotThrow(client::close);

		assertNoLiveThreads(
						"spt-delete-failure-budget-",
						"spt-delete-failure-budget-snapshot-");
	}

	@Test
	void terminalFailureBudgetDecisionIsPublishedIntoMetricsMetadata() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						countDeleteConfig(), extensions, ctxConfigs, mockMetricsManager);
		final Map<String, Object> metadata = new HashMap<>();
		final MetricsContext<?> metricsContext = mock(MetricsContext.class);
		when(metricsContext.metadata()).thenReturn(metadata);
		client.addMetricsContextForTest(metricsContext);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(slice.deleteObjectLifecycle()).thenReturn(
						new DeleteObjectLifecycleSnapshot(2, 2, 1, 1, 0, 0, 0, 1, true));
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);

		assertTrue(client.await(1, TimeUnit.SECONDS));
		assertDoesNotThrow(client::close);

		assertEquals(
						"completed_within_failure_budget",
						metadata.get(com.dell.spt.base.metrics.MetricsConstants.METADATA_DELETE_FAILURE_OUTCOME));
	}

	@Test
	void closePublishesFailureBudgetOutcomeIntoRetainedFleetMetrics() throws Exception {
		final var metricsManager = new MetricsManagerImpl(ServiceTaskExecutor.VT_EXECUTOR);
		metricsManager.setTerminalRetentionMillis(30_000L);
		final TestLoadStepClient client = closeCleanStepWithRetainedFleetRow(metricsManager);

		assertEquals(
						MetricsConstants.DELETE_FAILURE_OUTCOME_COMPLETED_CLEANLY,
						retainedFleetFailureOutcome(metricsManager, client.loadStepId()),
						"close must update the retained fleet row after the controller decision");
	}

	@Test
	void aNeverStartedPrototypeClosedAfterARealStepKeepsThatStepsRetainedOutcome() throws Exception {
		final var metricsManager = new MetricsManagerImpl(ServiceTaskExecutor.VT_EXECUTOR);
		metricsManager.setTerminalRetentionMillis(30_000L);
		final TestLoadStepClient step = closeCleanStepWithRetainedFleetRow(metricsManager);
		// An engine prototype inherits the real step's id from the base configuration.
		final TestLoadStepClient prototype = new TestLoadStepClient(
						countDeleteConfig(), extensions, ctxConfigs, metricsManager);

		assertDoesNotThrow(prototype::close);

		assertEquals(
						MetricsConstants.DELETE_FAILURE_OUTCOME_COMPLETED_CLEANLY,
						retainedFleetFailureOutcome(metricsManager, step.loadStepId()));
	}

	@Test
	void aNeverStartedDurationPrototypeStoppedAfterARealStepKeepsThatStepsRetainedOutcome() throws Exception {
		final var metricsManager = new MetricsManagerImpl(ServiceTaskExecutor.VT_EXECUTOR);
		metricsManager.setTerminalRetentionMillis(30_000L);
		final TestLoadStepClient step = closeCleanStepWithRetainedFleetRow(metricsManager);
		final Config config = durationConfig();
		config.val("load-step-id", step.loadStepId());
		try (var prototype = new TestLoadStepClient(config, extensions, ctxConfigs, metricsManager)) {
			assertDoesNotThrow(prototype::doStop);

			assertEquals(
							MetricsConstants.DELETE_FAILURE_OUTCOME_COMPLETED_CLEANLY,
							retainedFleetFailureOutcome(metricsManager, step.loadStepId()));
		}
	}

	private static String retainedFleetFailureOutcome(final MetricsManager metricsManager, final String stepId) {
		return metricsManager.getTerminalSteps().stream()
						.filter(entry -> entry.distributed && stepId.equals(entry.stepId))
						.findFirst()
						.orElseThrow().deleteMetrics
						.failureOutcome();
	}

	/** A count-mode standalone DELETE that completes cleanly and leaves its retained fleet row. */
	private TestLoadStepClient closeCleanStepWithRetainedFleetRow(final MetricsManagerImpl metricsManager)
					throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						countDeleteConfig(), extensions, ctxConfigs, metricsManager);
		final Map<String, Object> metadata = new HashMap<>();
		metadata.put(MetricsConstants.METADATA_DELETE_METRICS, true);
		metadata.put(
						MetricsConstants.METADATA_DELETE_FAILURE_OUTCOME,
						MetricsConstants.DELETE_FAILURE_OUTCOME_RUNNING);
		final DistributedAllMetricsSnapshot snapshot = mock(DistributedAllMetricsSnapshot.class);
		final RateMetricSnapshot success = mock(RateMetricSnapshot.class);
		final RateMetricSnapshot fails = mock(RateMetricSnapshot.class);
		final RateMetricSnapshot bytes = mock(RateMetricSnapshot.class);
		final TimingMetricSnapshot latency = mock(TimingMetricSnapshot.class);
		final TimingMetricSnapshot duration = mock(TimingMetricSnapshot.class);
		final TimingMetricSnapshot ttfb = mock(TimingMetricSnapshot.class);
		final ConcurrencyMetricSnapshot concurrency = mock(ConcurrencyMetricSnapshot.class);
		when(success.count()).thenReturn(1L);
		when(snapshot.successSnapshot()).thenReturn(success);
		when(snapshot.failsSnapshot()).thenReturn(fails);
		when(snapshot.byteSnapshot()).thenReturn(bytes);
		when(snapshot.latencySnapshot()).thenReturn(latency);
		when(snapshot.durationSnapshot()).thenReturn(duration);
		when(snapshot.ttfbSnapshot()).thenReturn(ttfb);
		when(snapshot.concurrencySnapshot()).thenReturn(concurrency);
		when(snapshot.elapsedTimeMillis()).thenReturn(1_000L);
		final DeleteMetricsSnapshot runningDeleteMetrics = DeleteMetricsSnapshot.builder(1)
						.requests(1, 1, 0, 0, 0, 1)
						.objects(1, 1, 1, 0, 0, 0, 0)
						.failureOutcome(MetricsConstants.DELETE_FAILURE_OUTCOME_RUNNING)
						.build();
		when(snapshot.deleteMetrics()).thenAnswer(ignored -> runningDeleteMetrics.toBuilder()
						.failureOutcome((String) metadata.get(
										MetricsConstants.METADATA_DELETE_FAILURE_OUTCOME))
						.build());
		final DistributedMetricsContext<?> context = mock(DistributedMetricsContext.class);
		when(context.loadStepId()).thenReturn(client.loadStepId());
		when(context.opType()).thenReturn(OpType.DELETE);
		when(context.lastSnapshot()).thenReturn(snapshot);
		when(context.metadata()).thenReturn(metadata);
		when(context.quantileValues()).thenReturn(List.of());
		when(context.nodeCount()).thenReturn(1);
		when(context.nodeAddrs()).thenReturn(List.of("local"));
		when(context.nodesPresent()).thenReturn(List.of("local"));
		when(context.contributorsPresent()).thenReturn(List.of("local"));
		when(context.concurrencyLimit()).thenReturn(1);
		when(context.itemDataSize()).thenReturn(new com.github.akurilov.commons.system.SizeInBytes(0));
		when(context.comment()).thenReturn("");
		when(context.runId()).thenReturn(1L);
		when(context.sumPersistEnabled()).thenReturn(false);
		when(context.timingPersistEnabled()).thenReturn(false);
		client.addMetricsContextForTest(context);
		metricsManager.register(context);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(slice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);

		final CapturingMessageAppender appender = new CapturingMessageAppender("Failure Policy:");
		appender.start();
		final var logger = LoggerContext.getContext(false).getLogger(Loggers.METRICS_STD_OUT.getName());
		logger.addAppender(appender);
		try {
			assertTrue(client.await(1, TimeUnit.SECONDS));
			assertDoesNotThrow(client::close);
			assertTrue(appender.awaitTarget(1, TimeUnit.SECONDS));
			assertTrue(
							appender.messages().stream().anyMatch(message -> message.contains(
											"Outcome:                   completed cleanly")),
							"engine-only result must contain the controller terminal verdict");
		} finally {
			logger.removeAppender(appender);
			appender.stop();
		}
		return client;
	}

	@Test
	void terminalCounterProbeTimesOutOnceAndFailsClosed() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-wait-limit", 0);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final CountDownLatch snapshotEntered = new CountDownLatch(1);
		final CountDownLatch releaseSnapshot = new CountDownLatch(1);
		final AtomicInteger snapshotCalls = new AtomicInteger();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> {
			snapshotCalls.incrementAndGet();
			snapshotEntered.countDown();
			awaitIgnoringInterrupt(releaseSnapshot);
			return cleanDeleteLifecycle();
		});
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);
		final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
		final Thread closeThread = Thread.ofPlatform().start(() -> {
			try {
				client.close();
			} catch (final Throwable failure) {
				closeFailure.set(failure);
			}
		});

		try {
			assertTrue(snapshotEntered.await(1, TimeUnit.SECONDS));
			closeThread.join(TimeUnit.SECONDS.toMillis(3));
			assertFalse(closeThread.isAlive(), "terminal counter collection exceeded its step-wide bound");
			assertEquals(1, snapshotCalls.get(), "terminal collection duplicated a blocked worker RPC");
			assertInstanceOf(IntegrityTerminalException.class, closeFailure.get());
			assertTrue(closeFailure.get().getMessage().contains("counters are missing"));
		} finally {
			releaseSnapshot.countDown();
			closeThread.interrupt();
			closeThread.join(TimeUnit.SECONDS.toMillis(2));
		}
		assertNoLiveThreads("spt-delete-failure-budget-snapshot-");
	}

	@Test
	void percentageBudgetBreachRemainsFailedWhenFinalPercentageFallsBelowLimit() throws Exception {
		final Config config = countDeleteConfig();
		config.val("load-op-failureBudget-mode", "percentage");
		config.val("load-op-failureBudget-maxFailurePercent", 10.0);
		config.val("load-op-failureBudget-graceSeconds", 0L);
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final AtomicBoolean admissionClosed = new AtomicBoolean();
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenAnswer(
						invocation -> admissionClosed.get());
		when(slice.deleteObjectLifecycle()).thenAnswer(invocation -> admissionClosed.get()
						? new DeleteObjectLifecycleSnapshot(102, 102, 100, 2, 0, 0, 0, 1, true)
						: new DeleteObjectLifecycleSnapshot(4, 4, 2, 2, 0, 0, 0, 1, true));
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		doAnswer(invocation -> {
			admissionClosed.set(true);
			return null;
		}).when(slice).closeOperationAdmissionForStepStop();
		addRawStepSlice(client, slice);

		assertTrue(client.await(3, TimeUnit.SECONDS));
		final IntegrityTerminalException failure = assertThrows(
						IntegrityTerminalException.class, client::close);

		assertTrue(failure.getMessage().contains("operational failed objects=2"));
		assertTrue(failure.getMessage().contains("accepted objects=100"));
		assertTrue(failure.getMessage().contains("outcome=FAILED"));
		assertTrue(failure.getMessage().contains("remains sticky"));
	}

	@Test
	void missingTerminalObjectCountersFailClosed() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(
						countDeleteConfig(), extensions, ctxConfigs, mockMetricsManager);
		final LoadStep slice = mock(LoadStep.class);
		when(slice.await(anyLong(), any(TimeUnit.class))).thenReturn(true);
		when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
		addRawStepSlice(client, slice);

		assertTrue(client.await(1, TimeUnit.SECONDS));
		final IntegrityTerminalException failure = assertThrows(
						IntegrityTerminalException.class, client::close);

		assertTrue(failure.getMessage().contains("counters are missing"));
	}

	private static Config durationConfig() {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "distributed-duration");
		config.val("load-op-type", "delete");
		config.val("load-op-delete-standalone", true);
		config.val("load-op-delete-duration", true);
		config.val("load-step-limit-time", "60s");
		return config;
	}

	private static Config countDeleteConfig() {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "distributed-count-budget");
		config.val("load-op-type", "delete");
		config.val("load-op-delete-standalone", true);
		config.val("load-op-delete-duration", false);
		config.val("load-op-limit-count", 10L);
		config.val("load-step-limit-time", "0s");
		return config;
	}

	@Test
	void exactOutputCountOmitsDistributedSlicesWithZeroShare() {
		final Config config = TestConfigBuilder.config();
		config.val("storage-integrity-output-requireExactCount", true);
		config.val("load-op-limit-count", 2L);
		final List<String> activeRemotes = LoadStepClientBase.participatingRemoteNodeAddrs(
						config, List.of("worker-a", "worker-b", "worker-c"));

		assertEquals(List.of("worker-a"), activeRemotes);
		final List<Config> slices = new ArrayList<>();
		for (int i = 0; i < 1 + activeRemotes.size(); i++) {
			slices.add(ConfigSliceUtil.initSlice(config));
		}
		ConfigSliceUtil.sliceLongValueBalanced(2L, slices, "load-op-limit-count");
		assertEquals(2L, slices.stream().mapToLong(
						slice -> slice.longVal("load-op-limit-count")).sum());
		assertTrue(slices.stream().allMatch(
						slice -> slice.longVal("load-op-limit-count") > 0));

		config.val("load-op-limit-count", 5L);
		final List<String> remainderRemotes = LoadStepClientBase.participatingRemoteNodeAddrs(
						config, List.of("worker-a", "worker-b", "worker-c"));
		assertEquals(List.of("worker-a", "worker-b", "worker-c"), remainderRemotes);
		final List<Config> remainderSlices = new ArrayList<>();
		for (int i = 0; i < 1 + remainderRemotes.size(); i++) {
			remainderSlices.add(ConfigSliceUtil.initSlice(config));
		}
		ConfigSliceUtil.sliceLongValueBalanced(5L, remainderSlices, "load-op-limit-count");
		assertEquals(5L, remainderSlices.stream().mapToLong(
						slice -> slice.longVal("load-op-limit-count")).sum());
		assertTrue(remainderSlices.stream().allMatch(
						slice -> slice.longVal("load-op-limit-count") > 0));

		final Config writeVerify = TestConfigBuilder.config();
		writeVerify.val("load-op-limit-count", 2L);
		assertEquals(
						List.of("worker-a", "worker-b", "worker-c"),
						LoadStepClientBase.participatingRemoteNodeAddrs(
										writeVerify, List.of("worker-a", "worker-b", "worker-c")));
	}

	@Test
	void distributedContributorIdsIncludeLocalSliceAndOnlyParticipatingRemotes() {
		final Config config = TestConfigBuilder.config();
		config.val("storage-integrity-output-requireExactCount", true);
		config.val("load-op-limit-count", 2L);

		assertEquals(
						List.of("local", "worker-a"),
						LoadStepClientBase.distributedContributorIds(
										config, List.of("worker-a", "worker-b", "worker-c")));
	}

	@Test
	@SuppressWarnings("unchecked")
	void terminalFailureCountsSumEveryContextByOperationType() {
		final MetricsContext<AllMetricsSnapshot> listA = mock(MetricsContext.class);
		final MetricsContext<AllMetricsSnapshot> listB = mock(MetricsContext.class);
		final MetricsContext<AllMetricsSnapshot> read = mock(MetricsContext.class);
		final AllMetricsSnapshot listASnapshot = mock(AllMetricsSnapshot.class);
		final AllMetricsSnapshot listBSnapshot = mock(AllMetricsSnapshot.class);
		final AllMetricsSnapshot readSnapshot = mock(AllMetricsSnapshot.class);
		final RateMetricSnapshot listAFailures = mock(RateMetricSnapshot.class);
		final RateMetricSnapshot listBFailures = mock(RateMetricSnapshot.class);
		final RateMetricSnapshot readFailures = mock(RateMetricSnapshot.class);
		when(listA.opType()).thenReturn(OpType.LIST);
		when(listB.opType()).thenReturn(OpType.LIST);
		when(read.opType()).thenReturn(OpType.READ);
		when(listA.lastSnapshot()).thenReturn(listASnapshot);
		when(listB.lastSnapshot()).thenReturn(listBSnapshot);
		when(read.lastSnapshot()).thenReturn(readSnapshot);
		when(listASnapshot.failsSnapshot()).thenReturn(listAFailures);
		when(listBSnapshot.failsSnapshot()).thenReturn(listBFailures);
		when(readSnapshot.failsSnapshot()).thenReturn(readFailures);
		when(listAFailures.count()).thenReturn(1L);
		when(listBFailures.count()).thenReturn(2L);
		when(readFailures.count()).thenReturn(4L);

		assertEquals(
						Map.of(OpType.LIST, 3L, OpType.READ, 4L),
						LoadStepClientBase.terminalFailureCounts(List.of(listA, listB, read)));
	}

	@Test
	@SuppressWarnings("unchecked")
	void metadataClientCloseRejectsPartialDiscoveryWhenTerminalListFailed() throws Exception {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "list-step");
		config.val("run-id", 110L);
		config.val("storage-driver-type", "s3");
		config.val("storage-integrity-mode", "metadata");
		config.val("storage-integrity-input-provenance", "external");
		config.val("load-op-type", "list");
		final TestLoadStepClient client = new TestLoadStepClient(
						config, extensions, ctxConfigs, mockMetricsManager);
		final MetricsContext<AllMetricsSnapshot> listMetrics = mock(MetricsContext.class);
		final AllMetricsSnapshot snapshot = mock(AllMetricsSnapshot.class);
		final RateMetricSnapshot failures = mock(RateMetricSnapshot.class);
		when(listMetrics.opType()).thenReturn(OpType.LIST);
		when(listMetrics.lastSnapshot()).thenReturn(snapshot);
		when(snapshot.failsSnapshot()).thenReturn(failures);
		when(failures.count()).thenReturn(1L);
		client.addMetricsContextForTest(listMetrics);

		final Path manifest = tempDir.resolve("verify-input.csv");
		Files.writeString(
						manifest,
						"bucket,key,size,version_id\r\n"
										+ "b,first-page-object,1,v1\r\n");
		Files.writeString(IntegrityManifestCompletion.emissionCountPath(manifest), "1\n");
		Files.writeString(IntegrityManifestCompletion.deleteMarkerCountPath(manifest), "0\n");
		addItemOutputAggregator(client, new CsvArtifactAggregator(
						"list-step", List.of(com.dell.spt.base.load.step.file.FileManager.INSTANCE), List.of(),
						manifest.toString(), 110, 0, OpType.LIST));

		final var failure = assertThrows(IntegrityTerminalException.class, client::doClose);

		assertEquals(IntegrityTerminalException.Category.EXECUTION, failure.category());
		assertTrue(failure.getMessage().contains("1 failed operation"));
		assertFalse(Files.exists(CsvArtifactAggregator.nodeSourcePath(manifest, 0)));
		assertFalse(Files.exists(IntegrityManifestCompletion.completionPath(manifest)));
	}

	@Test
	@SuppressWarnings("unchecked")
	void closeHandsTheCollectedItemOutputAndTheFinalSuccessCountsToTheStep() throws Exception {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "item-output-step");
		final String itemOutputFile = tempDir.resolve("items.csv").toString();
		config.val("item-output-file", itemOutputFile);
		final List<String> events = Collections.synchronizedList(new ArrayList<>());
		final TestLoadStepClient client = new TestLoadStepClient(config, extensions, ctxConfigs, mockMetricsManager) {
			@Override
			protected void itemOutputCollected(final String file, final Map<OpType, Long> successCounts) {
				events.add("checked " + file + " " + successCounts);
			}
		};
		final MetricsContext<AllMetricsSnapshot> createMetrics = mock(MetricsContext.class);
		final AllMetricsSnapshot snapshot = mock(AllMetricsSnapshot.class);
		final RateMetricSnapshot successes = mock(RateMetricSnapshot.class);
		when(createMetrics.opType()).thenReturn(OpType.CREATE);
		when(createMetrics.lastSnapshot()).thenReturn(snapshot);
		when(snapshot.successSnapshot()).thenReturn(successes);
		when(successes.count()).thenReturn(7L);
		// A closed context has no snapshot, so the counts must be read before the contexts close.
		doAnswer(invocation -> {
			events.add("metrics closed");
			when(createMetrics.lastSnapshot()).thenReturn(null);
			return null;
		}).when(createMetrics).close();
		client.addMetricsContextForTest(createMetrics);
		addItemOutputAggregator(client, () -> events.add("collected"));

		client.doClose();

		assertEquals(List.of("metrics closed", "collected", "checked " + itemOutputFile + " {CREATE=7}"), events);
	}

	@Test
	@SuppressWarnings("unchecked")
	void closeChecksNoItemOutputWhenTheStepHasNone() throws Exception {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "no-item-output-step");
		final List<String> events = Collections.synchronizedList(new ArrayList<>());
		final TestLoadStepClient client = new TestLoadStepClient(config, extensions, ctxConfigs, mockMetricsManager) {
			@Override
			protected void itemOutputCollected(final String file, final Map<OpType, Long> successCounts) {
				events.add("checked " + file);
			}
		};

		client.doClose();

		assertEquals(List.of(), events);
	}

	@Test
	@SuppressWarnings("unchecked")
	void successCountsSumEachTypeAndOmitTypesWithoutFinalMetrics() {
		final List<MetricsContext<AllMetricsSnapshot>> contexts = new ArrayList<>();
		for (final long count : new long[]{3, 4
		}) {
			final MetricsContext<AllMetricsSnapshot> context = mock(MetricsContext.class);
			final AllMetricsSnapshot snapshot = mock(AllMetricsSnapshot.class);
			final RateMetricSnapshot successes = mock(RateMetricSnapshot.class);
			when(context.opType()).thenReturn(OpType.CREATE);
			when(context.lastSnapshot()).thenReturn(snapshot);
			when(snapshot.successSnapshot()).thenReturn(successes);
			when(successes.count()).thenReturn(count);
			contexts.add(context);
		}
		final MetricsContext<AllMetricsSnapshot> unread = mock(MetricsContext.class);
		when(unread.opType()).thenReturn(OpType.READ);
		contexts.add(unread);

		assertEquals(Map.of(OpType.CREATE, 7L), LoadStepClientBase.successCounts(contexts));
	}

	@Nested
	@DisplayName("Constructor Tests")
	class ConstructorTests {

		@Test
		@DisplayName("Constructor with valid config should succeed")
		void testConstructorWithValidConfig() throws RemoteException {
			// Act
			TestLoadStepClient client = assertDoesNotThrow(() -> new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager));

			// Assert - Basic construction
			assertNotNull(client, "Client should not be null");

			// Assert - Configuration access works
			assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId(), "Step ID should match config");
			assertEquals("test-load-step", client.getTypeName(), "Type name should match implementation");

			// Assert - Initial state
			assertFalse(client.wasInitCalled(), "init() should not be called during construction");
			assertFalse(client.wasCopyInstanceCalled(), "copyInstance() should not be called during construction");
		}

		@Test
		@DisplayName("Constructor with null config should fail")
		void testConstructorWithNullConfig() {
			// Act & Assert
			assertThrows(Exception.class, () -> new TestLoadStepClient(null, extensions, ctxConfigs, mockMetricsManager),
							"Constructor should reject null config");
		}

		@Test
		@DisplayName("Constructor with null extensions should work")
		void testConstructorWithNullExtensions() throws RemoteException {
			// Act
			TestLoadStepClient client = assertDoesNotThrow(() -> new TestLoadStepClient(testConfig, null, ctxConfigs, mockMetricsManager));

			// Assert
			assertNotNull(client);
			assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
		}

		@Test
		@DisplayName("Constructor with null context configs should work")
		void testConstructorWithNullCtxConfigs() throws RemoteException {
			// Act
			TestLoadStepClient client = assertDoesNotThrow(() -> new TestLoadStepClient(testConfig, extensions, null, mockMetricsManager));

			// Assert
			assertNotNull(client);
			assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
		}

		@Test
		@DisplayName("Constructor with null metrics manager should work")
		void testConstructorWithNullMetricsManager() throws RemoteException {
			// Act
			TestLoadStepClient client = assertDoesNotThrow(() -> new TestLoadStepClient(testConfig, extensions, ctxConfigs, null));

			// Assert
			assertNotNull(client);
			assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
		}
	}

	@Nested
	@DisplayName("Basic Method Tests")
	class BasicMethodTests {

		private TestLoadStepClient client;

		@BeforeEach
		void setUp() {
			client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		}

		@Test
		@DisplayName("loadStepId() should return configured step ID")
		void testLoadStepId() throws RemoteException {
			assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
		}

		@Test
		@DisplayName("getTypeName() should return implementation type")
		void testGetTypeName() throws RemoteException {
			assertEquals("test-load-step", client.getTypeName());
		}

		@Test
		@DisplayName("loadStepId() should work with different configs")
		void testLoadStepIdWithDifferentConfigs() throws RemoteException {
			// Test with custom step ID
			Config customConfig = TestConfigBuilder.config();
			customConfig.val("load-step-id", "custom-test-step");
			TestLoadStepClient customClient = new TestLoadStepClient(
							customConfig, extensions, ctxConfigs, mockMetricsManager);

			assertEquals("custom-test-step", customClient.loadStepId());
		}

		@Test
		@DisplayName("Multiple instances should be independent")
		void testMultipleInstances() throws RemoteException {
			// Create second instance with different config
			Config config2 = TestConfigBuilder.config();
			config2.val("load-step-id", "second-step");
			TestLoadStepClient client2 = new TestLoadStepClient(
							config2, extensions, ctxConfigs, mockMetricsManager);

			// Assert independence
			assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
			assertEquals("second-step", client2.loadStepId());
			assertNotSame(client, client2);
		}
	}

	@Nested
	@DisplayName("Append/Config API Tests")
	class AppendConfigApiTests {

		@Test
		@DisplayName("append(Map) returns new instance with added context")
		void testAppendReturnsNewInstanceAndAddsContext() {
			TestLoadStepClient client = new TestLoadStepClient(testConfig, extensions, null, mockMetricsManager);
			var copy1 = client.append(java.util.Map.of("load-op-type", "read"));
			assertNotSame(client, copy1);
			assertTrue(((TestLoadStepClient) copy1).getCtxConfigsCount() >= 1);
			var copy2 = copy1.append(java.util.Map.of("load-op-type", "update"));
			assertTrue(((TestLoadStepClient) copy2).getCtxConfigsCount() >= 2);
		}

		@Test
		@DisplayName("config after append on same instance throws IllegalStateException")
		void testConfigAfterAppendThrows() {
			TestLoadStepClient client = new TestLoadStepClient(testConfig, extensions, null, mockMetricsManager);
			var appended = client.append(java.util.Map.of("load-op-type", "read"));
			assertThrows(IllegalStateException.class, () -> appended.config(java.util.Map.of("load-step-id", "x")));
		}

		@Test
		@DisplayName("await without start throws and triggers stop in finally")
		void testAwaitWithoutStartThrows() {
			TestLoadStepClient client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
			assertThrows(IllegalStateException.class, () -> client.await(1, java.util.concurrent.TimeUnit.MILLISECONDS));
		}
	}

	@Nested
	@DisplayName("Start/Await Integration Tests")
	class StartAwaitIntegrationTests {
		@Test
		@DisplayName("timing file aggregation is not initialized when timing persist is disabled")
		void testTimingAggregatorDisabledWhenTimingPersistFalse() {
			Config cfg = TestConfigBuilder.config();
			cfg.val("load-step-id", "timing-aggregator-disabled");
			cfg.val("output-metrics-timing-persist", false);
			cfg.val("load-step-node-addrs", java.util.Collections.emptyList());
			cfg.val("item-data-input-compressibility", 0.0);
			cfg.val("item-data-dedupable", false);
			cfg.val("item-data-verify", false);
			@SuppressWarnings("unchecked")
			final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
			when(factory.id()).thenReturn("test-load-step");
			when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(mock(LoadStep.class));
			TestLoadStepClient client = new TestLoadStepClient(cfg, List.of(factory), ctxConfigs, mockMetricsManager);

			assertDoesNotThrow(client::start);

			assertEquals(0, timingMetricsAggregatorCount(client));
			assertDoesNotThrow(client::doStop);
			assertDoesNotThrow(client::doShutdown);
			// This fixture has no real worker; terminal evidence must fail closed at collection.
			final var failure = assertThrows(IntegrityTerminalException.class, client::doClose);
			assertTrue(failure.getMessage().contains("operation.lifecycle.csv"));
		}

		@Test
		@DisplayName("Linear client accepts IEC item size and executes slice/aggregator init")
		void testLinearClientStartAndAwait() throws Exception {
			// Silence noisy INFO/ERROR logs produced during partial init in this integration smoke
			try (var levels = LoggerLevels.set(Map.of(Loggers.MSG.getName(), Level.WARN, Loggers.ERR.getName(), Level.OFF))) {
				// Use real extensions from classpath: LinearLoadStepExtension + DummyStorageDriverMockExtension
				List<Extension> classpathExts = Extension.load(LoadStepClientBaseTest.class.getClassLoader());
				Config cfg = TestConfigBuilder.config();
				// Its artifacts stay under the test directory, so a rerun must not find them as stale.
				cfg.val("load-step-id", "linear-client-test-" + java.util.UUID.randomUUID());
				cfg.val("item-data-size", "10KiB");
				cfg.val("item-output-file", ""); // avoid writing
				// Ensure no remote nodes to avoid retries
				cfg.val("load-step-node-addrs", java.util.Collections.emptyList());
				cfg.val("item-data-input-compressibility", 0.0);
				cfg.val("item-data-dedupable", false);
				cfg.val("item-data-verify", false);
				LinearLoadStepClient client = new LinearLoadStepClient(cfg, classpathExts, null, mockMetricsManager);
				// This fixture configures no items, so it reaches its slice and fails there with the reason.
				final var failure = assertThrows(RunTerminalException.class, client::start);
				assertTrue(failure.getMessage().contains("did not start"), failure.getMessage());
				// Stop/close regardless
				assertDoesNotThrow(client::doStop);
				assertDoesNotThrow(client::doShutdown);
				assertDoesNotThrow(client::doClose);
			}
		}
	}

	@Nested
	@DisplayName("Configuration Access Tests")
	class ConfigurationAccessTests {

		@Test
		@DisplayName("Configuration paths should be accessible through LoadStepClientBase")
		void testConfigurationPathsAccess() {
			Config config = TestConfigBuilder.config();
			config.val("load-step-id", "config-access-test");
			config.val("load-op-type", "read");
			config.val("storage-driver-limit-concurrency", 25);
			config.val("load-batch-size", 500);
			TestLoadStepClient client = new TestLoadStepClient(
							config, extensions, ctxConfigs, mockMetricsManager);

			assertDoesNotThrow(() -> {
				// These are paths that LoadStepClientBase actually uses
				assertEquals("config-access-test", client.loadStepId());
				assertEquals("read", config.stringVal("load-op-type"));
				assertEquals(25, config.intVal("storage-driver-limit-concurrency"));
				assertEquals(500, config.intVal("load-batch-size"));
			});
		}

		@Test
		@DisplayName("Configuration validation should work with various operation types")
		void testConfigurationWithDifferentOpTypes() {
			String[] opTypes = {"write", "read", "delete", "create"
			};

			for (String opType : opTypes) {
				Config config = TestConfigBuilder.config();
				config.val("load-op-type", opType);

				assertDoesNotThrow(() -> {
					new TestLoadStepClient(config, extensions, ctxConfigs, mockMetricsManager);
					assertEquals(opType, config.stringVal("load-op-type"));
				}, "Should work with operation type: " + opType);
			}
		}
	}

	@Nested
	@DisplayName("Copy Instance Tests")
	class CopyInstanceTests {

		private TestLoadStepClient originalClient;

		@BeforeEach
		void setUp() {
			originalClient = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		}

		@Test
		@DisplayName("copyInstance should create new instance with updated config")
		void testCopyInstance() throws RemoteException {
			// Arrange
			Config newConfig = TestConfigBuilder.config();
			newConfig.val("load-step-id", "copied-step");

			// Act
			TestLoadStepClient copy = originalClient.copyInstance(newConfig, Collections.emptyList());

			// Assert
			assertNotNull(copy);
			assertNotSame(originalClient, copy, "copyInstance should return new instance");
			assertTrue(originalClient.wasCopyInstanceCalled(), "copyInstance should be tracked in original");
			assertEquals(1, originalClient.getCopyInstanceCallCount());

			// Verify the copy has the new configuration
			assertEquals("copied-step", copy.loadStepId());
			assertEquals(testConfig.stringVal("load-step-id"), originalClient.loadStepId(), "Original should be unchanged");
		}

		@Test
		@DisplayName("copyInstance with same config should still create new instance")
		void testCopyInstanceWithSameConfig() {
			// Act
			TestLoadStepClient copy = originalClient.copyInstance(testConfig, ctxConfigs);

			// Assert
			assertNotNull(copy);
			assertNotSame(originalClient, copy);
			assertTrue(originalClient.wasCopyInstanceCalled());
		}

		@Test
		@DisplayName("Multiple copyInstance calls should be tracked")
		void testMultipleCopyInstanceCalls() {
			// Act
			originalClient.copyInstance(testConfig, ctxConfigs);
			originalClient.copyInstance(testConfig, ctxConfigs);
			originalClient.copyInstance(testConfig, ctxConfigs);

			// Assert
			assertEquals(3, originalClient.getCopyInstanceCallCount());
		}
	}

	@Nested
	@DisplayName("Initialization Tests")
	class InitializationTests {

		private TestLoadStepClient client;

		@BeforeEach
		void setUp() {
			client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		}

		@Test
		@DisplayName("init() method should be callable")
		void testInitMethod() {
			// Verify init hasn't been called during construction
			assertFalse(client.wasInitCalled());

			// Call init and verify it was tracked
			assertDoesNotThrow(() -> client.init());
			assertTrue(client.wasInitCalled());
		}

		@Test
		@DisplayName("init() should be callable multiple times without error")
		void testInitMultipleCalls() {
			assertDoesNotThrow(() -> {
				client.init();
				client.init();
				client.init();
			});
			assertTrue(client.wasInitCalled());
		}
	}

	@Nested
	@DisplayName("Configuration Slicing Tests")
	class ConfigurationSlicingTests {

		@Test
		@DisplayName("remoteNodeAddrs should handle empty node list")
		void testRemoteNodeAddrsEmpty() {
			Config config = TestConfigBuilder.config();
			TestLoadStepClient client = assertDoesNotThrow(
							() -> new TestLoadStepClient(config, extensions, ctxConfigs, mockMetricsManager));

			// This tests the remoteNodeAddrs method indirectly through construction
			assertNotNull(client);
			assertDoesNotThrow(client::loadStepId);
		}

		@Test
		@DisplayName("Config with different storage driver types should work")
		void testDifferentStorageDriverTypes() {
			String[] driverTypes = {"dummy-mock", "s3", "atmos", "swift", "fs"
			};

			for (String driverType : driverTypes) {
				Config config = TestConfigBuilder.config();
				config.val("storage-driver-type", driverType);
				config.val("load-step-id", "test-" + driverType);
				assertDoesNotThrow(() -> {
					TestLoadStepClient client = new TestLoadStepClient(
									config, extensions, ctxConfigs, mockMetricsManager);
					assertEquals("test-" + driverType, client.loadStepId());
					assertEquals(driverType, config.stringVal("storage-driver-type"));
				}, "Should work with driver type: " + driverType);
			}
		}

		@Test
		@DisplayName("Config with different batch sizes should work")
		void testDifferentBatchSizes() {
			int[] batchSizes = {1, 10, 100, 1000, 10000
			};

			for (int batchSize : batchSizes) {
				Config config = TestConfigBuilder.config();
				config.val("load-batch-size", batchSize);
				config.val("load-step-id", "batch-test-" + batchSize);
				assertDoesNotThrow(() -> {
					TestLoadStepClient client = new TestLoadStepClient(
									config, extensions, ctxConfigs, mockMetricsManager);
					assertEquals("batch-test-" + batchSize, client.loadStepId());
					assertEquals(batchSize, config.intVal("load-batch-size"));
				}, "Should work with batch size: " + batchSize);
			}
		}

		@Test
		@DisplayName("Config with different concurrency levels should work")
		void testDifferentConcurrencyLevels() {
			int[] concurrencyLevels = {1, 5, 10, 50, 100
			};

			for (int concurrency : concurrencyLevels) {
				Config config = TestConfigBuilder.config();
				config.val("storage-driver-limit-concurrency", concurrency);
				config.val("load-step-id", "concurrency-test-" + concurrency);
				assertDoesNotThrow(() -> {
					TestLoadStepClient client = new TestLoadStepClient(
									config, extensions, ctxConfigs, mockMetricsManager);
					assertEquals("concurrency-test-" + concurrency, client.loadStepId());
					assertEquals(concurrency, config.intVal("storage-driver-limit-concurrency"));
				}, "Should work with concurrency: " + concurrency);
			}
		}
	}

	@Nested
	@DisplayName("Configuration Integration Tests")
	class ConfigurationIntegrationTests {

		@Test
		@DisplayName("Complex configuration should work end-to-end")
		void testComplexConfiguration() {
			Config complexConfig = TestConfigBuilder.config();
			complexConfig.val("load-step-id", "complex-integration-test");
			complexConfig.val("load-op-type", "create");
			complexConfig.val("storage-driver-limit-concurrency", 75);
			complexConfig.val("load-batch-size", 250);
			complexConfig.val("storage-driver-type", "s3");
			assertDoesNotThrow(() -> {
				TestLoadStepClient client = new TestLoadStepClient(
								complexConfig, extensions, ctxConfigs, mockMetricsManager);

				// Verify all configuration aspects
				assertEquals("complex-integration-test", client.loadStepId());
				assertEquals("create", complexConfig.stringVal("load-op-type"));
				assertEquals(75, complexConfig.intVal("storage-driver-limit-concurrency"));
				assertEquals(250, complexConfig.intVal("load-batch-size"));
				assertEquals("s3", complexConfig.stringVal("storage-driver-type"));
				assertEquals("test-load-step", client.getTypeName());
			});
		}

		@Test
		@DisplayName("Configuration paths used by LoadStepClientBase should be accessible")
		void testActualConfigurationPaths() {
			Config config = TestConfigBuilder.config();
			new TestLoadStepClient(config, extensions, ctxConfigs, mockMetricsManager);

			// Test paths that LoadStepClientBase actually accesses
			assertAll("Configuration paths should be accessible",
							() -> assertDoesNotThrow(() -> config.stringVal("load-step-id")),
							() -> assertDoesNotThrow(() -> config.boolVal("load-step-idAutoGenerated")),
							() -> assertDoesNotThrow(() -> config.intVal("load-batch-size")),
							() -> assertDoesNotThrow(() -> config.stringVal("load-op-type")),
							() -> assertDoesNotThrow(() -> config.longVal("load-op-limit-count")),
							() -> assertDoesNotThrow(() -> config.stringVal("storage-driver-type")),
							() -> assertDoesNotThrow(() -> config.intVal("storage-driver-limit-concurrency")),
							() -> assertDoesNotThrow(() -> config.stringVal("storage-auth-file")),
							() -> assertDoesNotThrow(() -> config.stringVal("item-output-file")),
							() -> assertDoesNotThrow(() -> config.stringVal("run-comment")));
		}

		@Test
		@DisplayName("Error handling for invalid configuration should work")
		void testErrorHandlingForInvalidConfig() {
			// Test with config that has invalid values but proper structure
			Config config = TestConfigBuilder.config();
			config.val("load-step-id", "");
			config.val("storage-driver-limit-concurrency", 0);
			// Should not throw during construction
			assertDoesNotThrow(() -> {
				TestLoadStepClient client = new TestLoadStepClient(
								config, extensions, ctxConfigs, mockMetricsManager);
				assertNotNull(client);
			});
		}
	}

	@Nested
	@DisplayName("Lifecycle Tests")
	class LifecycleTests {

		private TestLoadStepClient client;

		@BeforeEach
		void setUp() {
			client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		}

		@Test
		@DisplayName("Newly created client should be in initial state")
		void testInitialState() {
			// Check initial state
			assertFalse(client.wasInitCalled(), "init should not be called during construction");
			assertFalse(client.wasCopyInstanceCalled(), "copyInstance should not be called during construction");

			// Basic functionality should work
			assertDoesNotThrow(() -> {
				assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
				assertEquals("test-load-step", client.getTypeName());
			});
		}

		@Test
		@DisplayName("Multiple method calls should work in sequence")
		void testMethodCallSequence() {
			assertDoesNotThrow(() -> {
				// Test sequence of method calls
				String stepId1 = client.loadStepId();
				String typeName1 = client.getTypeName();
				String stepId2 = client.loadStepId();
				String typeName2 = client.getTypeName();

				// Results should be consistent
				assertEquals(stepId1, stepId2);
				assertEquals(typeName1, typeName2);
				assertEquals(testConfig.stringVal("load-step-id"), stepId1);
				assertEquals("test-load-step", typeName1);
			});
		}

		@Test
		@DisplayName("init followed by additional method calls should work")
		void testInitThenMethods() {
			assertDoesNotThrow(() -> {
				// Call init first
				client.init();
				assertTrue(client.wasInitCalled());

				// Then call other methods
				assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
				assertEquals("test-load-step", client.getTypeName());
			});
		}

		@Test
		@DisplayName("copyInstance after init should preserve init state")
		void testCopyInstanceAfterInit() {
			// Initialize original
			client.init();
			assertTrue(client.wasInitCalled());

			// Create copy
			Config newConfig = TestConfigBuilder.config();
			newConfig.val("load-step-id", "copied-after-init");
			TestLoadStepClient copy = client.copyInstance(newConfig, Collections.emptyList());

			// Original should still show init was called
			assertTrue(client.wasInitCalled());
			assertTrue(client.wasCopyInstanceCalled());

			// Copy should be independent
			assertNotSame(client, copy);
			assertDoesNotThrow(() -> {
				assertEquals("copied-after-init", copy.loadStepId());
				assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
			});
		}

		@Test
		@DisplayName("Reset call tracking should work")
		void testResetCallTracking() {
			// Call methods to set tracking
			client.init();
			client.copyInstance(testConfig, ctxConfigs);

			assertTrue(client.wasInitCalled());
			assertTrue(client.wasCopyInstanceCalled());
			assertEquals(1, client.getCopyInstanceCallCount());

			// Reset and verify
			client.resetCallTracking();

			assertFalse(client.wasInitCalled());
			assertFalse(client.wasCopyInstanceCalled());
			assertEquals(0, client.getCopyInstanceCallCount());
		}
	}

	@Nested
	@DisplayName("Configuration Consistency Tests")
	class ConfigurationConsistencyTests {

		@Test
		@DisplayName("Configuration should remain consistent across method calls")
		void testConfigurationConsistency() {
			Config config = TestConfigBuilder.config();
			config.val("load-step-id", "consistency-test");
			config.val("load-op-type", "update");
			config.val("storage-driver-limit-concurrency", 42);
			config.val("load-batch-size", 777);
			TestLoadStepClient client = new TestLoadStepClient(
							config, extensions, ctxConfigs, mockMetricsManager);

			// Call methods multiple times and verify consistency
			for (int i = 0; i < 5; i++) {
				assertDoesNotThrow(() -> {
					assertEquals("consistency-test", client.loadStepId());
					assertEquals("update", config.stringVal("load-op-type"));
					assertEquals(42, config.intVal("storage-driver-limit-concurrency"));
					assertEquals(777, config.intVal("load-batch-size"));
					assertEquals("test-load-step", client.getTypeName());
				});
			}
		}

		@Test
		@DisplayName("Configuration changes should not affect existing instances")
		void testConfigurationIsolation() {
			// Create first client
			Config config1 = TestConfigBuilder.config();
			config1.val("load-step-id", "original");
			TestLoadStepClient client1 = new TestLoadStepClient(
							config1, extensions, ctxConfigs, mockMetricsManager);

			// Create second client with different config
			Config config2 = TestConfigBuilder.config();
			config2.val("load-step-id", "modified");
			TestLoadStepClient client2 = new TestLoadStepClient(
							config2, extensions, ctxConfigs, mockMetricsManager);

			// Verify isolation
			assertDoesNotThrow(() -> {
				assertEquals("original", client1.loadStepId());
				assertEquals("modified", client2.loadStepId());

				// Multiple calls should still be isolated
				assertEquals("original", client1.loadStepId());
				assertEquals("modified", client2.loadStepId());
			});
		}

		@Test
		@DisplayName("Complex configuration changes should work correctly")
		void testComplexConfigurationChanges() {
			// Start with one configuration
			Config config1 = TestConfigBuilder.config();
			config1.val("load-step-id", "complex-1");
			config1.val("load-op-type", "read");
			config1.val("storage-driver-limit-concurrency", 10);
			TestLoadStepClient client1 = new TestLoadStepClient(
							config1, extensions, ctxConfigs, mockMetricsManager);

			// Create copy with different configuration
			Config config2 = TestConfigBuilder.config();
			config2.val("load-step-id", "complex-2");
			config2.val("load-op-type", "write");
			config2.val("storage-driver-limit-concurrency", 100);
			config2.val("load-batch-size", 500);
			TestLoadStepClient client2 = client1.copyInstance(config2, Collections.emptyList());

			// Verify both work independently
			assertAll("Both clients should work with their respective configurations",
							() -> assertEquals("complex-1", client1.loadStepId()),
							() -> assertEquals("complex-2", client2.loadStepId()),
							() -> assertEquals("read", config1.stringVal("load-op-type")),
							() -> assertEquals("write", config2.stringVal("load-op-type")),
							() -> assertEquals(10, config1.intVal("storage-driver-limit-concurrency")),
							() -> assertEquals(100, config2.intVal("storage-driver-limit-concurrency")));
		}
	}

	@Nested
	@DisplayName("Error Resilience Tests")
	class ErrorResilienceTests {

		private TestLoadStepClient client;

		@BeforeEach
		void setUp() {
			client = new TestLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
		}

		@Test
		@DisplayName("Multiple init calls should not cause issues")
		void testMultipleInitCalls() {
			assertDoesNotThrow(() -> {
				for (int i = 0; i < 10; i++) {
					client.init();
					assertTrue(client.wasInitCalled());
				}
			});
		}

		@Test
		@DisplayName("Mixed method calls should work reliably")
		void testMixedMethodCalls() {
			assertDoesNotThrow(() -> {
				client.init();
				assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
				client.init();
				assertEquals("test-load-step", client.getTypeName());
				client.copyInstance(testConfig, ctxConfigs);
				assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
				client.init();
				assertEquals("test-load-step", client.getTypeName());
			});
		}

		@Test
		@DisplayName("Operations with null parameters should be handled gracefully")
		void testNullParameterHandling() {
			assertDoesNotThrow(() -> {
				// copyInstance with null config and null ctxConfigs
				// This might throw, but should be handled gracefully
				try {
					client.copyInstance(null, null);
				} catch (Exception e) {
					// Expected - null config should fail gracefully
					assertNotNull(e);
				}

				// Client should still be functional
				assertEquals(testConfig.stringVal("load-step-id"), client.loadStepId());
				assertEquals("test-load-step", client.getTypeName());
			});
		}

		@Test
		@DisplayName("Rapid successive operations should work")
		void testRapidSuccessiveOperations() {
			assertDoesNotThrow(() -> {
				for (int i = 0; i < 100; i++) {
					String stepId = client.loadStepId();
					String typeName = client.getTypeName();

					assertEquals(testConfig.stringVal("load-step-id"), stepId);
					assertEquals("test-load-step", typeName);

					if (i % 10 == 0) {
						client.init();
					}

					if (i % 15 == 0) {
						client.copyInstance(testConfig, ctxConfigs);
					}
				}
			});
		}
	}

	@Nested
	@DisplayName("Configuration Path Coverage Tests")
	class ConfigurationPathCoverageTests {

		@Test
		@DisplayName("All major configuration paths should be accessible")
		void testAllMajorConfigurationPaths() {
			Config config = TestConfigBuilder.config();
			assertDoesNotThrow(
							() -> new TestLoadStepClient(config, extensions, ctxConfigs, mockMetricsManager));

			// Test all the paths that LoadStepClientBase uses
			assertAll("All configuration paths should be accessible",
							() -> assertDoesNotThrow(() -> config.stringVal("load-step-id")),
							() -> assertDoesNotThrow(() -> config.boolVal("load-step-idAutoGenerated")),
							() -> assertDoesNotThrow(() -> config.intVal("load-batch-size")),
							() -> assertDoesNotThrow(() -> config.stringVal("load-op-type")),
							() -> assertDoesNotThrow(() -> config.longVal("load-op-limit-count")),
							() -> assertDoesNotThrow(() -> config.doubleVal("load-op-limit-rate")),
							() -> assertDoesNotThrow(() -> config.longVal("load-op-limit-fail-count")),
							() -> assertDoesNotThrow(() -> config.stringVal("storage-driver-type")),
							() -> assertDoesNotThrow(() -> config.intVal("storage-driver-limit-concurrency")),
							() -> assertDoesNotThrow(() -> config.stringVal("storage-auth-file")),
							() -> assertDoesNotThrow(() -> config.stringVal("item-output-file")),
							() -> assertDoesNotThrow(() -> config.stringVal("run-comment")),
							() -> assertDoesNotThrow(() -> config.stringVal("run-version")),
							() -> assertDoesNotThrow(() -> config.listVal("output-metrics-quantiles")));
		}

		@Test
		@DisplayName("Configuration paths should return expected values")
		void testConfigurationPathValues() {
			Config config = TestConfigBuilder.config();

			// Verify specific values match what we configured
			assertTrue(config.stringVal("load-step-id").startsWith("test-step-"));
			assertEquals(false, config.boolVal("load-step-idAutoGenerated"));
			assertEquals(100, config.intVal("load-batch-size"));
			assertEquals("create", config.stringVal("load-op-type"));
			assertEquals(0L, config.longVal("load-op-limit-count"));
			assertEquals(0.0, config.doubleVal("load-op-limit-rate"));
			assertEquals(100000L, config.longVal("load-op-limit-fail-count"));
			assertEquals("dummy-mock", config.stringVal("storage-driver-type"));
			assertEquals(10, config.intVal("storage-driver-limit-concurrency"));
			assertEquals("", config.stringVal("storage-auth-file"));
			assertEquals("", config.stringVal("item-output-file"));
			assertEquals("", config.stringVal("run-comment"));
			assertEquals("test-version", config.stringVal("run-version"));
			assertEquals(List.of(0.25, 0.5, 0.75), config.listVal("output-metrics-quantiles"));
		}

		@Test
		void testRunLoadStepClient() throws IOException, IllegalStateException, InterruptedException {
			// Local-only config: no remote node addrs to avoid 10-minute retry hang
			// against a nonexistent FileManager (exponential backoff up to 120s per retry)
			Config complexConfig = TestConfigBuilder.config();
			// Its artifacts stay under the test directory, so a rerun must not find them as stale.
			complexConfig.val("load-step-id", "complex-integration-test-" + java.util.UUID.randomUUID());
			testConfig.val("load-step-id", "complex-integration-linear-" + java.util.UUID.randomUUID());
			complexConfig.val("load-op-type", "create");
			complexConfig.val("storage-driver-limit-concurrency", 75);
			complexConfig.val("load-batch-size", 250);
			complexConfig.val("storage-driver-type", "s3");
			for (final Config config : List.of(complexConfig, testConfig)) {
				config.val("item-data-input-compressibility", 0.0);
				config.val("item-data-dedupable", false);
				config.val("item-data-verify", false);
			}

			TestLoadStepExtension newExt = new TestLoadStepExtension();

			List<Extension> extensions = new ArrayList<>();
			extensions.add(newExt);

			TestLoadStepClient client = new TestLoadStepClient(complexConfig, extensions, ctxConfigs, mockMetricsManager);
			// This fixture's extension builds no local step, so its start fails, with the reason.
			assertTrue(assertThrows(RunTerminalException.class, client::start).getCause().getMessage().contains("createLocal"));
			assertDoesNotThrow(() -> client.doShutdown());
			// No slice started, so the close collects and publishes nothing, and does not fail.
			assertDoesNotThrow(client::doClose);
			assertDoesNotThrow(() -> client.doStop());

			LinearLoadStepClient linearClient = new LinearLoadStepClient(testConfig, extensions, ctxConfigs, mockMetricsManager);
			assertEquals("step failed to start; see the engine log", assertThrows(RunTerminalException.class, linearClient::start).getMessage());
			assertDoesNotThrow(() -> linearClient.doShutdown());
			assertDoesNotThrow(linearClient::doClose);
			assertDoesNotThrow(() -> linearClient.doStop());
		}
	}

	@SuppressWarnings("unchecked")
	private static void addStepSlice(final LoadStepClientBase<?> client, final LoadStep slice) {
		try {
			when(slice.durationAwaitStatus()).thenReturn(DurationAwaitStatus.REACHED_DEADLINE);
			when(slice.isDispatchedOperationsDrainCompleteForStepStop()).thenReturn(true);
			when(slice.isDeleteInventoryPreValidationComplete()).thenReturn(true);
			when(slice.isDeleteInventoryVerificationCompleteForStepStop()).thenReturn(true);
			when(slice.deleteObjectLifecycle()).thenReturn(cleanDeleteLifecycle());
			addRawStepSlice(client, slice);
		} catch (final RemoteException e) {
			throw new LinkageError(e.getMessage(), e);
		}
	}

	private static DeleteObjectLifecycleSnapshot cleanDeleteLifecycle() {
		return new DeleteObjectLifecycleSnapshot(1, 1, 1, 0, 0, 0, 0, 1, true);
	}

	private static void awaitIgnoringInterrupt(final CountDownLatch release) {
		boolean interrupted = false;
		while (release.getCount() > 0) {
			try {
				release.await();
			} catch (final InterruptedException ignored) {
				interrupted = true;
			}
		}
		if (interrupted) {
			Thread.currentThread().interrupt();
		}
	}

	private static void awaitFailureBudgetSnapshotProbeCount(final int expected)
					throws InterruptedException {
		final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		do {
			if (LoadStepClientBase.activeFailureBudgetSnapshotFlightCount() == expected
							&& LoadStepClientBase.activeFailureBudgetSnapshotProbeTaskCount() == expected) {
				return;
			}
			Thread.sleep(10);
		} while (System.nanoTime() < deadlineNanos);
		assertEquals(expected, LoadStepClientBase.activeFailureBudgetSnapshotFlightCount());
		assertEquals(expected, LoadStepClientBase.activeFailureBudgetSnapshotProbeTaskCount());
	}

	@SuppressWarnings("unchecked")
	private static void addRawStepSlice(final LoadStepClientBase<?> client, final LoadStep slice) {
		try {
			final Field field = LoadStepClientBase.class.getDeclaredField("stepSlices");
			field.setAccessible(true);
			((List<LoadStep>) field.get(client)).add(slice);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError(e.getMessage(), e);
		}
	}

	static LoadStepServiceImpl newRealDurationService(
					final LoadStep localLoadStep, final int port) {
		final Config serviceConfig = TestConfigBuilder.config();
		serviceConfig.val("load-step-id", "real-rmi-duration");
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(REAL_RMI_STEP_TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenReturn(localLoadStep);
		return new LoadStepServiceImpl(
						port,
						List.of(factory),
						REAL_RMI_STEP_TYPE,
						serviceConfig,
						List.of(),
						mock(MetricsManager.class));
	}

	private static final class CapturingMessageAppender extends AbstractAppender {
		private final List<String> captured = Collections.synchronizedList(new ArrayList<>());
		private final CountDownLatch targetCaptured = new CountDownLatch(1);
		private final String target;

		private CapturingMessageAppender(final String target) {
			super("testLoadStepClientMessageCapture", null, null, true, Property.EMPTY_ARRAY);
			this.target = target;
		}

		@Override
		public void append(final LogEvent event) {
			final String message = event.getMessage().getFormattedMessage();
			captured.add(message);
			if (message.contains(target)) {
				targetCaptured.countDown();
			}
		}

		private boolean awaitTarget(final long timeout, final TimeUnit timeUnit) throws InterruptedException {
			return targetCaptured.await(timeout, timeUnit);
		}

		private List<String> messages() {
			synchronized (captured) {
				return List.copyOf(captured);
			}
		}
	}

	private enum RemoteCleanupFailurePhase {
		RECOVERY, DRAIN, SHUTDOWN, STOP, CLOSE
	}

	private static void configureOneShotFailure(
					final LoadStep slice,
					final RemoteCleanupFailurePhase phase,
					final AtomicInteger attempts) throws Exception {
		final org.mockito.stubbing.Answer<Void> answer = invocation -> {
			if (attempts.incrementAndGet() == 1) {
				throw new RemoteException("transient " + phase.name().toLowerCase(Locale.ROOT));
			}
			return null;
		};
		switch (phase) {
		case RECOVERY -> doAnswer(answer).when(slice).recoverQueuedOperationsForStepStop();
		case DRAIN -> doAnswer(answer).when(slice).startDispatchedOperationsDrainForStepStop(anyLong());
		case SHUTDOWN -> doAnswer(answer).when(slice).shutdown();
		case STOP -> doAnswer(answer).when(slice).stop();
		case CLOSE -> doAnswer(answer).when(slice).close();
		default -> throw new AssertionError(phase);
		}
	}

	private static void verifyRemotePhase(
					final LoadStep slice,
					final RemoteCleanupFailurePhase phase,
					final org.mockito.verification.VerificationMode mode) throws Exception {
		switch (phase) {
		case RECOVERY -> verify(slice, mode).recoverQueuedOperationsForStepStop();
		case DRAIN -> verify(slice, mode).startDispatchedOperationsDrainForStepStop(anyLong());
		case SHUTDOWN -> verify(slice, mode).shutdown();
		case STOP -> verify(slice, mode).stop();
		case CLOSE -> verify(slice, mode).close();
		default -> throw new AssertionError(phase);
		}
	}

	@SuppressWarnings("unchecked")
	private static void addItemOutputAggregator(
					final LoadStepClientBase<?> client, final AutoCloseable aggregator) {
		try {
			final Field field = LoadStepClientBase.class.getDeclaredField("itemOutputFileAggregators");
			field.setAccessible(true);
			((List<AutoCloseable>) field.get(client)).add(aggregator);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError(e.getMessage(), e);
		}
	}

	@SuppressWarnings("unchecked")
	private static void addDeleteArtifactAggregator(
					final LoadStepClientBase<?> client, final AutoCloseable aggregator) {
		try {
			final Field field = LoadStepClientBase.class.getDeclaredField("deleteArtifactAggregators");
			field.setAccessible(true);
			((List<AutoCloseable>) field.get(client)).add(aggregator);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError(e.getMessage(), e);
		}
	}

	private static int timingMetricsAggregatorCount(final LoadStepClientBase<?> client) {
		try {
			final Field field = LoadStepClientBase.class.getDeclaredField("itemTimingMetricsOutputFileAggregators");
			field.setAccessible(true);
			return ((List<?>) field.get(client)).size();
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError(e.getMessage(), e);
		}
	}
}

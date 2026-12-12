package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.data.DataDedupeConfig;
import com.dell.spt.base.data.RunDedupeSalts;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManager;
import com.github.akurilov.confuse.Config;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The step salt the entry derives for its configurations and slices, and the compressibility warning. */
class DedupeStepSaltsTest {

	private static final String SALT_KEY = "item-data-dedupe-salt";

	private final String stepId = "dedupe-salts-" + UUID.randomUUID();
	private Capture capture;
	private Level previousLevel;

	private static final class Capture extends AbstractAppender {
		private final List<String> messages = new CopyOnWriteArrayList<>();

		Capture() {
			super("dedupe-salts-warnings", null, null, true, Property.EMPTY_ARRAY);
		}

		@Override
		public void append(final LogEvent event) {
			messages.add(event.getMessage().getFormattedMessage());
		}
	}

	@BeforeEach
	void attach() {
		capture = new Capture();
		capture.start();
		final var logger = LoggerContext.getContext(false).getLogger(Loggers.MSG.getName());
		previousLevel = logger.getLevel();
		logger.addAppender(capture);
		logger.setLevel(Level.WARN);
	}

	@AfterEach
	void detach() {
		final var logger = LoggerContext.getContext(false).getLogger(Loggers.MSG.getName());
		logger.setLevel(previousLevel);
		logger.removeAppender(capture);
		capture.stop();
	}

	private static Config config(final String id, final long runId, final double ratio, final double compressibility) {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", id);
		config.val("run-id", runId);
		config.val("item-data-dedupe-ratio", ratio);
		config.val("item-data-input-compressibility", compressibility);
		return config;
	}

	/**
	 * The warnings for {@link #stepId} logged so far. The messages logger is asynchronous, so a sentinel is logged
	 * after the code under test and awaited: events from one thread are dispatched in order.
	 */
	private long warnings() throws InterruptedException {
		final var sentinel = stepId + "-sentinel";
		Loggers.MSG.warn("{}", sentinel);
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (capture.messages.stream().noneMatch(message -> message.contains(sentinel))
						&& System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		return capture.messages.stream().filter(message -> message.contains(stepId) && !message.contains(sentinel))
						.count();
	}

	@Test
	void oneStepSaltIsSharedByEverySliceOfTheBaseAndEveryContextAndTheSequenceAdvancesByOne() {
		final var salts = new RunDedupeSalts();
		final var base = config(stepId, 7L, 3.0, 0.0);
		base.val(SALT_KEY, "0x1111");
		final var activeCtx = config(stepId + "-ctx", 7L, 3.0, 0.0);
		final var offCtx = config(stepId + "-off", 7L, 0.0, 0.0);
		offCtx.val(SALT_KEY, "0x2222");
		final var contexts = List.of(activeCtx, offCtx);

		final var first = LoadStepClientBase.stepDedupeSalt(salts, base, contexts, stepId);
		assertTrue(first.isPresent());
		final var baseSlices = List.of(ConfigSliceUtil.initSlice(base), ConfigSliceUtil.initSlice(base));
		final var activeCtxSlices = List.of(ConfigSliceUtil.initSlice(activeCtx));
		final var offCtxSlices = List.of(ConfigSliceUtil.initSlice(offCtx));
		LoadStepClientBase.writeDedupeSalt(first.getAsLong(), baseSlices);
		LoadStepClientBase.writeDedupeSalt(first.getAsLong(), activeCtxSlices);
		LoadStepClientBase.writeDedupeSalt(first.getAsLong(), offCtxSlices);
		final var expected = DataDedupeConfig.formatSalt(DataDedupeConfig.stepSalt(0x1111L, stepId, 0));
		for (final var slice : baseSlices) {
			assertEquals(expected, slice.stringVal(SALT_KEY));
		}
		assertEquals(expected, activeCtxSlices.get(0).stringVal(SALT_KEY));
		assertEquals(expected, offCtxSlices.get(0).stringVal(SALT_KEY));
		// The step's own configurations keep the salts they were given.
		assertEquals("0x1111", base.stringVal(SALT_KEY));
		assertEquals("0x2222", offCtx.stringVal(SALT_KEY));

		final var nextBase = config(stepId, 7L, 3.0, 0.0);
		nextBase.val(SALT_KEY, "0x1111");
		final var next = LoadStepClientBase.stepDedupeSalt(salts, nextBase, List.of(), stepId);
		assertEquals(DataDedupeConfig.stepSalt(0x1111L, stepId, 1), next.getAsLong());
	}

	@Test
	void aContextWithItsRatioOffButAnExplicitSaltStillCountsForTheStep() {
		final var salts = new RunDedupeSalts();
		final var base = config(stepId, 9L, 0.0, 0.0);
		final var offCtx = config(stepId + "-off", 9L, 0.0, 0.0);
		offCtx.val(SALT_KEY, "0x3333");
		final var salt = LoadStepClientBase.stepDedupeSalt(salts, base, List.of(offCtx), stepId);
		assertFalse(salt.isPresent(), "no ratio-active configuration, so no step salt");
		final var active = config(stepId, 9L, 2.0, 0.0);
		final var withCtx = LoadStepClientBase.stepDedupeSalt(salts, active, List.of(offCtx), stepId);
		assertEquals(DataDedupeConfig.stepSalt(0x3333L, stepId, 0), withCtx.getAsLong());
	}

	@Test
	void everySliceOfAClientStepWithTwoNodesCarriesTheSameStepSalt() throws Exception {
		final var base = config(stepId, 7L, 3.0, 0.0);
		final var step = LoadStepClientBase.stepDedupeSalt(new RunDedupeSalts(), base, List.of(), stepId);
		final var nodes = List.of("node-a.test:1099", "node-b.test:1099");
		final var sliceCount = 1 + nodes.size();
		final List<Config> slices;
		final var client = new TestLoadStepClient(base, List.of(), null, mock(MetricsManager.class));
		try {
			slices = client.sliceConfig(base, sliceCount, nodes, false, true);
		} finally {
			client.close();
		}
		LoadStepClientBase.writeDedupeSalt(step.getAsLong(), slices);
		final var expected = DataDedupeConfig.formatSalt(step.getAsLong());
		assertEquals(sliceCount, slices.size());
		for (final var slice : slices) {
			assertEquals(expected, slice.stringVal(SALT_KEY));
			assertEquals(3.0, slice.doubleVal("item-data-dedupe-ratio"));
		}
	}

	@Test
	void theBaseConfigurationGetsNoSaltWrittenIntoItAtTheStart() {
		final var base = config(stepId, 7L, 3.0, 0.0);
		LoadStepClientBase.stepDedupeSalt(new RunDedupeSalts(), base, List.of(), stepId);
		assertEquals(0, ((Number) base.val(SALT_KEY)).intValue());
	}

	@Test
	void theCompressibilityWarningIsLoggedOncePerStepWhenTheRingCollapses() throws Exception {
		final var base = config(stepId, 7L, 3.0, 100.0);
		final var ctx = config(stepId + "-ctx", 7L, 3.0, 100.0);
		LoadStepClientBase.warnCompressibilityCollapsesRing(stepId, base, List.of(ctx));
		assertEquals(1, warnings());
	}

	@Test
	void noCompressibilityWarningBelowTheCollapseThreshold() throws Exception {
		LoadStepClientBase.warnCompressibilityCollapsesRing(stepId, config(stepId, 7L, 3.0, 50.0), List.of());
		assertEquals(0, warnings());
	}

	@Test
	void noCompressibilityWarningAtRatioOneOrWithTheRatioOff() throws Exception {
		LoadStepClientBase.warnCompressibilityCollapsesRing(stepId, config(stepId, 7L, 1.0, 100.0), List.of());
		LoadStepClientBase.warnCompressibilityCollapsesRing(stepId, config(stepId, 7L, 0.0, 100.0), List.of());
		assertEquals(0, warnings());
	}
}

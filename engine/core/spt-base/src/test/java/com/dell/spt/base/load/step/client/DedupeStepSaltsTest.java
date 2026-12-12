package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.data.RunDedupeSalts;
import com.dell.spt.base.logging.Loggers;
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

/** The step salts the entry derives for its configurations and slices, and the compressibility warning. */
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
	void theBaseAndEveryActiveContextGetADerivedStepSaltAndAnOffContextKeepsNone() {
		final var base = config(stepId, 7L, 3.0, 0.0);
		final var activeCtx = config(stepId + "-ctx", 7L, 3.0, 0.0);
		final var offCtx = config(stepId + "-off", 7L, 0.0, 0.0);
		LoadStepClientBase.applyDedupeSalts(
						new RunDedupeSalts(), base, List.of(activeCtx, offCtx), stepId, i -> stepId + "-ctx" + i);
		assertTrue(base.stringVal(SALT_KEY).matches("0x[0-9a-f]{16}"), base.stringVal(SALT_KEY));
		assertTrue(activeCtx.stringVal(SALT_KEY).matches("0x[0-9a-f]{16}"), activeCtx.stringVal(SALT_KEY));
		assertEquals(0, ((Number) offCtx.val(SALT_KEY)).intValue());
	}

	@Test
	void everySliceOfTwoNodesCarriesTheSameStepSalt() {
		final var base = config(stepId, 7L, 3.0, 0.0);
		LoadStepClientBase.applyDedupeSalts(new RunDedupeSalts(), base, List.of(), stepId, i -> stepId);
		final var nodeOne = ConfigSliceUtil.initSlice(base);
		final var nodeTwo = ConfigSliceUtil.initSlice(base);
		assertEquals(base.stringVal(SALT_KEY), nodeOne.stringVal(SALT_KEY));
		assertEquals(base.stringVal(SALT_KEY), nodeTwo.stringVal(SALT_KEY));
	}

	@Test
	void twoStepsWithOneIdInOneRunGetDifferentSaltsAndAFreshRunReproducesThem() {
		final var salts = new RunDedupeSalts();
		final var first = config(stepId, 7L, 3.0, 0.0);
		first.val(SALT_KEY, "0x0123456789abcdef");
		final var second = config(stepId, 7L, 3.0, 0.0);
		second.val(SALT_KEY, "0x0123456789abcdef");
		LoadStepClientBase.applyDedupeSalts(salts, first, List.of(), stepId, i -> stepId);
		LoadStepClientBase.applyDedupeSalts(salts, second, List.of(), stepId, i -> stepId);
		assertNotEquals(first.stringVal(SALT_KEY), second.stringVal(SALT_KEY));

		final var freshRun = config(stepId, 8L, 3.0, 0.0);
		freshRun.val(SALT_KEY, "0x0123456789abcdef");
		LoadStepClientBase.applyDedupeSalts(new RunDedupeSalts(), freshRun, List.of(), stepId, i -> stepId);
		assertEquals(first.stringVal(SALT_KEY), freshRun.stringVal(SALT_KEY));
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

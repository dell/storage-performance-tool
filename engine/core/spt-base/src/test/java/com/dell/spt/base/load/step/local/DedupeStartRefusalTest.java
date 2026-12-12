package com.dell.spt.base.load.step.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.load.step.local.context.LoadStepContext;
import com.dell.spt.base.metrics.MetricsManager;
import com.github.akurilov.confuse.Config;
import java.util.List;
import org.junit.jupiter.api.Test;

/** A target ratio configuration the step refuses before any target is touched. */
class DedupeStartRefusalTest {

	private static class Step extends LoadStepLocalBase {

		private int provisionCalls;
		private int initCalls;

		private Step(final Config config, final List<Config> ctxConfigs) {
			super(config, List.<Extension> of(), ctxConfigs, mock(MetricsManager.class));
		}

		@Override
		public String getTypeName() {
			return "dedupe-refusal-test";
		}

		@Override
		protected void provisionTargetBuckets() {
			provisionCalls++;
		}

		@Override
		protected void init() {
			initCalls++;
			stepContexts.addAll(List.<LoadStepContext> of());
		}
	}

	private static Config config() {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "dedupe-refusal-" + java.util.UUID.randomUUID());
		return config;
	}

	private static RunTerminalException refusedRun(final Config config, final List<Config> ctxConfigs) {
		final var step = new Step(config, ctxConfigs);
		return assertThrows(RunTerminalException.class, step::run);
	}

	private static void assertRefused(final RunTerminalException failure, final String message) {
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
		assertEquals("step failed to start: " + message, failure.getMessage());
	}

	@Test
	void aRatioBelowOneIsRefused() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 0.5);
		assertRefused(
						refusedRun(config, List.of()),
						"item.data.dedupe.ratio must be 0 (off) or a number from 1 to 10000, got: 0.5");
	}

	@Test
	void aUnitThatIsNotAPowerOfTwoIsRefused() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 2.0);
		config.val("item-data-dedupe-unit", "3KiB");
		assertRefused(
						refusedRun(config, List.of()),
						"item.data.dedupe.unit must be a power of two from 4KiB to item.data.input.layer.size (4194304 bytes), got: 3072");
	}

	@Test
	void aUnitAboveTheLayerSizeIsRefused() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 2.0);
		config.val("item-data-dedupe-unit", "8MiB");
		assertRefused(
						refusedRun(config, List.of()),
						"item.data.dedupe.unit must be a power of two from 4KiB to item.data.input.layer.size (4194304 bytes), got: 8388608");
	}

	@Test
	void aUnitOfSixKibIsRefusedAsNotAPowerOfTwo() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 2.0);
		config.val("item-data-dedupe-unit", "6KiB");
		assertRefused(
						refusedRun(config, List.of()),
						"item.data.dedupe.unit must be a power of two from 4KiB to item.data.input.layer.size (4194304 bytes), got: 6144");
	}

	@Test
	void aRangeUnitIsRefusedAsNotOneSize() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 2.0);
		config.val("item-data-dedupe-unit", "4KiB-8KiB");
		assertRefused(refusedRun(config, List.of()), "item.data.dedupe.unit must be one size, not a range");
	}

	@Test
	void aRangeLayerSizeIsRefusedWhenTheRatioIsSet() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 2.0);
		config.val("item-data-input-layer-size", "4MiB-8MiB");
		assertRefused(
						refusedRun(config, List.of()),
						"item.data.input.layer.size must be one size when item.data.dedupe.ratio is set");
	}

	@Test
	void aRatioWithAnInputFileIsRefused() {
		final var config = config();
		config.val("item-data-dedupe-ratio", 2.0);
		config.val("item-data-input-file", "/some/input.bin");
		assertRefused(
						refusedRun(config, List.of()),
						"item.data.dedupe.ratio must be 0 when item.data.input.file is set");
	}

	@Test
	void aContextWithABadRatioIsRefusedWithTheBaseConfigValid() {
		final var ctx = TestConfigBuilder.config();
		ctx.val("item-data-dedupe-ratio", 20_000.0);
		assertRefused(
						refusedRun(config(), List.of(ctx)),
						"item.data.dedupe.ratio must be 0 (off) or a number from 1 to 10000, got: 20000.0");
	}

	@Test
	void aBadSaltOnARatioOffBaseIsRefusedBeforeAnyTargetIsTouched() {
		final var base = config();
		base.val("item-data-dedupe-salt", "not-a-salt");
		final var ctx = TestConfigBuilder.config();
		ctx.val("item-data-dedupe-ratio", 2.0);
		ctx.val("item-data-dedupe-salt", "0x1111");
		final var step = new Step(base, List.of(ctx));
		assertRefused(
						assertThrows(RunTerminalException.class, step::run),
						"item.data.dedupe.salt must be an unsigned 64-bit decimal or a 0x hex value");
		assertEquals(0, step.provisionCalls);
		assertEquals(0, step.initCalls);
	}

	@Test
	void aBadSaltOnARatioOffContextIsRefusedBeforeAnyTargetIsTouched() {
		final var base = config();
		base.val("item-data-dedupe-ratio", 2.0);
		final var ctx = TestConfigBuilder.config();
		ctx.val("item-data-dedupe-salt", "not-a-salt");
		final var step = new Step(base, List.of(ctx));
		assertRefused(
						assertThrows(RunTerminalException.class, step::run),
						"item.data.dedupe.salt must be an unsigned 64-bit decimal or a 0x hex value");
		assertEquals(0, step.provisionCalls);
		assertEquals(0, step.initCalls);
	}
}

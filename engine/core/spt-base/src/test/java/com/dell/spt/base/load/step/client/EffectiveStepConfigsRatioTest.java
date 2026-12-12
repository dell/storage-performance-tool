package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.metrics.MetricsManager;
import com.github.akurilov.confuse.Config;
import java.util.List;
import java.util.OptionalDouble;
import org.junit.jupiter.api.Test;

/**
 * The ratio a step needs comes from its effective configurations: a context's ratio counts when the base has none, and a
 * context's zero cancels a base ratio.
 */
class EffectiveStepConfigsRatioTest {

	private static Config config(final Double ratio) {
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", "effective-ratio");
		config.val("load-op-type", "create");
		config.val("output-metrics-timing-persist", false);
		if (ratio != null) {
			config.val("item-data-dedupe-ratio", ratio);
			config.val("item-data-dedupable", true);
		}
		return config;
	}

	private static OptionalDouble neededRatio(final Config base, final List<Config> contexts) throws Exception {
		final var client = new TestLoadStepClient(base, List.of(), contexts, mock(MetricsManager.class));
		try {
			return LoadStepClientBase.neededDedupeRatio(client.effectiveStepConfigs());
		} finally {
			client.close();
		}
	}

	@Test
	void aContextOnlyRatioIsNeeded() throws Exception {
		final var needed = neededRatio(config(null), List.of(config(3.0)));
		assertTrue(needed.isPresent());
		assertEquals(3.0, needed.getAsDouble());
	}

	@Test
	void aContextZeroCancelsTheBaseRatio() throws Exception {
		assertFalse(neededRatio(config(3.0), List.of(config(0.0))).isPresent());
	}

	@Test
	void noContextsUseTheBaseRatio() throws Exception {
		final var needed = neededRatio(config(3.0), null);
		assertTrue(needed.isPresent());
		assertEquals(3.0, needed.getAsDouble());
	}
}

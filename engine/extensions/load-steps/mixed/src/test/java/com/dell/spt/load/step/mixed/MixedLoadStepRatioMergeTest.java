package com.dell.spt.load.step.mixed;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.impl.BasicConfig;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The ratio a mixed step's refusal checks is the one its merged configuration runs: MixedLoadStepClient's effective
 * configuration is MixedLoadStepLocal.mergedConfig, so a context that sets the ratio to 0 over a base of 3 turns it off.
 */
class MixedLoadStepRatioMergeTest {

	private static Config ratio(final double value) {
		final Map<String, Object> schema = new HashMap<>();
		schema.put("item", Map.of("data", Map.of("dedupe", Map.of("ratio", Double.class))));
		final Map<String, Object> dedupe = new HashMap<>();
		dedupe.put("ratio", value);
		final Map<String, Object> data = new HashMap<>();
		data.put("dedupe", dedupe);
		final Map<String, Object> item = new HashMap<>();
		item.put("data", data);
		final Map<String, Object> tree = new HashMap<>();
		tree.put("item", item);
		return new BasicConfig("-", schema, tree);
	}

	@Test
	void aContextRatioOfZeroOverABaseRatioOfThreeGivesTheMergedStepNoRatio() {
		final var merged = MixedLoadStepLocal.mergedConfig(ratio(3.0), List.of(ratio(0.0)));
		assertEquals(0.0, merged.doubleVal("item-data-dedupe-ratio"));
	}

	@Test
	void aContextRatioOfThreeOverABaseRatioOfZeroGivesTheMergedStepTheRatio() {
		final var merged = MixedLoadStepLocal.mergedConfig(ratio(0.0), List.of(ratio(3.0)));
		assertEquals(3.0, merged.doubleVal("item-data-dedupe-ratio"));
	}
}

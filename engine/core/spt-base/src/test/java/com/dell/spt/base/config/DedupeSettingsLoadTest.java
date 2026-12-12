package com.dell.spt.base.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.Constants;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DedupeSettingsLoadTest {

	private static Map<String, Object> schema() throws Exception {
		return SchemaProvider.resolveAndReduce(Constants.APP_NAME, DedupeSettingsLoadTest.class.getClassLoader());
	}

	private static Config dedupe(final Config config) {
		return config.configVal("item").configVal("data").configVal("dedupe");
	}

	@Test
	void theShippedDefaultsLoadTheDedupeSettings() throws Exception {
		final var defaults = Path.of(DedupeSettingsLoadTest.class.getResource("/config/defaults.yaml").toURI()).toFile();
		final var dedupe = dedupe(ConfigUtil.loadConfig(defaults, schema()));
		assertEquals(0.0, dedupe.doubleVal("ratio"));
		assertEquals("128KiB", dedupe.stringVal("unit"));
		assertEquals(0, ((Number) dedupe.val("salt")).longValue());
	}

	@ParameterizedTest(name = "salt {0} loads as {1}")
	@CsvSource(delimiterString = "|", value = {
			"\"0xffffffffffffffff\"|0xffffffffffffffff",
			"18446744073709551615|18446744073709551615",
			"0|0",
			"\"18446744073709551615\"|18446744073709551615",
			"\"0x0123456789abcdef\"|0x0123456789abcdef",
			"9223372036854775808|9223372036854775808"
	})
	void aSaltFormLoadsWithoutBeingRefused(final String yamlValue, final String expected) throws Exception {
		final var document = "item:\n  data:\n    dedupe:\n      ratio: 3\n      unit: 64KiB\n      salt: " + yamlValue + "\n";
		final var dedupe = dedupe(ConfigUtil.loadConfig(document, ConfigFormat.YAML, schema()));
		System.out.println("SALT_PROBE yaml=" + yamlValue + " java=" + dedupe.val("salt").getClass().getName()
						+ " text=" + dedupe.val("salt"));
		assertEquals(expected, String.valueOf(dedupe.val("salt")));
		assertTrue(dedupe.doubleVal("ratio") == 3.0);
		assertEquals("64KiB", dedupe.stringVal("unit"));
	}
}

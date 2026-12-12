package com.dell.spt.base;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.data.DataDedupeConfig;
import com.github.akurilov.confuse.Config;
import org.junit.jupiter.api.Test;

class DedupeSaltArgumentTest {

	private static DataDedupeConfig.Settings settingsFrom(final String... args) {
		final Config config = Main.applyArgsToConfig(args, TestConfigBuilder.config(), "dedupe-salt-step");
		return DataDedupeConfig.settings(config.configVal("item").configVal("data"));
	}

	@Test
	void hexSaltArgumentReachesTheConfigAsUnsigned64Bit() {
		final var settings = settingsFrom("--item-data-dedupe-ratio=3", "--item-data-dedupe-salt=0xffffffffffffffff");
		assertEquals(-1L, settings.salt());
		assertEquals(3.0, settings.ratio());
	}

	@Test
	void decimalSaltArgumentReachesTheConfigAsUnsigned64Bit() {
		final var settings = settingsFrom("--item-data-dedupe-ratio=3", "--item-data-dedupe-salt=18446744073709551615");
		assertEquals(-1L, settings.salt());
	}

	@Test
	void ratioAndUnitArgumentsReachTheConfig() {
		final var settings = settingsFrom("--item-data-dedupe-ratio=3", "--item-data-dedupe-unit=64KiB");
		assertEquals(3.0, settings.ratio());
		assertEquals(64 * 1024, settings.unitBytes());
	}
}

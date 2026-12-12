package com.dell.spt.base.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.config.TestConfigBuilder;
import com.github.akurilov.confuse.Config;
import java.math.BigInteger;
import org.junit.jupiter.api.Test;

class DataDedupeConfigTest {

	private static Config itemData(final Object ratio, final Object unit, final Object salt) {
		final var config = TestConfigBuilder.config();
		config.val("item-data-dedupe-ratio", ratio);
		config.val("item-data-dedupe-unit", unit);
		config.val("item-data-dedupe-salt", salt);
		return config.configVal("item").configVal("data");
	}

	private static BigInteger unsigned(final long value) {
		return new BigInteger(Long.toUnsignedString(value));
	}

	@Test
	void theUniqueStepIsTwoToTheSixtyFourthOverTheRatio() {
		assertEquals(0L, DataDedupeConfig.uniqueStep(1.0));
		assertEquals(Long.MIN_VALUE, DataDedupeConfig.uniqueStep(2.0));
		final var exact = BigInteger.ONE.shiftLeft(64).divide(BigInteger.valueOf(3));
		assertTrue(unsigned(DataDedupeConfig.uniqueStep(3.0)).subtract(exact).abs().compareTo(BigInteger.valueOf(2048)) < 0);
		final long just = DataDedupeConfig.uniqueStep(1.0000001);
		assertTrue(Long.compareUnsigned(just, Long.MIN_VALUE) > 0, "a step above 2^63 stays unsigned");
	}

	@Test
	void theRatioRangeIsOffOrOneToTenThousand() {
		DataDedupeConfig.validateRatio(0.0);
		DataDedupeConfig.validateRatio(1.0);
		DataDedupeConfig.validateRatio(10_000.0);
		for (final double bad : new double[]{0.5, -1.0, Double.NaN, Double.POSITIVE_INFINITY, 10_001.0
		}) {
			assertThrows(IllegalConfigurationException.class, () -> DataDedupeConfig.validateRatio(bad), "ratio " + bad);
		}
	}

	@Test
	void aUnitIsAPowerOfTwoFromFourKibToTheLayerSize() {
		DataDedupeConfig.validateUnit(4096, 4096);
		DataDedupeConfig.validateUnit(131_072, 1 << 20);
		assertThrows(IllegalConfigurationException.class, () -> DataDedupeConfig.validateUnit(2048, 1 << 20));
		assertThrows(IllegalConfigurationException.class, () -> DataDedupeConfig.validateUnit(3 * 4096, 1 << 20));
		assertThrows(IllegalConfigurationException.class, () -> DataDedupeConfig.validateUnit(8 << 20, 4 << 20));
		assertEquals(131_072, DataDedupeConfig.parseUnit("128KiB"));
		assertThrows(IllegalConfigurationException.class, () -> DataDedupeConfig.parseUnit("4KiB-8KiB"));
	}

	@Test
	void aPublicRefusalNamesTheSettingAndNotTheInput() {
		final var salt = assertThrows(
						IllegalConfigurationException.class, () -> DataDedupeConfig.parseSalt("0xSECRET-zz"));
		assertEquals(
						"item.data.dedupe.salt must be an unsigned 64-bit decimal or a 0x hex value",
						salt.publicMessage());
		final var unit = assertThrows(
						IllegalConfigurationException.class, () -> DataDedupeConfig.parseUnit("4KiB-SECRET"));
		assertEquals("item.data.dedupe.unit must be one size, not a range", unit.publicMessage());
		assertTrue(salt.getMessage().contains("0xSECRET-zz"), salt.getMessage());
	}

	@Test
	void aSaltIsAnUnsigned64BitDecimalOrHex() {
		assertEquals(-1L, DataDedupeConfig.parseSalt("0xffffffffffffffff"));
		assertEquals(-1L, DataDedupeConfig.parseSalt("18446744073709551615"));
		assertEquals(-1L, DataDedupeConfig.parseSalt(new BigInteger("18446744073709551615")));
		assertEquals(0L, DataDedupeConfig.parseSalt(0));
		assertEquals(0L, DataDedupeConfig.parseSalt(null));
		assertEquals(42L, DataDedupeConfig.parseSalt("0x2a"));
		assertEquals("0xffffffffffffffff", DataDedupeConfig.formatSalt(-1L));
		assertEquals("0x0000000000000001", DataDedupeConfig.formatSalt(1L));
		for (final Object bad : new Object[]{"-1", "18446744073709551616", "0xzz", new BigInteger("18446744073709551616"), -5
		}) {
			assertThrows(IllegalConfigurationException.class, () -> DataDedupeConfig.parseSalt(bad), "salt " + bad);
		}
	}

	@Test
	void settingsReadTheConfigurationAndAnUnsetRatioIsOff() {
		final var active = DataDedupeConfig.settings(itemData(3.0, "64KiB", "0x0123456789abcdef"));
		assertTrue(active.active());
		assertEquals(3.0, active.ratio());
		assertEquals(65_536, active.unitBytes());
		assertEquals(0x0123456789abcdefL, active.salt());
		assertFalse(DataDedupeConfig.settings(itemData(0.0, "128KiB", 0)).active());
		assertFalse(DataDedupeConfig.settings(null).active());
	}

	@Test
	void aStepSaltReceivedByAWorkerIsUsedAsItIsNotDerivedAgain() throws Exception {
		final long derived = DataDedupeConfig.stepSalt(0x1122334455667788L, "step-a", 3);
		final var settings = DataDedupeConfig.settings(itemData(3.0, "128KiB", DataDedupeConfig.formatSalt(derived)));
		assertEquals(derived, settings.salt());
		final var input = DataInput.instance(
						null, "7a42d9c483244167", new com.github.akurilov.commons.system.SizeInBytes(1 << 20), 16, true,
						0.0, true, settings.ratio(), settings.unitBytes(), settings.salt());
		assertEquals(derived, input.dedupeSalt());
	}

	@Test
	void collapsesOnlyAtTheZeroUncompressibleLevelAboveRatioOne() {
		assertTrue(DataDedupeConfig.collapsesRing(3.0, 99.97559));
		assertFalse(DataDedupeConfig.collapsesRing(3.0, 99.97558));
		assertFalse(DataDedupeConfig.collapsesRing(1.0, 100.0));
		assertTrue(DataDedupeConfig.collapsesRing(2.0, 100.0));
	}

	@Test
	void aStepSaltIsDeterministicAndDiffersByStepAndSequence() {
		final long run = 0x1122334455667788L;
		final long first = DataDedupeConfig.stepSalt(run, "step-a", 0);
		assertEquals(first, DataDedupeConfig.stepSalt(run, "step-a", 0));
		assertNotEquals(first, DataDedupeConfig.stepSalt(run, "step-a", 1));
		assertNotEquals(first, DataDedupeConfig.stepSalt(run, "step-b", 0));
		assertNotEquals(first, DataDedupeConfig.stepSalt(run + 1, "step-a", 0));
		assertNotEquals(0L, DataDedupeConfig.drawRunSalt());
	}
}

package com.dell.spt.base.data;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.util.BinarySizeFormat;
import com.github.akurilov.confuse.Config;
import java.math.BigInteger;
import java.security.SecureRandom;

/**
 * The {@code item.data.dedupe} settings of the target dedupe ratio data shape, and the arithmetic of
 * its block selection and salt.
 */
public final class DataDedupeConfig {

	public static final double MAX_RATIO = 10_000.0;
	public static final int MIN_UNIT_BYTES = 4096;
	public static final int DEFAULT_UNIT_BYTES = 128 * 1024;

	private static final double TWO_POW_63 = 0x1p63;
	private static final double TWO_POW_64 = 0x1p64;
	private static final long FNV64_OFFSET_BASIS = 0xcbf29ce484222325L;
	private static final long FNV64_PRIME = 0x100000001b3L;
	private static final SecureRandom RANDOM = new SecureRandom();

	/** The dedupe settings of one item data configuration. A ratio of 0 is off. */
	public record Settings(double ratio, int unitBytes, long salt) {

		public static final Settings OFF = new Settings(0.0, DEFAULT_UNIT_BYTES, 0L);

		public boolean active() {
			return ratio > 0.0;
		}
	}

	private DataDedupeConfig() {}

	private static final String UNIT_PUBLIC = "item.data.dedupe.unit must be a power of two from 4KiB to item.data.input.layer.size";
	private static final String SALT_PUBLIC = "item.data.dedupe.salt must be an unsigned 64-bit decimal or a 0x hex value";

	public static void validateRatio(final double ratio) {
		if (ratio == 0.0) {
			return;
		}
		if (Double.isNaN(ratio) || Double.isInfinite(ratio) || ratio < 1.0 || ratio > MAX_RATIO) {
			throw IllegalConfigurationException.publicFailure(
							"item.data.dedupe.ratio must be 0 (off) or a number from 1 to " + (long) MAX_RATIO + ", got: " + ratio);
		}
	}

	/** Checks a unit that has been parsed as one size against the layer size it must divide. */
	public static void validateUnit(final long unitBytes, final long layerSizeBytes) {
		if (unitBytes < MIN_UNIT_BYTES || (unitBytes & (unitBytes - 1)) != 0 || unitBytes > layerSizeBytes) {
			throw IllegalConfigurationException.publicFailure(
							UNIT_PUBLIC + " (" + layerSizeBytes + " bytes), got: " + unitBytes);
		}
	}

	/** The {@code item.data} section of a configuration, or {@code null} when it has none. */
	public static Config itemDataConfig(final Config config) {
		final Config item = config == null ? null : config.configVal("item");
		return item == null ? null : item.configVal("data");
	}

	/**
	 * The salt the configuration sets explicitly, or 0 when it sets none. Its ratio is not checked, so a
	 * context whose own ratio is off still reports the salt it carries.
	 */
	public static long explicitSalt(final Config itemDataConfig) {
		final Config dedupe = itemDataConfig == null ? null : itemDataConfig.configVal("dedupe");
		return dedupe == null ? 0L : parseSalt(dedupe.val("salt"));
	}

	/**
	 * The settings of an item data configuration. A configuration without a {@code dedupe} section,
	 * as a hand-built one may lack, gives {@link Settings#OFF}.
	 */
	public static Settings settings(final Config itemDataConfig) {
		final Config dedupe = itemDataConfig == null ? null : itemDataConfig.configVal("dedupe");
		if (dedupe == null) {
			return Settings.OFF;
		}
		final var ratioRaw = dedupe.val("ratio");
		final double ratio = ratioRaw == null ? 0.0 : ((Number) ratioRaw).doubleValue();
		if (ratio == 0.0) {
			return Settings.OFF;
		}
		validateRatio(ratio);
		final var unitRaw = dedupe.val("unit");
		return new Settings(ratio, parseUnit(unitRaw == null ? null : unitRaw.toString()), parseSalt(dedupe.val("salt")));
	}

	/** One fixed size, a power of two, not checked against any layer size. */
	public static int parseUnit(final String value) {
		if (value == null) {
			return DEFAULT_UNIT_BYTES;
		}
		final long bytes;
		try {
			bytes = BinarySizeFormat.parseFixedSize(value);
		} catch (final RuntimeException e) {
			throw IllegalConfigurationException.publicFailure(
							"item.data.dedupe.unit must be one size, not a range, got: " + value,
							"item.data.dedupe.unit must be one size, not a range", e);
		}
		if (bytes > Integer.MAX_VALUE) {
			throw IllegalConfigurationException.publicFailure(
							UNIT_PUBLIC + ", got: " + value, UNIT_PUBLIC, null);
		}
		return (int) bytes;
	}

	/**
	 * An unsigned 64-bit salt: a decimal up to 2^64 - 1, or a {@code 0x} hex string. Unset ({@code null}
	 * or 0) gives 0.
	 */
	public static long parseSalt(final Object raw) {
		if (raw == null) {
			return 0L;
		}
		final String logMessage = SALT_PUBLIC + ", got: " + raw;
		if (raw instanceof BigInteger big) {
			if (big.signum() < 0 || big.bitLength() > Long.SIZE) {
				throw IllegalConfigurationException.publicFailure(logMessage, SALT_PUBLIC, null);
			}
			return big.longValue();
		}
		if (raw instanceof Integer || raw instanceof Long) {
			final long value = ((Number) raw).longValue();
			if (value < 0) {
				throw IllegalConfigurationException.publicFailure(logMessage, SALT_PUBLIC, null);
			}
			return value;
		}
		if (raw instanceof String text) {
			try {
				if (text.startsWith("0x") || text.startsWith("0X")) {
					return Long.parseUnsignedLong(text.substring(2), 16);
				}
				return Long.parseUnsignedLong(text);
			} catch (final NumberFormatException e) {
				throw IllegalConfigurationException.publicFailure(logMessage, SALT_PUBLIC, e);
			}
		}
		throw IllegalConfigurationException.publicFailure(logMessage, SALT_PUBLIC, null);
	}

	/**
	 * Whether the ring of a compressibility level is all zeros at a ratio above 1, so that zero-detecting
	 * arrays strip the duplicate blocks. {@link DataInput#generateData} truncates the uncompressible part of
	 * each 4 KiB chunk to nothing at this level.
	 */
	public static boolean collapsesRing(final double ratio, final double compressibility) {
		return ratio > 1.0 && (int) (4096 * (1.0 - compressibility / 100.0)) == 0;
	}

	/** The salt as the step configuration records it: 0x followed by 16 hex digits. */
	public static String formatSalt(final long salt) {
		return String.format("0x%016x", salt);
	}

	/** A salt for a run that has none: random and never 0, which means unset. */
	public static long drawRunSalt() {
		long salt;
		do {
			salt = RANDOM.nextLong();
		} while (salt == 0L);
		return salt;
	}

	/**
	 * The salt of one step of a run, from the run salt and the step's sequence number among the run's ratio steps. The
	 * step id is not an input, because it carries the run's start time: the same run salt then gives the same step
	 * salts in another run that starts its ratio steps in the same order.
	 */
	public static long stepSalt(final long runSalt, final long stepSeq) {
		return splitmix64(runSalt ^ fnv1a64("#" + stepSeq));
	}

	/**
	 * The step of the unique-block selection for {@code ratio}: round(2^64 / ratio) as an unsigned
	 * 64-bit value, with no signed saturation. Zero means every block is unique, which is ratio 1.
	 */
	public static long uniqueStep(final double ratio) {
		if (ratio <= 1.0) {
			return 0L;
		}
		final double step = Math.rint(TWO_POW_64 / ratio);
		return step >= TWO_POW_63 ? (long) (step - TWO_POW_63) + Long.MIN_VALUE : (long) step;
	}

	public static long splitmix64(final long value) {
		var z = value;
		z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
		z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
		return z ^ (z >>> 31);
	}

	public static long fnv1a64(final String value) {
		long hash = FNV64_OFFSET_BASIS;
		for (final byte b : value.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
			hash ^= b & 0xFFL;
			hash *= FNV64_PRIME;
		}
		return hash;
	}
}

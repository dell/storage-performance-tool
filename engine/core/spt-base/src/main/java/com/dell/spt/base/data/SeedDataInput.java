package com.dell.spt.base.data;

import static com.dell.spt.base.data.DataInput.generateData;
import static java.nio.ByteBuffer.allocate;
import static java.nio.ByteBuffer.allocateDirect;

/**
 Created by kurila on 23.07.14. A uniform data input for producing uniform data items. Implemented
 as finite buffer of pseudo random bytes.
 */
public final class SeedDataInput
				extends CachedDataInput {

	private final double compressibility;
	private final boolean dedupable;
	private final int dedupeMode;
	private final double dedupeRatio;
	private final int dedupeUnit;
	private final long dedupeSalt;
	private final long dedupeUniqueStep;
	private final int dedupePoolSlots;

	public SeedDataInput() {
		super();
		this.compressibility = 0.0;
		this.dedupable = true;
		this.dedupeMode = DEDUPE_MODE_RING;
		this.dedupeRatio = 0.0;
		this.dedupeUnit = DataDedupeConfig.DEFAULT_UNIT_BYTES;
		this.dedupeSalt = 0L;
		this.dedupeUniqueStep = 0L;
		this.dedupePoolSlots = 0;
	}

	public SeedDataInput(final long seed, final int size, final int cacheLimit, final boolean isInHeapMem) {
		this(seed, size, cacheLimit, isInHeapMem, 0.0, true);
	}

	public SeedDataInput(
					final long seed, final int size, final int cacheLimit, final boolean isInHeapMem,
					final double compressibility) {
		this(seed, size, cacheLimit, isInHeapMem, compressibility, true);
	}

	public SeedDataInput(
					final long seed, final int size, final int cacheLimit, final boolean isInHeapMem,
					final double compressibility, final boolean dedupable) {
		this(seed, size, cacheLimit, isInHeapMem, compressibility, dedupable,
						0.0, DataDedupeConfig.DEFAULT_UNIT_BYTES, 0L);
	}

	/** With a positive {@code dedupeRatio} the target ratio shape is used, and {@code dedupable} does not apply. */
	public SeedDataInput(
					final long seed, final int size, final int cacheLimit, final boolean isInHeapMem,
					final double compressibility, final boolean dedupable,
					final double dedupeRatio, final int dedupeUnit, final long dedupeSalt) {
		super(isInHeapMem ? allocate(size) : allocateDirect(size), cacheLimit, isInHeapMem);
		this.compressibility = compressibility;
		if (dedupeRatio > 0.0) {
			this.dedupable = false;
			this.dedupeMode = DEDUPE_MODE_TARGET_RATIO;
			this.dedupeRatio = dedupeRatio;
			this.dedupeUnit = dedupeUnit;
			this.dedupeSalt = dedupeSalt;
			this.dedupeUniqueStep = DataDedupeConfig.uniqueStep(dedupeRatio);
			this.dedupePoolSlots = size / dedupeUnit;
		} else {
			this.dedupable = dedupable;
			this.dedupeMode = dedupable ? DEDUPE_MODE_RING : DEDUPE_MODE_STAMP_ALL;
			this.dedupeRatio = 0.0;
			this.dedupeUnit = dedupeUnit;
			this.dedupeSalt = 0L;
			this.dedupeUniqueStep = 0L;
			this.dedupePoolSlots = 0;
		}
		generateData(inputBuff, seed, compressibility);
	}

	public SeedDataInput(final SeedDataInput other) {
		super(other);
		this.compressibility = other.compressibility;
		this.dedupable = other.dedupable;
		this.dedupeMode = other.dedupeMode;
		this.dedupeRatio = other.dedupeRatio;
		this.dedupeUnit = other.dedupeUnit;
		this.dedupeSalt = other.dedupeSalt;
		this.dedupeUniqueStep = other.dedupeUniqueStep;
		this.dedupePoolSlots = other.dedupePoolSlots;
	}

	@Override
	public boolean isDedupable() {
		return dedupable;
	}

	@Override
	public int dedupeMode() {
		return dedupeMode;
	}

	@Override
	public double dedupeRatio() {
		return dedupeRatio;
	}

	@Override
	public int dedupeUnit() {
		return dedupeUnit;
	}

	@Override
	public long dedupeSalt() {
		return dedupeSalt;
	}

	@Override
	public long dedupeUniqueStep() {
		return dedupeUniqueStep;
	}

	@Override
	public int dedupePoolSlots() {
		return dedupePoolSlots;
	}

	@Override
	protected double getCompressibility() {
		return compressibility;
	}
}

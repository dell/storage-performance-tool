package com.dell.spt.storage.driver.coop.netty.data;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItemImpl;
import com.github.akurilov.commons.system.SizeInBytes;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.List;

class DataItemFileRegionTest {

	@Test
	void partialWritesFollowFileRegionProgressContract() throws Exception {
		try (final var dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("64KB"), 1, false)) {
			final var dataItem = new DataItemImpl("item", 0, 26);
			dataItem.dataInput(dataInput);
			dataItem.position(3);
			final var region = new DataItemFileRegion(dataItem);
			final var target = new LimitedWritableByteChannel(5);
			final var transferResults = new ArrayList<Long>();
			final var transferredProgress = new ArrayList<Long>();
			final var regionPositions = new ArrayList<Long>();

			try {
				final long initialPosition = region.position();
				while (target.totalBytesWritten() < region.count()) {
					final long actualProgress = target.totalBytesWritten();
					transferResults.add(region.transferTo(target, actualProgress));
					transferredProgress.add(region.transferred());
					regionPositions.add(region.position());
				}
				final long resultAfterCompletion = region.transferTo(target, target.totalBytesWritten());

				assertAll(
								() -> assertEquals(3, initialPosition),
								() -> assertEquals(23, region.count()),
								() -> assertEquals(region.count(), target.totalBytesWritten()),
								() -> assertEquals(region.count(), region.transferred()),
								() -> assertIterableEquals(target.bytesWrittenPerCall(), transferResults),
								() -> assertIterableEquals(target.cumulativeBytesWritten(), transferredProgress),
								() -> assertTrue(regionPositions.stream().allMatch(position -> position == initialPosition)),
								() -> assertTrue(transferredProgress.stream().allMatch(progress -> progress <= region.count())),
								() -> assertEquals(0, resultAfterCompletion));
			} finally {
				region.release();
				target.close();
			}
		}
	}

	@Test
	void shapedRegionBytesEqualRootReadAtEverySliceOffset() throws Exception {
		final long rootSize = 8L * 1024 * 1024;
		final long sliceSize = 1024L * 1024;
		for (final double ratio : new double[]{1.0, 2.5, 3.0
		}) {
			try (final var dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("1MB"), 1, false, 50.0, true,
							ratio, 128 * 1024, 0x2b7e1516L)) {
				final var root = new DataItemImpl("item", 0, rootSize);
				root.dataInput(dataInput);
				for (final long from : new long[]{0L, 5L * 1024 * 1024, 5_500_000L
				}) {
					root.position(from);
					final var expected = new byte[(int) sliceSize];
					final var expectedBuf = ByteBuffer.wrap(expected);
					while (expectedBuf.hasRemaining()) {
						root.read(expectedBuf);
					}
					final var region = new DataItemFileRegion(root.slice(from, sliceSize));
					final var target = new CollectingWritableByteChannel();
					try {
						while (target.written() < region.count()) {
							region.transferTo(target, target.written());
						}
					} finally {
						region.release();
					}
					assertArrayEquals(expected, target.bytes(), () -> "ratio " + ratio + " offset " + from);
				}
			}
		}
	}

	@Test
	void shapedRegionBytesEqualRootReadWithPartialWrites() throws Exception {
		final long rootSize = 8L * 1024 * 1024;
		final long sliceSize = 1024L * 1024;
		for (final int maxBytesPerWrite : new int[]{1, 7, 8, 9, 16, 4096, 5000
		}) {
			try (final var dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("1MB"), 1, false, 50.0, true,
							3.0, 128 * 1024, 0x2b7e1516L)) {
				final var root = new DataItemImpl("item", 0, rootSize);
				root.dataInput(dataInput);
				for (final long from : new long[]{0L, 5L * 1024 * 1024, 5_500_000L
				}) {
					root.position(from);
					final var expected = new byte[(int) sliceSize];
					final var expectedBuf = ByteBuffer.wrap(expected);
					while (expectedBuf.hasRemaining()) {
						root.read(expectedBuf);
					}
					final var region = new DataItemFileRegion(root.slice(from, sliceSize));
					final var target = new CollectingLimitedWritableByteChannel(maxBytesPerWrite);
					try {
						while (target.written() < region.count()) {
							region.transferTo(target, target.written());
						}
					} finally {
						region.release();
					}
					assertArrayEquals(expected, target.bytes(),
									() -> "max " + maxBytesPerWrite + " offset " + from);
				}
			}
		}
	}

	@Test
	void shapedWholeRootRegionBytesEqualRootRead() throws Exception {
		final long rootSize = 8L * 1024 * 1024;
		for (final double ratio : new double[]{1.0, 2.5, 3.0
		}) {
			try (final var dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("1MB"), 1, false, 50.0, true,
							ratio, 128 * 1024, 0x2b7e1516L)) {
				final var root = new DataItemImpl("item", 0, rootSize);
				root.dataInput(dataInput);
				final var expected = new byte[(int) rootSize];
				final var expectedBuf = ByteBuffer.wrap(expected);
				while (expectedBuf.hasRemaining()) {
					root.read(expectedBuf);
				}
				root.position(0);
				final var region = new DataItemFileRegion(root);
				final var target = new CollectingLimitedWritableByteChannel(7);
				try {
					while (target.written() < region.count()) {
						region.transferTo(target, target.written());
					}
				} finally {
					region.release();
				}
				assertArrayEquals(expected, target.bytes(), () -> "ratio " + ratio + " whole root");
			}
		}
	}

	private static final class CollectingLimitedWritableByteChannel implements WritableByteChannel {
		private final int maxBytesPerWrite;
		private final ByteArrayOutputStream out = new ByteArrayOutputStream();
		private boolean open = true;

		private CollectingLimitedWritableByteChannel(final int maxBytesPerWrite) {
			this.maxBytesPerWrite = maxBytesPerWrite;
		}

		@Override
		public int write(final ByteBuffer source) {
			final int n = Math.min(maxBytesPerWrite, source.remaining());
			final var chunk = new byte[n];
			source.get(chunk);
			out.write(chunk, 0, n);
			return n;
		}

		private long written() {
			return out.size();
		}

		private byte[] bytes() {
			return out.toByteArray();
		}

		@Override
		public boolean isOpen() {
			return open;
		}

		@Override
		public void close() {
			open = false;
		}
	}

	private static final class CollectingWritableByteChannel implements WritableByteChannel {
		private final ByteArrayOutputStream out = new ByteArrayOutputStream();
		private boolean open = true;

		@Override
		public int write(final ByteBuffer source) {
			final int n = source.remaining();
			final var chunk = new byte[n];
			source.get(chunk);
			out.write(chunk, 0, n);
			return n;
		}

		private long written() {
			return out.size();
		}

		private byte[] bytes() {
			return out.toByteArray();
		}

		@Override
		public boolean isOpen() {
			return open;
		}

		@Override
		public void close() {
			open = false;
		}
	}

	private static final class LimitedWritableByteChannel implements WritableByteChannel {
		private final int maxBytesPerWrite;
		private final List<Long> bytesWrittenPerCall = new ArrayList<>();
		private final List<Long> cumulativeBytesWritten = new ArrayList<>();
		private long totalBytesWritten;
		private boolean open = true;

		private LimitedWritableByteChannel(final int maxBytesPerWrite) {
			this.maxBytesPerWrite = maxBytesPerWrite;
		}

		@Override
		public int write(final ByteBuffer source) {
			final int bytesWritten = Math.min(maxBytesPerWrite, source.remaining());
			source.position(source.position() + bytesWritten);
			totalBytesWritten += bytesWritten;
			bytesWrittenPerCall.add((long) bytesWritten);
			cumulativeBytesWritten.add(totalBytesWritten);
			return bytesWritten;
		}

		private List<Long> bytesWrittenPerCall() {
			return bytesWrittenPerCall;
		}

		private List<Long> cumulativeBytesWritten() {
			return cumulativeBytesWritten;
		}

		private long totalBytesWritten() {
			return totalBytesWritten;
		}

		@Override
		public boolean isOpen() {
			return open;
		}

		@Override
		public void close() {
			open = false;
		}
	}
}

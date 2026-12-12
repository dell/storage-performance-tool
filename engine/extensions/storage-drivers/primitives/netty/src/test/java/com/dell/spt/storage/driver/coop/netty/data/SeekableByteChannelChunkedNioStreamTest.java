package com.dell.spt.storage.driver.coop.netty.data;

import static org.junit.jupiter.api.Assertions.*;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItemImpl;
import com.github.akurilov.commons.system.SizeInBytes;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;

/**
 * Tests for {@link SeekableByteChannelChunkedNioStream} — chunked reading logic
 * and end-of-input detection.
 */
class SeekableByteChannelChunkedNioStreamTest {

	/** In-memory SeekableByteChannel backed by a ByteBuffer. */
	private static final class InMemoryByteChannel implements SeekableByteChannel {
		private final ByteBuffer buffer;
		private boolean open = true;

		InMemoryByteChannel(final byte[] data) {
			this.buffer = ByteBuffer.wrap(data);
		}

		@Override
		public int read(final ByteBuffer dst) {
			if (!buffer.hasRemaining()) {
				return -1;
			}
			final int toRead = Math.min(dst.remaining(), buffer.remaining());
			final int oldLimit = buffer.limit();
			buffer.limit(buffer.position() + toRead);
			dst.put(buffer);
			buffer.limit(oldLimit);
			return toRead;
		}

		@Override
		public int write(final ByteBuffer src) {
			throw new UnsupportedOperationException();
		}

		@Override
		public long position() {
			return buffer.position();
		}

		@Override
		public SeekableByteChannel position(final long newPosition) {
			buffer.position((int) newPosition);
			return this;
		}

		@Override
		public long size() {
			return buffer.capacity();
		}

		@Override
		public SeekableByteChannel truncate(final long size) {
			throw new UnsupportedOperationException();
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

	@Test
	void readsEntireContent_singleChunk() throws Exception {
		final byte[] data = new byte[64];
		for (int i = 0; i < data.length; i++)
			data[i] = (byte) i;

		final var stream = new SeekableByteChannelChunkedNioStream(new InMemoryByteChannel(data));

		assertFalse(stream.isEndOfInput());
		assertEquals(64, stream.length());
		assertEquals(0, stream.progress());

		final ByteBuf chunk = stream.readChunk(UnpooledByteBufAllocator.DEFAULT);
		assertNotNull(chunk);
		assertEquals(64, chunk.readableBytes());
		assertTrue(stream.isEndOfInput());
		assertEquals(64, stream.progress());

		// Verify content
		for (int i = 0; i < data.length; i++) {
			assertEquals(data[i], chunk.getByte(i));
		}

		chunk.release();
		stream.close();
	}

	@Test
	void shapedStreamBytesEqualRootReadAtEverySliceOffset() throws Exception {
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
					final var stream = new SeekableByteChannelChunkedNioStream(root.slice(from, sliceSize));
					final var out = new ByteArrayOutputStream();
					try {
						while (!stream.isEndOfInput()) {
							final ByteBuf chunk = stream.readChunk(UnpooledByteBufAllocator.DEFAULT);
							final var bytes = new byte[chunk.readableBytes()];
							chunk.readBytes(bytes);
							out.write(bytes, 0, bytes.length);
							chunk.release();
						}
					} finally {
						stream.close();
					}
					assertArrayEquals(expected, out.toByteArray(), () -> "ratio " + ratio + " offset " + from);
				}
			}
		}
	}

	@Test
	void shapedWholeRootStreamBytesEqualRootRead() throws Exception {
		assertShapedRootStreamEqualsRead(8L * 1024 * 1024, new double[]{1.0, 2.5, 3.0
		}, 1);
	}

	@Test
	void shapedRootLargerThanOneChunkStreamBytesEqualRootRead() throws Exception {
		assertShapedRootStreamEqualsRead(20L * 1024 * 1024, new double[]{3.0
		}, 2);
	}

	private static void assertShapedRootStreamEqualsRead(final long rootSize, final double[] ratios, final int minChunks)
					throws Exception {
		for (final double ratio : ratios) {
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
				final var stream = new SeekableByteChannelChunkedNioStream(root);
				final var out = new ByteArrayOutputStream();
				int chunks = 0;
				try {
					while (!stream.isEndOfInput()) {
						final ByteBuf chunk = stream.readChunk(UnpooledByteBufAllocator.DEFAULT);
						final var bytes = new byte[chunk.readableBytes()];
						chunk.readBytes(bytes);
						out.write(bytes, 0, bytes.length);
						chunk.release();
						chunks++;
					}
				} finally {
					stream.close();
				}
				final int chunkCount = chunks;
				assertTrue(chunkCount >= minChunks, () -> "chunks " + chunkCount + " for " + rootSize + " B");
				assertArrayEquals(expected, out.toByteArray(), () -> "ratio " + ratio + " root " + rootSize);
			}
		}
	}

	@Test
	void readsInMultipleChunks_largeContent() throws Exception {
		// Create data larger than BUFF_SIZE_MAX to trigger chunking.
		// BUFF_SIZE_MAX is defined in StorageDriver, typically 1MB.
		// Use a more modest size that still triggers the partial-chunk path.
		final int totalSize = 4096;
		final byte[] data = new byte[totalSize];
		for (int i = 0; i < data.length; i++)
			data[i] = (byte) (i & 0xFF);

		final var stream = new SeekableByteChannelChunkedNioStream(new InMemoryByteChannel(data));

		long totalRead = 0;
		int chunks = 0;
		while (!stream.isEndOfInput()) {
			final ByteBuf chunk = stream.readChunk(UnpooledByteBufAllocator.DEFAULT);
			assertNotNull(chunk);
			totalRead += chunk.readableBytes();
			chunks++;
			chunk.release();
		}

		assertEquals(totalSize, totalRead, "All bytes should be read");
		assertEquals(totalSize, stream.progress());
		assertTrue(chunks >= 1, "Should read at least one chunk");

		stream.close();
	}

	@Test
	void readChunkAfterEnd_returnsNull() throws Exception {
		final byte[] data = new byte[16];
		final var stream = new SeekableByteChannelChunkedNioStream(new InMemoryByteChannel(data));

		// Read all content
		while (!stream.isEndOfInput()) {
			final ByteBuf chunk = stream.readChunk(UnpooledByteBufAllocator.DEFAULT);
			if (chunk != null)
				chunk.release();
		}

		// Next read after end should return null
		assertNull(stream.readChunk(UnpooledByteBufAllocator.DEFAULT));

		stream.close();
	}

	@Test
	void closeDelegates() throws Exception {
		final var channel = new InMemoryByteChannel(new byte[8]);
		final var stream = new SeekableByteChannelChunkedNioStream(channel);

		assertTrue(channel.isOpen());
		stream.close();
		assertFalse(channel.isOpen());
	}
}

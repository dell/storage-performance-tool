package com.dell.spt.base.item;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.io.AsyncChannel;
import com.github.akurilov.commons.system.SizeInBytes;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.AsynchronousChannel;
import java.nio.channels.CompletionHandler;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.Deflater;
import org.junit.jupiter.api.Test;

/**
 * The target ratio shape: every emission path holds the same bytes at any piece size and any slice,
 * and the block decisions meet the ratio at each object, grain and aggregate level.
 */
class DataItemImplTargetRatioTest {

	private static final String SEED = "7a42d9c483244167";
	private static final long SALT = 0x0123456789abcdefL;
	private static final int UNIT = 128 * 1024;
	private static final int LAYER = 1 << 20;
	private static final long SALT_B = 0x0fedcba987654321L;
	private static final double[] RATIOS = {1.0, 1.5, 2.0, 2.5, 3.0, 5.0
	};
	private static final int[] PIECES = {1, 5, 15, 16, 17, 4095, 4097, 131073
	};

	private static final long FNV64_OFFSET_BASIS = 0xcbf29ce484222325L;
	private static final long FNV64_PRIME = 0x100000001b3L;

	private static long fnv1a64(final String value) {
		long hash = FNV64_OFFSET_BASIS;
		for (final byte b : value.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
			hash ^= b & 0xFFL;
			hash *= FNV64_PRIME;
		}
		return hash;
	}

	static DataInput input(final double ratio, final double compressibility) throws IOException {
		return DataInput.instance(null, SEED, new SizeInBytes(LAYER), 16, true, compressibility, true, ratio, UNIT, SALT);
	}

	static DataItemImpl item(final DataInput input, final String name, final long offset, final long size, final int layerNum) {
		final DataItemImpl item = new DataItemImpl(name, offset, size, layerNum);
		item.dataInput(input);
		return item;
	}

	static byte[] readAll(final DataItemImpl item, final int piece) {
		final ByteArrayOutputStream out = new ByteArrayOutputStream();
		final ByteBuffer dst = ByteBuffer.allocate(piece);
		while (item.position() < item.size()) {
			dst.clear();
			dst.limit((int) Math.min(piece, item.size() - item.position()));
			final int n = item.read(dst);
			if (n <= 0) {
				fail("no progress at position " + item.position());
			}
			out.write(dst.array(), 0, n);
		}
		return out.toByteArray();
	}

	static byte[] writeToSocketCapped(final DataItemImpl item, final int maxPerCall) throws IOException {
		final ByteArrayOutputStream out = new ByteArrayOutputStream();
		final WritableByteChannel channel = new WritableByteChannel() {
			@Override
			public int write(final ByteBuffer src) {
				final int n = Math.min(maxPerCall, src.remaining());
				final byte[] tmp = new byte[n];
				src.get(tmp);
				out.write(tmp, 0, n);
				return n;
			}

			@Override
			public boolean isOpen() {
				return true;
			}

			@Override
			public void close() {}
		};
		while (item.position() < item.size()) {
			if (item.writeToSocketChannel(channel, item.size() - item.position()) <= 0) {
				fail("no progress at position " + item.position());
			}
		}
		return out.toByteArray();
	}

	static byte[] writeToFile(final DataItemImpl item) throws IOException {
		final Path tmp = Files.createTempFile("dataitemimpl-target-ratio", ".bin");
		try (final FileChannel fc = FileChannel.open(tmp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
			while (item.position() < item.size()) {
				if (item.writeToFileChannel(fc, item.size() - item.position()) <= 0) {
					fail("no progress at position " + item.position());
				}
			}
		}
		final byte[] res = Files.readAllBytes(tmp);
		Files.delete(tmp);
		return res;
	}

	static byte[] writeToAsyncCapped(final DataItemImpl item, final int maxPerCall) {
		final CopyingAsyncChannel channel = new CopyingAsyncChannel(maxPerCall);
		final CompletionHandler<Integer, Object> advance = new CompletionHandler<>() {
			@Override
			public void completed(final Integer result, final Object attachment) {
				if (result <= 0) {
					fail("no progress at position " + item.position());
				}
				item.position(item.position() + result);
			}

			@Override
			public void failed(final Throwable exc, final Object attachment) {
				fail(exc);
			}
		};
		while (item.position() < item.size()) {
			item.writeToAsyncChannel(channel, item.position(), item.size() - item.position(), null, advance);
		}
		return channel.copied();
	}

	private static final class CopyingAsyncChannel implements AsyncChannel {

		private final int maxPerCall;
		private final ByteArrayOutputStream out = new ByteArrayOutputStream();

		private CopyingAsyncChannel(final int maxPerCall) {
			this.maxPerCall = maxPerCall;
		}

		private byte[] copied() {
			return out.toByteArray();
		}

		@Override
		public boolean isFileChannel() {
			return false;
		}

		@Override
		public AsynchronousChannel wrapped() {
			return this;
		}

		@Override
		public <A> void read(
						final ByteBuffer dst, final long position, final A attach, final CompletionHandler<Integer, ? super A> handler) {
			throw new UnsupportedOperationException("read not used in this test");
		}

		@Override
		public <A> void write(
						final ByteBuffer src, final long position, final A attach, final CompletionHandler<Integer, ? super A> handler) {
			final int n = Math.min(maxPerCall, src.remaining());
			final byte[] tmp = new byte[n];
			src.get(tmp);
			out.write(tmp, 0, n);
			handler.completed(n, attach);
		}

		@Override
		public boolean isOpen() {
			return true;
		}

		@Override
		public void close() {}
	}

	/**
	 * Whether each block of the whole item is unique, by the selection the emitters use. The item must start at
	 * position 0, so its blocks are the object's blocks.
	 */
	static List<Boolean> blockKinds(final DataInput input, final DataItemImpl item) {
		final long stepU64 = input.dedupeUniqueStep();
		final long phase = DataItemImpl.uniquePhase(item.objectId());
		final List<Boolean> kinds = new ArrayList<>();
		for (long blockStart = 0; blockStart < item.size(); blockStart += UNIT) {
			kinds.add(DataItemImpl.isUniqueBlock(blockStart / UNIT, stepU64, phase));
		}
		return kinds;
	}

	/**
	 * Asserts the item crosses the 64 KiB staging boundary (size above two units) and that its blocks hold a
	 * unique block and a duplicate block, so both emission routes and a transition between them are covered.
	 */
	static void assertBlockMix(final DataInput input, final DataItemImpl item, final double ratio) {
		assertTrue(item.size() > 2L * UNIT, "size " + item.size() + " does not cross the staging boundary");
		final List<Boolean> kinds = blockKinds(input, item);
		if (ratio == 1.0) {
			assertTrue(kinds.stream().allMatch(kind -> kind), "ratio 1 has only unique blocks: " + kinds);
			return;
		}
		assertTrue(kinds.contains(true) && kinds.contains(false), "ratio " + ratio + " blocks " + kinds);
	}

	/** The size of the identity objects: three blocks, the last one partial, above the staging boundary. */
	private static final int IDENTITY_SIZE = 2 * UNIT + 12_388;

	/**
	 * The first name, from {@code prefix}, whose item mixes unique and duplicate blocks at this ratio, so the
	 * identity checks at every ratio cover both kinds. A ratio of 1 has only unique blocks, so any name serves.
	 */
	static String mixedName(final DataInput input, final String prefix, final long offset, final long size, final double ratio) {
		for (var k = 0;; k++) {
			final var name = prefix + k;
			final var kinds = blockKinds(input, item(input, name, offset, size, 0));
			if (ratio == 1.0 || (kinds.contains(true) && kinds.contains(false))) {
				return name;
			}
		}
	}

	@Test
	void everyEmissionPathHoldsTheSameBytesAtAnyPieceSize() throws Exception {
		final int size = IDENTITY_SIZE;
		for (final double ratio : RATIOS) {
			final var input = input(ratio, 0.0);
			final var name = mixedName(input, "identity-object-", 5_500_000L, size, ratio);
			assertBlockMix(input, item(input, name, 5_500_000L, size, 0), ratio);
			// The full piece and cap sweeps run at one ratio; the others check each path at a representative size.
			final boolean sweep = ratio == 3.0;
			final int[] pieces = sweep ? PIECES : new int[]{4097, 131073
			};
			final int[] caps = sweep ? new int[]{1, 15, 4097
			} : new int[]{4097
			};
			final byte[] expected = readAll(item(input, name, 5_500_000L, size, 0), size);
			for (final int piece : pieces) {
				assertArrayEquals(expected, readAll(item(input, name, 5_500_000L, size, 0), piece),
								"read, ratio=" + ratio + ", piece=" + piece);
			}
			for (final int cap : caps) {
				assertArrayEquals(expected, writeToSocketCapped(item(input, name, 5_500_000L, size, 0), cap),
								"socket, ratio=" + ratio + ", cap=" + cap);
				assertArrayEquals(expected, writeToAsyncCapped(item(input, name, 5_500_000L, size, 0), cap),
								"async, ratio=" + ratio + ", cap=" + cap);
			}
			assertArrayEquals(expected, writeToFile(item(input, name, 5_500_000L, size, 0)), "file, ratio=" + ratio);
		}
	}

	@Test
	void aSliceHoldsTheBytesOfTheWholeObjectAtItsOffset() throws Exception {
		final int size = 1 << 20;
		final var input = input(3.0, 0.0);
		final byte[] whole = readAll(item(input, "slice-object", 0L, size, 0), 65_536);
		for (final long from : new long[]{0L, 5_000L, 300_000L, 3 * 4096L
		}) {
			final long part = 300_000L;
			final var whole0 = item(input, "slice-object", 0L, size, 0);
			final var slice = whole0.slice(from, Math.min(part, size - from));
			final byte[] expected = java.util.Arrays.copyOfRange(whole, (int) from, (int) (from + slice.size()));
			assertArrayEquals(expected, readAll(slice, 4097), "slice from " + from);
			assertArrayEquals(expected, writeToSocketCapped(whole0.slice(from, Math.min(part, size - from)), 4097),
							"socket slice from " + from);
			assertArrayEquals(expected, writeToFile(whole0.slice(from, Math.min(part, size - from))),
							"file slice from " + from);
			final long inner = 5L;
			final var nested = slice.slice(inner, slice.size() - inner);
			assertArrayEquals(java.util.Arrays.copyOfRange(expected, (int) inner, (int) slice.size()), readAll(nested, 15),
							"slice of slice from " + from);
			assertArrayEquals(java.util.Arrays.copyOfRange(expected, (int) inner, (int) slice.size()),
							writeToFile(slice.slice(inner, slice.size() - inner)), "file slice of slice from " + from);
		}
	}

	@Test
	void aLittleEndianBufferHoldsTheSameBytes() throws Exception {
		final int size = IDENTITY_SIZE;
		final var input = input(3.0, 0.0);
		assertBlockMix(input, item(input, "identity-object", 5_500_000L, size, 0), 3.0);
		final byte[] expected = readAll(item(input, "identity-object", 5_500_000L, size, 0), size);
		final var item = item(input, "identity-object", 5_500_000L, size, 0);
		final ByteBuffer dst = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
		item.read(dst);
		assertArrayEquals(expected, dst.array(), "little-endian buffer");
	}

	@Test
	void aNearMaxOffsetAndARingWrappingSliceHoldTheSameBytesOnEveryPath() throws Exception {
		final int size = IDENTITY_SIZE;
		// Ends 1 MiB short of Long.MAX_VALUE, and wraps the 1 MiB ring 100 KB into the object.
		final long offset = ((Long.MAX_VALUE >>> 20) << 20) - 100_000L;
		for (final double ratio : new double[]{0.0, 3.0
		}) {
			final var input = input(ratio, 0.0);
			final byte[] whole = readAll(item(input, "far-object", offset, size, 0), 65_536);
			if (ratio > 0) {
				assertBlockMix(input, item(input, "far-object", offset, size, 0), ratio);
			}
			assertArrayEquals(whole, writeToSocketCapped(item(input, "far-object", offset, size, 0), 4097),
							"socket, ratio=" + ratio);
			assertArrayEquals(whole, writeToAsyncCapped(item(input, "far-object", offset, size, 0), 15),
							"async, ratio=" + ratio);
			assertArrayEquals(whole, writeToFile(item(input, "far-object", offset, size, 0)), "file, ratio=" + ratio);
			final var slice = item(input, "far-object", offset, size, 0).slice(50_000L, 200_000L);
			assertArrayEquals(java.util.Arrays.copyOfRange(whole, 50_000, 250_000), readAll(slice, 4097),
							"slice across the ring wrap, ratio=" + ratio);
		}
	}

	@Test
	void aLayerOf200000BytesHoldsTheSameBytesOnEveryPath() throws Exception {
		final int size = IDENTITY_SIZE;
		final var input = DataInput.instance(null, SEED, new SizeInBytes(200_000), 16, true, 0.0, true, 3.0, UNIT, SALT);
		assertBlockMix(input, item(input, "small-layer-object", 0L, size, 0), 3.0);
		final byte[] expected = readAll(item(input, "small-layer-object", 0L, size, 0), 65_536);
		assertArrayEquals(expected, writeToSocketCapped(item(input, "small-layer-object", 0L, size, 0), 4097), "socket");
		assertArrayEquals(expected, writeToAsyncCapped(item(input, "small-layer-object", 0L, size, 0), 15), "async");
		assertArrayEquals(expected, writeToFile(item(input, "small-layer-object", 0L, size, 0)), "file");
	}

	@Test
	void theBytesOfANonDedupableItemDoNotDependOnTheSalt() throws Exception {
		final int size = IDENTITY_SIZE;
		for (final boolean dedupable : new boolean[]{false, true
		}) {
			final var a = DataInput.instance(null, SEED, new SizeInBytes(LAYER), 16, true, 0.0, dedupable, 0.0, UNIT, SALT);
			final var b = DataInput.instance(null, SEED, new SizeInBytes(LAYER), 16, true, 0.0, dedupable, 0.0, UNIT, SALT_B);
			assertArrayEquals(
							readAll(item(a, "salt-free-object", 0L, size, 0), 65_536),
							readAll(item(b, "salt-free-object", 0L, size, 0), 65_536),
							"dedupable=" + dedupable);
		}
	}

	@Test
	void everyRatioKeepsTheCompressibilityOfTheData() throws Exception {
		final long offset = 12_345L;
		final long size = 2_000_000L;
		for (final double compressibility : new double[]{0.0, 10.0, 25.0, 33.0, 50.0, 75.0, 90.0
		}) {
			final int head = (int) (4096 * (1.0 - compressibility / 100.0));
			final double ringDeflate = deflateRatio(readAll(item(input(0.0, compressibility), "compressible-object", offset, size, 0), 65_536));
			for (final double ratio : new double[]{1.0, 1.5, 2.0, 3.0, 5.0, 12.0
			}) {
				final String what = "ratio " + ratio + ", compressibility " + compressibility;
				final var input = input(ratio, compressibility);
				final String name = mixedName(input, "compressible-object-", offset, size, ratio);
				assertBlockMix(input, item(input, name, offset, size, 0), ratio);
				final byte[] out = readAll(item(input, name, offset, size, 0), 65_536);
				long tailNonZero = 0;
				long headZeros = 0;
				long headBytes = 0;
				for (int p = 0; p < out.length; p++) {
					final int k = p & 4095;
					if (k >= head) {
						if (out[p] != 0) {
							tailNonZero++;
						}
					} else if (k >= 16) {
						// The 16 stamp bytes of a unique chunk carry the chunk's offset, whose high bytes are zero.
						headBytes++;
						if (out[p] == 0) {
							headZeros++;
						}
					}
				}
				assertEquals(0, tailNonZero, "non-zero bytes in the compressible tail of a 4 KiB chunk, " + what);
				assertTrue(headZeros * 64 < headBytes, "more than 1/64 of the incompressible head is zeros, " + what);
				// The stamps compress a little, so ratio data compresses up to 2.6 % better than the ring data.
				final double deflate = deflateRatio(out) / ringDeflate;
				assertTrue(deflate > 0.99 && deflate < 1.05, "deflate ratio " + deflate + " of the data without a ratio, " + what);
			}
		}
	}

	private static double deflateRatio(final byte[] data) {
		final Deflater deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
		deflater.setInput(data);
		deflater.finish();
		final byte[] out = new byte[1 << 16];
		long compressed = 0;
		while (!deflater.finished()) {
			compressed += deflater.deflate(out);
		}
		deflater.end();
		return (double) data.length / compressed;
	}

	@Test
	void aLayerAboveZeroAndEveryCompressibilityLevelHoldTheSameBytesOnEveryPath() throws Exception {
		for (final double compressibility : new double[]{0.0, 50.0, 75.0, 100.0
		}) {
			final var input = input(3.0, compressibility);
			final byte[] expected = readAll(item(input, "layer-object", 1L << 33, 300_000L, 1), 300_000);
			assertEquals(300_000, expected.length, "compressibility " + compressibility);
			assertArrayEquals(expected, writeToSocketCapped(item(input, "layer-object", 1L << 33, 300_000L, 1), 4097),
							"socket, compressibility " + compressibility);
			assertArrayEquals(expected, writeToFile(item(input, "layer-object", 1L << 33, 300_000L, 1)),
							"file, compressibility " + compressibility);
		}
	}

	private static boolean hasStampAt(final DataItemImpl item, final long blockStart, final long stampId) {
		item.position(blockStart);
		final ByteBuffer head = ByteBuffer.allocate(16);
		item.read(head);
		return head.getLong(0) == stampId && head.getLong(8) == item.offset() + blockStart;
	}

	private static List<Boolean> uniqueBlocks(final DataInput input, final String name, final long offset, final long size, final long salt) {
		final var item = item(input, name, offset, size, 0);
		final long stampId = fnv1a64(name) ^ salt;
		final List<Boolean> unique = new ArrayList<>();
		for (long blockStart = 0; blockStart < size; blockStart += UNIT) {
			unique.add(hasStampAt(item, blockStart, stampId));
		}
		return unique;
	}

	@Test
	void eachObjectHasFloorOrCeilingOfItsBlocksAsUniqueBlocks() throws Exception {
		final long[] sizes = {4096, 64 * 1024, 128 * 1024, 192 * 1024, 1 << 20
		};
		for (final double ratio : RATIOS) {
			final var input = input(ratio, 0.0);
			for (var i = 0; i < 50; i++) {
				for (final long size : sizes) {
					final var unique = uniqueBlocks(input, "a-object-" + i, (long) i << 24, size, SALT);
					final long blocks = unique.size();
					final long count = unique.stream().filter(u -> u).count();
					final double exact = blocks / ratio;
					if (exact == Math.rint(exact)) {
						assertEquals((long) exact, count,
										"ratio=" + ratio + ", size=" + size + ", blocks=" + blocks);
					} else {
						final long floor = (long) Math.floor(exact);
						assertTrue(count == floor || count == floor + 1,
										"ratio=" + ratio + ", size=" + size + ", unique=" + count + ", blocks=" + blocks);
					}
				}
			}
		}
	}

	private static DataInput inputWithSalt(final double ratio, final long salt) throws IOException {
		return DataInput.instance(null, SEED, new SizeInBytes(LAYER), 16, true, 0.0, true, ratio, UNIT, salt);
	}

	private static byte[] bytesOf(final DataInput input, final String name, final long offset, final long size) {
		final var item = item(input, name, offset, size, 0);
		final var buf = ByteBuffer.allocate((int) size);
		while (buf.hasRemaining()) {
			item.read(buf);
		}
		return buf.array();
	}

	@Test
	void stepSaltsShareNoUniqueBlockHashesAndShareThePoolHashes() throws Exception {
		final var md = MessageDigest.getInstance("SHA-256");
		final var inputA = inputWithSalt(2.0, SALT);
		final var inputB = inputWithSalt(2.0, SALT_B);
		final long size = 1 << 20;
		var uniqueSeen = 0;
		var poolSeen = 0;
		for (var i = 0; i < 20; i++) {
			final var name = "salt-object-" + i;
			final long offset = (long) i << 24;
			final var unique = uniqueBlocks(inputA, name, offset, size, SALT);
			assertEquals(unique, uniqueBlocks(inputB, name, offset, size, SALT_B), name);
			final byte[] a = bytesOf(inputA, name, offset, size);
			final byte[] b = bytesOf(inputB, name, offset, size);
			assertArrayEquals(a, bytesOf(inputA, name, offset, size), "same salt, same bytes: " + name);
			for (var block = 0; block < unique.size(); block++) {
				final int from = (int) (block * UNIT);
				final boolean same = digest(md, a, from, (int) UNIT).equals(digest(md, b, from, (int) UNIT));
				assertEquals(!unique.get(block), same, name + " block " + block);
				if (unique.get(block)) {
					uniqueSeen++;
				} else {
					poolSeen++;
				}
			}
		}
		assertTrue(uniqueSeen > 0 && poolSeen > 0, "unique=" + uniqueSeen + ", pool=" + poolSeen);
	}

	private static String digest(final MessageDigest md, final byte[] bytes, final int from, final int len) {
		md.reset();
		md.update(bytes, from, len);
		return Base64.getEncoder().encodeToString(md.digest());
	}

	@Test
	void distinctGrainsAreTheUniqueGrainsPlusThePoolGrainsAtEachGrain() throws Exception {
		final MessageDigest md;
		try {
			md = MessageDigest.getInstance("SHA-256");
		} catch (final NoSuchAlgorithmException e) {
			throw new AssertionError(e);
		}
		final int objects = 32;
		final long objectSize = 1 << 20;
		for (final double ratio : new double[]{2.0, 3.0
		}) {
			final var input = input(ratio, 0.0);
			final List<byte[]> bodies = new ArrayList<>();
			final List<List<Boolean>> uniqueByObject = new ArrayList<>();
			for (var i = 0; i < objects; i++) {
				final String name = "g-object-" + i;
				final long offset = (long) i << 24;
				bodies.add(readAll(item(input, name, offset, objectSize, 0), 65_536));
				uniqueByObject.add(uniqueBlocks(input, name, offset, objectSize, SALT));
			}
			for (final int grainKib : new int[]{4, 8, 32, 128
			}) {
				final int grain = grainKib * 1024;
				final Set<String> all = new HashSet<>();
				final Set<String> pool = new HashSet<>();
				long uniqueGrains = 0;
				for (var i = 0; i < objects; i++) {
					final byte[] body = bodies.get(i);
					for (var g = 0; g < objectSize; g += grain) {
						final String hash = digest(md, body, g, grain);
						all.add(hash);
						if (uniqueByObject.get(i).get(g / UNIT)) {
							uniqueGrains++;
						} else {
							pool.add(hash);
						}
					}
				}
				assertEquals(uniqueGrains + pool.size(), all.size(),
								"ratio=" + ratio + ", grain=" + grainKib + " KiB");
			}
		}
	}

	@Test
	void theAggregateUniqueFractionIsOneOverTheRatioOverManyObjects() throws Exception {
		final long objects = 200_000;
		for (final double ratio : RATIOS) {
			final var input = input(ratio, 0.0);
			long unique = 0;
			for (long i = 0; i < objects; i++) {
				final var item = item(input, "c-object-" + i, i << 22, 4096, 0);
				final long stampId = fnv1a64("c-object-" + i) ^ SALT;
				if (hasStampAt(item, 0L, stampId)) {
					unique++;
				}
			}
			final double fraction = (double) unique / objects;
			assertTrue(Math.abs(fraction - 1.0 / ratio) <= 0.015,
							"ratio=" + ratio + ", fraction=" + fraction);
		}
	}
}

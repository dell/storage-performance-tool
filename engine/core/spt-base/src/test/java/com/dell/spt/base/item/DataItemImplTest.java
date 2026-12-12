package com.dell.spt.base.item;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousChannel;
import java.nio.channels.CompletionHandler;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.data.DataCorruptionException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.io.AsyncChannel;
import com.github.akurilov.commons.reflection.TypeUtil;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import com.google.common.base.Splitter;

public class DataItemImplTest {

	private static final long FNV64_OFFSET_BASIS = 0xcbf29ce484222325L;
	private static final long FNV64_PRIME = 0x100000001b3L;

	private static long fnv1a64(final String value) {
		long hash = FNV64_OFFSET_BASIS;
		for (final byte b : value.getBytes(StandardCharsets.UTF_8)) {
			hash ^= b & 0xFFL;
			hash *= FNV64_PRIME;
		}
		return hash;
	}

	/*
		Description: Verify that a new data instance can be read in human format with toString() method.
	   Steps:
	       1. Instance an item with offset, size and name
	       2. Assert that the toString() output matches the instance values
	*/
	@Test
	public void dataVerifyReadTest() {
		String name = "ITEM_A";
		long offset = 100L; // Offset gets printed in base 16 hexadecimal (100 = 64 in hex)
		long size = 500L;

		DataItemImpl item = new DataItemImpl(name, offset, size);
		System.out.println(item.toString());

		String itemStr = item.toString();
		List<String> components = Splitter.on(',').splitToList(itemStr);

		// Name
		assertEquals(name, components.get(0));
		// Offset
		assertEquals("64", components.get(1));
		// Size
		assertEquals(String.valueOf(size), components.get(2));
	}

	// I will dig more into this - but I believe write() takes a ByteBuffer and writes it to a "RingBuff" from the dataInput
	// If the ByteBuffer allocation in ByteBuffer do not match in the write() function, it will fail.
	// TODO: TEST WITH DIFFERENT LAYER SIZES, SEE IF THAT HAS TO MATCH WITH ALLOCATE
	/*
	    Description: Verify that data can be written to the data item without corruption.
	    Steps:
	        1. Create a data item with offset, size and name
	        2. Create a ByteBuffer and allocate ONE new byte buffer in the java heap
	        3. Create a DataInput instance with proper config values (needed for writing to a data item)
	            * Note: These config values are default from https://github.com/dell-spt/spt-base/tree/master/doc/usage/input/configuration#11-reference-table
	        4. Ensure that the data item can be written to without corruption
	 */
	@Test
	public void dataWriteTest() throws IllegalStateException, IllegalArgumentException, IOException {
		String name = "ITEM_A";
		long offset = 100L; // Offset gets printed in base 16 hexadecimal (100 = 64 in hex)
		long size = 500L;

		ByteBuffer data = ByteBuffer.allocate(1);
		data.put((byte) 69); // This NEEDS to match bs in item.write() function..
		data.rewind();

		System.out.println("Data: " + data.get());
		DataItemImpl item = new DataItemImpl(name, offset, size);
		//DataItemImpl item = new DataItemImpl(offset, size, 1);
		Config testConfig = TestConfigBuilder.config();

		// Proper config values to create a SeedDataInput type
		testConfig.val("load-batch-size", 4096);
		testConfig.val("item-data-verify", false);
		testConfig.val("item-data-input-layer-size", "4MB");
		testConfig.val("item-data-input-file", null);
		testConfig.val("item-data-input-seed", "7a42d9c483244167");
		testConfig.val("item-data-input-layer-heap", false);
		testConfig.val("item-data-input-layer-cache", 25);

		DataInput dataInput = generate_data_input(testConfig);

		item.dataInput(dataInput);
		assertDoesNotThrow(() -> item.write(data));
	}

	/*
	    Description: Verify that mismatching the byte buffers causes a data corruption when writing to the data item.
	    Steps:
	        1. Create a data item with offset, size and name
	        2. Create a ByteBuffer and allocate FIVE new byte buffer in the java heap (mismatch, there is only one in the data item currently)
	        3. Create a DataInput instance with proper config values (needed for writing to a data item)
	            * Note: These config values are default from https://github.com/dell-spt/spt-base/tree/master/doc/usage/input/configuration#11-reference-table
	        4. Ensure that the data item throws a DataCorruptionException when trying to write
	 */
	@Test
	public void dataWriteCorruptTest() throws IllegalStateException, IllegalArgumentException, IOException {
		String name = "ITEM_A";
		long offset = 100L; // Offset gets printed in base 16 hexadecimal (100 = 64 in hex)
		long size = 500L;

		// byte[] bytes = new byte[10];
		// ByteBuffer data = ByteBuffer.wrap(bytes);

		ByteBuffer data = ByteBuffer.allocate(5); // Mismatch
		data.put((byte) 10);
		data.rewind();

		System.out.println("Data: " + data.get());
		DataItemImpl item = new DataItemImpl(name, offset, size);
		//DataItemImpl item = new DataItemImpl(offset, size, 1);
		Config testConfig = TestConfigBuilder.config();

		// Proper config values to create a SeedDataInput type
		testConfig.val("load-batch-size", 4096);
		testConfig.val("item-data-verify", false);
		testConfig.val("item-data-input-layer-size", "4MB");
		testConfig.val("item-data-input-file", null);
		testConfig.val("item-data-input-seed", "7a42d9c483244167");
		testConfig.val("item-data-input-layer-heap", false);
		testConfig.val("item-data-input-layer-cache", 25);

		DataInput dataInput = generate_data_input(testConfig);

		item.dataInput(dataInput);

		assertThrows(DataCorruptionException.class, () -> item.write(data));
	}

	/* Utility Methods */
	private DataInput generate_data_input(final Config config) throws IllegalStateException, IllegalArgumentException, IOException {
		DataInput dataInput = null;
		final var itemConfig = config.configVal("item");
		final var itemDataConfig = itemConfig.configVal("data");
		final var itemDataInputConfig = itemDataConfig.configVal("input");
		final var itemDataInputLayerConfig = itemDataInputConfig.configVal("layer");
		final var itemDataInputLayerSizeRaw = itemDataInputLayerConfig.val("size");
		final SizeInBytes itemDataLayerSize;
		if (itemDataInputLayerSizeRaw instanceof String) {
			itemDataLayerSize = new SizeInBytes((String) itemDataInputLayerSizeRaw);
		} else {
			itemDataLayerSize = new SizeInBytes(TypeUtil.typeConvert(itemDataInputLayerSizeRaw, int.class));
		}
		final var itemDataInputFile = itemDataInputConfig.stringVal("file");
		final var itemDataInputSeed = itemDataInputConfig.stringVal("seed");
		final var itemDataInputLayerCacheSize = itemDataInputLayerConfig.intVal("cache");
		final var isInHeapMem = itemDataInputLayerConfig.boolVal("heap");

		try {
			dataInput = DataInput.instance(
							itemDataInputFile, itemDataInputSeed, itemDataLayerSize, itemDataInputLayerCacheSize, isInHeapMem);
		} catch (Exception e) {
			fail("Failed to create DataInput instance", e);
		}
		return dataInput;
	}

	/*
	    Description: Verify constructor parsing using string value (invokes internal (String,int)).
	    Steps:
	        1. Build a value string "NAME,offsetHex,sizeDec,layerHex/maskHex"
	        2. Construct DataItemImpl and assert parsed fields
	 */
	@Test
	public void constructorStringParsingTest() {
		final String name = "Foo";
		final String offsetHex = "64"; // 0x64 = 100
		final long size = 500L;
		final String layerHex = "1";
		final String maskHex = "0"; // empty mask
		final String value = String.join(",", name, offsetHex, Long.toString(size), layerHex + "/" + maskHex);

		final DataItemImpl item = new DataItemImpl(value);
		assertEquals(name, item.name());
		assertEquals(100L, item.offset());
		assertEquals(size, item.size());
		assertEquals(1, item.layer());
	}

	/*
	    Description: Verify() succeeds when input matches the data layer content at current position.
	 */
	@Test
	public void verifySuccessTest() throws Exception {
		final Config testConfig = TestConfigBuilder.config();
		testConfig.val("item-data-input-layer-size", "1MB");
		testConfig.val("item-data-input-file", null);
		testConfig.val("item-data-input-seed", "7a42d9c483244167");
		testConfig.val("item-data-input-layer-heap", false);
		testConfig.val("item-data-input-layer-cache", 25);

		final DataInput dataInput = generate_data_input(testConfig);
		final DataItemImpl item = new DataItemImpl("X", 0L, 4096L);
		item.dataInput(dataInput);

		final ByteBuffer src = dataInput.getLayer(item.layer()).asReadOnlyBuffer();
		src.position(0);
		src.limit(1024);
		final ByteBuffer in = src.slice();

		assertDoesNotThrow(() -> item.verify(in));
	}

	/*
	    Description: Verify() throws DataCorruptionException when input differs.
	 */
	@Test
	public void verifyFailureTest() throws Exception {
		final Config testConfig = TestConfigBuilder.config();
		testConfig.val("item-data-input-layer-size", "1MB");
		testConfig.val("item-data-input-file", null);
		testConfig.val("item-data-input-seed", "7a42d9c483244167");
		testConfig.val("item-data-input-layer-heap", false);
		testConfig.val("item-data-input-layer-cache", 25);

		final DataInput dataInput = generate_data_input(testConfig);
		final DataItemImpl item = new DataItemImpl("Y", 0L, 4096L);
		item.dataInput(dataInput);

		final ByteBuffer layer = dataInput.getLayer(item.layer()).asReadOnlyBuffer();
		layer.position(0);
		layer.limit(64);
		final ByteBuffer in = ByteBuffer.allocate(64);
		in.put(layer.slice());
		in.flip();
		// Corrupt the first byte
		in.put(0, (byte) (in.get(0) ^ 0xFF));

		assertThrows(DataCorruptionException.class, () -> item.verify(in));
	}

	/*
	    Description: writeToSocketChannel writes up to maxCount and advances position.
	 */
	@Test
	public void writeToSocketChannelTest() throws Exception {
		final Config testConfig = TestConfigBuilder.config();
		testConfig.val("item-data-input-layer-size", "1MB");
		testConfig.val("item-data-input-file", null);
		testConfig.val("item-data-input-seed", "7a42d9c483244167");
		testConfig.val("item-data-input-layer-heap", false);
		testConfig.val("item-data-input-layer-cache", 25);

		final DataInput dataInput = generate_data_input(testConfig);
		final DataItemImpl item = new DataItemImpl("Z", 0L, 1_000_000L);
		item.dataInput(dataInput);

		final int maxCount = 4096;
		final ByteArrayOutputStream baos = new ByteArrayOutputStream();
		final var chan = Channels.newChannel(baos);

		final long written = item.writeToSocketChannel(chan, maxCount);
		assertEquals(maxCount, written);
		assertEquals(maxCount, item.position());
		assertEquals(maxCount, baos.size());

		// Verify content matches the data layer's first bytes
		final byte[] out = baos.toByteArray();
		final ByteBuffer layer = dataInput.getLayer(item.layer()).asReadOnlyBuffer();
		layer.position(0);
		layer.limit(maxCount);
		final byte[] expected = new byte[maxCount];
		layer.slice().get(expected);
		assertArrayEquals(expected, out);
	}

	/*
	    Description: writeToFileChannel writes up to maxCount in one operation and advances position.
	 */
	@Test
	public void writeToFileChannelTest() throws Exception {
		final Config testConfig = TestConfigBuilder.config();
		testConfig.val("item-data-input-layer-size", "1MB");
		testConfig.val("item-data-input-file", null);
		testConfig.val("item-data-input-seed", "7a42d9c483244167");
		testConfig.val("item-data-input-layer-heap", false);
		testConfig.val("item-data-input-layer-cache", 25);

		final DataInput dataInput = generate_data_input(testConfig);
		final DataItemImpl item = new DataItemImpl("W", 0L, 1_000_000L);
		item.dataInput(dataInput);

		final int maxCount = 2048;
		final Path tmp = Files.createTempFile("dataitemimpl", ".bin");
		try (final FileChannel fc = FileChannel.open(tmp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
			final long n = item.writeToFileChannel(fc, maxCount);
			assertEquals(maxCount, n);
			assertEquals(maxCount, item.position());
		}

		final byte[] onDisk = Files.readAllBytes(tmp);
		assertEquals(maxCount, onDisk.length);

		final ByteBuffer layer = dataInput.getLayer(item.layer()).asReadOnlyBuffer();
		layer.position(0);
		layer.limit(maxCount);
		final byte[] expected = new byte[maxCount];
		layer.slice().get(expected);
		assertArrayEquals(expected, onDisk);
	}

	@Test
	public void writeToSocketChannelDedupableFalseTest() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		final DataItemImpl item = new DataItemImpl("test-dedupe-item", 100L, 1_000_000L);
		item.dataInput(dataInput);

		final int maxCount = 8192;
		final ByteArrayOutputStream baos = new ByteArrayOutputStream();
		final var chan = Channels.newChannel(baos);

		final long written = item.writeToSocketChannel(chan, maxCount);
		assertEquals(maxCount, written);
		assertEquals(maxCount, item.position());
		assertEquals(maxCount, baos.size());

		final byte[] out = baos.toByteArray();
		final ByteBuffer outBuff = ByteBuffer.wrap(out);

		final long objectId = outBuff.getLong();
		assertEquals(fnv1a64("test-dedupe-item"), objectId);
		assertEquals(100L, outBuff.getLong());
		outBuff.position(4096);
		assertEquals(objectId, outBuff.getLong());
		assertEquals(100L + 4096L, outBuff.getLong());
	}

	@Test
	public void writeToSocketChannelDedupableFalseUses64BitObjectIdForJavaHashCollisionsTest() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		final DataItemImpl itemAa = new DataItemImpl("Aa", 100L, 1_000_000L);
		final DataItemImpl itemBB = new DataItemImpl("BB", 100L, 1_000_000L);
		itemAa.dataInput(dataInput);
		itemBB.dataInput(dataInput);
		assertEquals(itemAa.name().hashCode(), itemBB.name().hashCode());

		final ByteArrayOutputStream aaOut = new ByteArrayOutputStream();
		final ByteArrayOutputStream bbOut = new ByteArrayOutputStream();
		final long aaWritten = itemAa.writeToSocketChannel(Channels.newChannel(aaOut), 16);
		final long bbWritten = itemBB.writeToSocketChannel(Channels.newChannel(bbOut), 16);
		assertEquals(16L, aaWritten);
		assertEquals(16L, bbWritten);

		final ByteBuffer aaBuff = ByteBuffer.wrap(aaOut.toByteArray());
		final ByteBuffer bbBuff = ByteBuffer.wrap(bbOut.toByteArray());
		final long aaObjectId = aaBuff.getLong();
		final long bbObjectId = bbBuff.getLong();
		assertNotEquals((long) itemAa.name().hashCode(), aaObjectId);
		assertNotEquals((long) itemBB.name().hashCode(), bbObjectId);
		assertEquals(fnv1a64(itemAa.name()), aaObjectId);
		assertEquals(fnv1a64(itemBB.name()), bbObjectId);
		assertNotEquals(aaObjectId, bbObjectId);
		assertEquals(100L, aaBuff.getLong());
		assertEquals(100L, bbBuff.getLong());
	}

	@Test
	public void writeToSocketChannelDedupableFalseZeroProgressDoesNotLoopTest() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		final DataItemImpl item = new DataItemImpl("zero-progress-item", 0L, 1_000_000L);
		item.dataInput(dataInput);
		final WritableByteChannel zeroChan = new WritableByteChannel() {
			@Override
			public int write(final ByteBuffer src) {
				return 0;
			}

			@Override
			public boolean isOpen() {
				return true;
			}

			@Override
			public void close() {}
		};
		final long written = item.writeToSocketChannel(zeroChan, 4096);
		assertEquals(0L, written);
		assertEquals(0L, item.position());
	}

	@Test
	public void readDedupableFalseStampsEachChunkTest() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		final DataItemImpl item = new DataItemImpl("read-dedupe-item", 200L, 1_000_000L);
		item.dataInput(dataInput);
		final ByteBuffer dst = ByteBuffer.allocate(8192);
		final int n = item.read(dst);
		assertEquals(8192, n);
		assertEquals(8192, item.position());
		dst.flip();
		final long objectId = dst.getLong();
		assertEquals(fnv1a64("read-dedupe-item"), objectId);
		assertEquals(200L, dst.getLong());
		dst.position(4096);
		assertEquals(objectId, dst.getLong());
		assertEquals(200L + 4096L, dst.getLong());
	}

	@Test
	public void writeToAsyncChannelDedupableFalseUsesDistinctStampBuffersTest() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		final DataItemImpl item = new DataItemImpl("async-stamp-item", 100L, 1_000_000L);
		item.dataInput(dataInput);
		final CapturingAsyncChannel channel = new CapturingAsyncChannel();
		final CompletionHandler<Integer, Object> handler = new CompletionHandler<Integer, Object>() {
			@Override
			public void completed(final Integer result, final Object attachment) {}

			@Override
			public void failed(final Throwable exc, final Object attachment) {}
		};
		item.position(0);
		item.writeToAsyncChannel(channel, 0L, 16L, null, handler);
		item.position(4096L);
		item.writeToAsyncChannel(channel, 4096L, 16L, null, handler);
		assertEquals(2, channel.writtenBuffers.size());
		final ByteBuffer first = channel.writtenBuffers.get(0).duplicate();
		final ByteBuffer second = channel.writtenBuffers.get(1).duplicate();
		assertNotSame(channel.writtenBuffers.get(0), channel.writtenBuffers.get(1));
		assertEquals(fnv1a64("async-stamp-item"), first.getLong());
		assertEquals(100L, first.getLong());
		assertEquals(fnv1a64("async-stamp-item"), second.getLong());
		assertEquals(100L + 4096L, second.getLong());
	}

	@Test
	public void aligned1MiBAndTwelveKiBOutputKeepsItsGoldenHashes() throws Exception {
		for (final boolean dedupable : new boolean[]{false, true
		}) {
			final DataInput dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, dedupable);
			for (final long size : new long[]{12_388L, 1_048_576L
			}) {
				final String expected = switch ((int) size) {
				case 12_388 -> dedupable
								? "b5a0fd728b46d7683bd976555c1e9035e42a54609928ff1d311d2cd9718c0655"
								: "be7212bbfc615dc7e8e0f234b4a444d193ba8bafb817edd86df4f8c44b349875";
				default -> dedupable
								? "4712522f3e707419504cc4dbe2cffc1335965f19bc8c198149b5ab32afe78b68"
								: "8669434cbc34b9ad5fc4f7116a5509edf4d0c7dd58411f846dcabd0ed8be2e3d";
				};
				final byte[] out = readAll(stampedItem(dataInput, size), 65_536);
				assertEquals(expected, HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(out)),
								"dedupable=" + dedupable + ", size=" + size);
			}
		}
	}

	@Test
	public void everyEmittingMethodHoldsTheSameBytesAtAnyPieceSize() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		for (final long size : new long[]{12_388L, 1_048_576L
		}) {
			final byte[] expected = readAll(stampedItem(dataInput, size), 65_536);
			for (final int piece : new int[]{1, 5, 8, 15, 16, 17
			}) {
				assertArrayEquals(expected, readAll(stampedItem(dataInput, size), piece),
								"read, piece=" + piece + ", size=" + size);
			}
			assertArrayEquals(expected, writeToFile(stampedItem(dataInput, size), Long.MAX_VALUE),
							"file, size=" + size);
			for (final long piece : CAPPED_PIECES) {
				assertArrayEquals(expected, writeToFile(stampedItem(dataInput, size), piece),
								"file, piece=" + piece + ", size=" + size);
				for (final int max : new int[]{1, 15
				}) {
					assertArrayEquals(expected, writeToSocketCapped(stampedItem(dataInput, size), piece, max),
									"socket, piece=" + piece + ", max=" + max + ", size=" + size);
					assertArrayEquals(expected, writeToAsyncCapped(stampedItem(dataInput, size), piece, max),
									"async, piece=" + piece + ", max=" + max + ", size=" + size);
				}
			}
			for (int max = 1; max <= 15; max++) {
				assertArrayEquals(expected, writeToSocketCapped(stampedItem(dataInput, size), Long.MAX_VALUE, max),
								"socket, max=" + max + ", size=" + size);
				assertArrayEquals(expected, writeToAsyncCapped(stampedItem(dataInput, size), Long.MAX_VALUE, max),
								"async, max=" + max + ", size=" + size);
			}
		}
	}

	@Test
	public void unalignedSlicesWriteTheWholeObjectsBytesOnEveryPath() throws Exception {
		final DataInput dataInput = DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, false);
		final long size = 100_000L;
		final byte[] whole = readAll(stampedItem(dataInput, size), 65_536);
		// {from, length, nested from, nested length}: a start inside a stamp, a start past a boundary, and a
		// nested slice of a slice. A nested from of -1 means no nested slice.
		final long[][] cases = {
				{1, 8_195, -1, 0
				},
				{4_103, 4_099, -1, 0
				},
				{5_000, 90_000, -1, 0
				},
				{5_000, 90_000, 4_097, 20_000
				}
		};
		for (final long[] c : cases) {
			final int from = (int) (c[2] < 0 ? c[0] : c[0] + c[2]);
			final int to = (int) (c[2] < 0 ? c[0] + c[1] : c[0] + c[2] + c[3]);
			final byte[] expected = Arrays.copyOfRange(whole, from, to);
			for (final long piece : new long[]{Long.MAX_VALUE, 4_097L
			}) {
				final String label = "from=" + c[0] + ", length=" + c[1] + ", nested=" + c[2] + ", piece=" + piece;
				assertArrayEquals(expected, writeToFile(slice(dataInput, size, c), piece), "file, " + label);
				assertArrayEquals(expected, writeToSocketCapped(slice(dataInput, size, c), piece, 15), "socket, " + label);
				assertArrayEquals(expected, writeToAsyncCapped(slice(dataInput, size, c), piece, 15), "async, " + label);
			}
		}
	}

	private static DataItemImpl slice(final DataInput dataInput, final long size, final long[] c) {
		final DataItemImpl slice = stampedItem(dataInput, size).slice(c[0], c[1]);
		return c[2] < 0 ? slice : slice.slice(c[2], c[3]);
	}

	@Test
	public void theLayerCopyKeepsTheNameSliceOffsetAndObjectId() {
		final DataItemImpl slice = new DataItemImpl("probe-object-0001", 100L, 1_000_000L).slice(4_097L, 8_000L);
		final DataItemImpl layerCopy = new DataItemImpl(slice, 16L, 4_000L, true);
		assertEquals("probe-object-0001", layerCopy.name());
		assertEquals(slice.sliceOffset + 16L, layerCopy.sliceOffset);
		assertEquals(slice.offset() + 16L, layerCopy.offset());
		assertEquals(slice.layerNum + 1, layerCopy.layerNum);
		assertEquals(slice.objectId(), layerCopy.objectId());
	}

	@Test
	public void onlyAStampingItemLatchesItsNameBeforeTheRename() throws Exception {
		for (final boolean dedupable : new boolean[]{true, false
		}) {
			final DataItemImpl item = new DataItemImpl("leaf-0001", 0L, 4096L);
			item.dataInput(com.dell.spt.base.data.DataInput.instance(
							null, "7a42d9c483244167", new com.github.akurilov.commons.system.SizeInBytes("1MB"), 1, false,
							0.0, dedupable));
			item.latchObjectIdSourceName();
			item.name("/bucket/prefix/leaf-0001");
			final String expected = dedupable ? "/bucket/prefix/leaf-0001" : "leaf-0001";
			assertEquals(com.dell.spt.base.data.DataDedupeConfig.fnv1a64(expected), item.objectId(), "dedupable=" + dedupable);
		}
	}

	@Test
	public void theLayerCopyOfAnUnnamedItemStaysUnnamed() {
		final DataItemImpl layerCopy = new DataItemImpl(new DataItemImpl(), 0L, 10L, false);
		assertNull(layerCopy.name());
		assertEquals(10L, layerCopy.size());
	}

	@Test
	public void settingTheOffsetResetsTheSliceOffsetAndPosition() {
		final DataItemImpl slice = new DataItemImpl("probe-object-0001", 100L, 1_000_000L).slice(4_097L, 8_000L);
		slice.position(10L);
		slice.offset(500L);
		assertEquals(500L, slice.offset());
		assertEquals(0L, slice.sliceOffset);
		assertEquals(0L, slice.position());
	}

	/** Caller-side piece sizes: 1 and 5 cut inside a stamp, 4095 and 4097 cross the 4 KiB boundary. */
	private static final long[] CAPPED_PIECES = {1, 5, 8, 15, 16, 17, 4095, 4097
	};

	private static DataItemImpl stampedItem(final DataInput dataInput, final long size) {
		final DataItemImpl item = new DataItemImpl("probe-object-0001", 100L, size);
		item.dataInput(dataInput);
		return item;
	}

	private static byte[] readAll(final DataItemImpl item, final int piece) {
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

	private static byte[] writeToSocketCapped(final DataItemImpl item, final long piece, final int maxPerCall)
					throws IOException {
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
			if (item.writeToSocketChannel(channel, Math.min(piece, item.size() - item.position())) <= 0) {
				fail("no progress at position " + item.position());
			}
		}
		return out.toByteArray();
	}

	private static byte[] writeToFile(final DataItemImpl item, final long piece) throws IOException {
		final Path tmp = Files.createTempFile("dataitemimpl-identity", ".bin");
		try {
			try (final FileChannel fc = FileChannel.open(tmp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
				while (item.position() < item.size()) {
					if (item.writeToFileChannel(fc, Math.min(piece, item.size() - item.position())) <= 0) {
						fail("no progress at position " + item.position());
					}
				}
			}
			return Files.readAllBytes(tmp);
		} finally {
			Files.delete(tmp);
		}
	}

	private static byte[] writeToAsyncCapped(final DataItemImpl item, final long piece, final int maxPerCall) {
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
			item.writeToAsyncChannel(
							channel, item.position(), Math.min(piece, item.size() - item.position()), null, advance);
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

	private static final class CapturingAsyncChannel implements AsyncChannel {

		private final List<ByteBuffer> writtenBuffers = new ArrayList<>();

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
			writtenBuffers.add(src);
		}

		@Override
		public boolean isOpen() {
			return true;
		}

		@Override
		public void close() {}
	}
}

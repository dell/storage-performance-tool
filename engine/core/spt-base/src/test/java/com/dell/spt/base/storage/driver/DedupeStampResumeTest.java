package com.dell.spt.base.storage.driver;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.item.op.partial.data.PartialDataOperation;
import com.github.akurilov.commons.system.SizeInBytes;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class DedupeStampResumeTest {

	private static final String DST = "/bucket";
	private static final long SIZE = 16L * 1024 * 1024 + 12_345;
	private static final long SMALL_SIZE = 300_000L;
	/** SHA-256 of the bytes f49c528d1 emits for these two routes, from running the same bodies on it. */
	private static final String BASE_ITEMS_FILE_UPDATE_SHA256 = "c2f31baa3f290a3d5abe5cd0d8f6edcbdbabf40f2ec8b44631bd48e22cffb597";
	private static final String BASE_RENAME_BEFORE_EMISSION_SHA256 = "05c75338551d3d6e5fbe80dcb8b1c9a52ff6d9e08505cca1fbe735cee936ecf3";

	private static DataInput input(final boolean dedupable) throws Exception {
		return DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("1MB"), 25, false, 0.0, dedupable);
	}

	private static DataItemImpl item(final String name, final long size, final boolean dedupable) throws Exception {
		final DataItemImpl item = new DataItemImpl(name, 0x1234567L * name.hashCode() & 0xFFFFFFFFL, size);
		item.dataInput(input(dedupable));
		return item;
	}

	/** Reads the whole item from position 0, in 64 KiB pieces as a plain PUT body does. */
	private static byte[] emit(final DataItemImpl item) {
		item.position(0);
		final byte[] res = new byte[(int) item.size()];
		int pos = 0;
		while (pos < res.length) {
			final ByteBuffer dst = ByteBuffer.allocate(Math.min(65_536, res.length - pos));
			final int n = item.read(dst);
			if (n <= 0) {
				throw new AssertionError("no progress at " + pos);
			}
			dst.flip();
			dst.get(res, pos, n);
			pos += n;
		}
		item.position(0);
		return res;
	}

	private static String sha256(final byte[] bytes) throws Exception {
		return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
	}

	/** Object id stamped in the first whole 4 KiB chunk of an emitted part, as hex. */
	private static String stampIdOf(final byte[] part, final long partFrom) {
		final int skip = (int) ((4096 - (partFrom % 4096)) % 4096);
		return skip + 8 > part.length ? "n/a" : HexFormat.of().formatHex(part, skip, skip + 8);
	}

	private static CompositeDataOperationImpl<DataItemImpl> composite(final DataItemImpl item, final long partSize) {
		return new CompositeDataOperationImpl<>(0, OpType.CREATE, item, null, DST, null, null, 0, partSize);
	}

	private static DataOperationImpl<DataItemImpl> single(final DataItemImpl item) {
		return new DataOperationImpl<>(0, OpType.CREATE, item, null, DST, null, null, 0);
	}

	@SuppressWarnings("unchecked")
	private static List<PartialDataOperation<DataItemImpl>> parts(final CompositeDataOperationImpl<DataItemImpl> op) {
		return (List<PartialDataOperation<DataItemImpl>>) (List<?>) op.subOperations();
	}

	private static byte[] concat(final List<byte[]> pieces) {
		final ByteArrayOutputStream out = new ByteArrayOutputStream();
		for (final byte[] piece : pieces) {
			out.write(piece, 0, piece.length);
		}
		return out.toByteArray();
	}

	/**
	 * One multipart object driven as CoopStorageDriverBase drives it. The parent is sliced before its
	 * result() when first, otherwise after it. Returns the concatenated part bytes.
	 */
	private static byte[] multipartBytes(
					final DataItemImpl parent, final long partSize, final boolean first, final boolean failPart0Early,
					final boolean retryPart1AfterEmission, final List<String> stampIds) {
		final CompositeDataOperationImpl<DataItemImpl> op = composite(parent, partSize);
		if (first) {
			parts(op);
			op.result();
		} else {
			op.result();
			parts(op);
		}
		final List<byte[]> emitted = new ArrayList<>();
		final List<PartialDataOperation<DataItemImpl>> partOps = parts(op);
		for (int i = 0; i < partOps.size(); i++) {
			final var partOp = partOps.get(i);
			final DataItemImpl part = partOp.item();
			if (i == 0 && failPart0Early) {
				partOp.result();
				partOp.reset();
			}
			if (i == 1 && retryPart1AfterEmission) {
				part.position(0);
				part.read(ByteBuffer.allocate(70_000));
				partOp.result();
				partOp.reset();
				part.reset();
			}
			final byte[] bytes = emit(part);
			emitted.add(bytes);
			stampIds.add(stampIdOf(bytes, i * partSize));
		}
		return concat(emitted);
	}

	@Test
	void multipartObjectsMatchTheSinglePutInPlainAndPreHashedWrites() throws Exception {
		for (final long partSize : new long[]{5_500_000L, 6L * 1024 * 1024
		}) {
			for (final boolean dedupable : new boolean[]{false, true
			}) {
				for (int object = 1; object <= 3; object++) {
					final boolean first = object == 1;
					final String name = "mpu" + object;
					final byte[] singlePut = emit(item(name, SIZE, dedupable));
					for (final boolean preHashed : new boolean[]{false, true
					}) {
						final DataItemImpl parent = item(name, SIZE, dedupable);
						final byte[] preHash = preHashed ? emit(parent) : null;
						final List<String> ids = new ArrayList<>();
						final byte[] whole = multipartBytes(parent, partSize, first, false, false, ids);
						if (!dedupable) {
							assertEquals(1, ids.stream().distinct().count(), "part stamps of " + name + " differ: " + ids);
						}
						final String caseName = "partSize=" + partSize + ", object=" + name + ", dedupable=" + dedupable
										+ ", preHashed=" + preHashed;
						assertArrayEquals(singlePut, whole, "single-PUT match, " + caseName);
						if (preHashed) {
							assertArrayEquals(preHash, whole, "pre-hash match, " + caseName);
						}
					}
				}
			}
		}
	}

	@Test
	void partZeroThatFailsBeforeItsBodyIsReadIsRetriedWithTheSameBytes() throws Exception {
		for (final long partSize : new long[]{5_500_000L, 6L * 1024 * 1024
		}) {
			final byte[] singlePut = emit(item("failed-part", SIZE, false));
			final byte[] whole = multipartBytes(item("failed-part", SIZE, false), partSize, true, true, false,
							new ArrayList<>());
			assertArrayEquals(singlePut, whole, "partSize=" + partSize);
		}
	}

	@Test
	void partOneRetriedAfterAPartialEmissionIsResentWithTheSameBytes() throws Exception {
		for (final long partSize : new long[]{5_500_000L, 6L * 1024 * 1024
		}) {
			final byte[] singlePut = emit(item("retried-part", SIZE, false));
			final byte[] whole = multipartBytes(item("retried-part", SIZE, false), partSize, true, false, true,
							new ArrayList<>());
			assertArrayEquals(singlePut, whole, "partSize=" + partSize);
		}
	}

	@Test
	void singlePutRetriedBeforeAndAfterAPartialEmissionKeepsItsBytes() throws Exception {
		final byte[] reference = emit(item("single-put-retry", SMALL_SIZE, false));

		final DataItemImpl beforeEmission = item("single-put-retry", SMALL_SIZE, false);
		final var beforeOp = single(beforeEmission);
		beforeOp.result();
		beforeOp.reset();
		assertArrayEquals(reference, emit(beforeEmission), "retry before emission");

		final DataItemImpl afterEmission = item("single-put-retry", SMALL_SIZE, false);
		final var afterOp = single(afterEmission);
		afterEmission.position(0);
		afterEmission.read(ByteBuffer.allocate(70_000));
		afterOp.result();
		afterOp.reset();
		afterEmission.reset();
		assertArrayEquals(reference, emit(afterEmission), "retry after partial emission");
	}

	@Test
	void slicesOfAnUnalignedItemMatchTheWholeReadAtAnyPartSize() throws Exception {
		final DataItemImpl whole = item("slices", SIZE, false);
		final byte[] reference = emit(whole);
		for (final long partSize : new long[]{5L * 1024 * 1024, 5_500_000L, 6_000_000L, 8L * 1024 * 1024
		}) {
			final List<byte[]> pieces = new ArrayList<>();
			for (long from = 0; from < SIZE; from += partSize) {
				final long len = Math.min(partSize, SIZE - from);
				pieces.add(emit(whole.slice(from, len)));
			}
			assertArrayEquals(reference, concat(pieces), "partSize=" + partSize);
		}
		final long from = 3_000_000L;
		final long len = 4_000_000L;
		final byte[] nested = emit(whole.slice(from, len).slice(1_234_567L, 2_000_000L));
		assertArrayEquals(Arrays.copyOfRange(reference, (int) (from + 1_234_567L), (int) (from + 1_234_567L + 2_000_000L)),
						nested, "slice of a slice");
	}

	@Test
	void renamingAnItemAfterItsStampIsLatchedKeepsItsBytes() throws Exception {
		final byte[] reference = emit(item("rec", SMALL_SIZE, false));

		final DataItemImpl recycled = item("rec", SMALL_SIZE, false);
		final var op = single(recycled);
		final byte[] first = emit(recycled);
		op.result();
		op.reset();
		final byte[] second = emit(recycled);
		assertArrayEquals(reference, first, "first write");
		assertArrayEquals(first, second, "recycled CREATE");

		for (final String newName : new String[]{"atmosObjId0123", "ver~v1"
		}) {
			final DataItemImpl renamed = item(newName.startsWith("ver") ? "ver" : "atm", SMALL_SIZE, false);
			final var renamedOp = single(renamed);
			final byte[] before = emit(renamed);
			renamed.name(newName);
			renamedOp.result();
			renamedOp.reset();
			assertArrayEquals(before, emit(renamed), "response-handler rename to " + newName);
		}
	}

	@Test
	void itemsFileUpdateRowKeepsTheBaseBytes() throws Exception {
		final DataItemImpl update = new DataItemImpl("/bucket/fil,1234abcd,300000,0/");
		update.dataInput(input(false));
		new DataOperationImpl<>(0, OpType.UPDATE, update, null, null, null, null, 0);
		assertEquals(BASE_ITEMS_FILE_UPDATE_SHA256, sha256(emit(update)), "name=" + update.name());
	}

	@Test
	void renameBeforeFirstEmissionKeepsTheBaseBytes() throws Exception {
		final DataItemImpl renamed = item("ctorName", SMALL_SIZE, false);
		renamed.name("userName");
		assertEquals(BASE_RENAME_BEFORE_EMISSION_SHA256, sha256(emit(renamed)));
	}

	@Test
	void serializedItemsReadBackTheirOwnBytes() throws Exception {
		final byte[] reference = emit(item("serB", SMALL_SIZE, false));
		final DataItemImpl writer = item("serA", SMALL_SIZE, false);
		final DataItemImpl second = item("serB", SMALL_SIZE, false);
		final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		try (ObjectOutputStream oos = new ObjectOutputStream(bytes)) {
			writer.writeExternal(oos);
			second.writeExternal(oos);
		}

		final DataItemImpl reused = new DataItemImpl();
		try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
			reused.readExternal(ois);
			reused.dataInput(input(false));
			emit(reused);
			single(reused).result();
			reused.readExternal(ois);
		}
		assertArrayEquals(reference, emit(reused), "readExternal reuse after a latch");

		final DataItemImpl original = item("serC", SMALL_SIZE, false);
		final DataItemImpl copy = roundTrip(original);
		copy.dataInput(input(false));
		assertArrayEquals(emit(original), emit(copy), "fresh deserialized item");
	}

	private static DataItemImpl roundTrip(final DataItemImpl item) throws IOException, ClassNotFoundException {
		final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		try (ObjectOutputStream oos = new ObjectOutputStream(bytes)) {
			oos.writeObject(item);
		}
		try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
			return (DataItemImpl) ois.readObject();
		}
	}
}

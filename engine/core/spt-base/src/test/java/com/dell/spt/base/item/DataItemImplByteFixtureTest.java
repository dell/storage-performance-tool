package com.dell.spt.base.item;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.dell.spt.base.data.DataInput;
import com.github.akurilov.commons.system.SizeInBytes;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import org.junit.jupiter.api.Test;

/**
 * SHA-256 digests of read output. The ring rows (dedupable=true) were recorded from the v5.17.2 tag, and the
 * stamped rows (dedupable=false) from the stamp-fixed code, as the ticket requires.
 */
class DataItemImplByteFixtureTest {

	private static final String[][] EXPECTED = {
			{"true", "0", "12388", "224b77b5d96aec10a92cff5330bb38a6d31943c8aecf1461be6a6757d0f80821"
			},
			{"true", "5500000", "12388", "617e223477ce91a7bc73afa474d03c25a76d52767e1e8eee49b41899aae54056"
			},
			{"true", "0", "1048576", "05214b259a0a48356f41b82aaaf98eaad3626cde6b50ea20cea278c0fbeea678"
			},
			{"true", "6291456", "3145728", "6ad76ccd33a3f4b1c6b31fc019791ca976666aa050f3dd2fc2dc97f694c7ae35"
			},
			{"false", "0", "12388", "7170496873f4333450ac7c34a39145d30dbcfdc5c52578be6c3b1c7a33015dbf"
			},
			{"false", "5500000", "12388", "424505dd192f4af876a3fe2cea0d0a53d6e5bf8a018979e0f3a590b056d88335"
			},
			{"false", "0", "1048576", "214a2b2b5703c6ac7273fca5b6c15110c94bb92d1d63dadce7365b0f922bd84e"
			},
			{"false", "6291456", "3145728", "a9be3c06e2690d78054c404167d0fde4f22e0bf9c6eb2edecb20150b6304401b"
			},
	};

	@Test
	void readOutputMatchesTheRecordedDigests() throws Exception {
		for (final var row : EXPECTED) {
			final boolean dedupable = Boolean.parseBoolean(row[0]);
			final long offset = Long.parseLong(row[1]);
			final long size = Long.parseLong(row[2]);
			final var input = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes(1 << 20), 16, true, 0.0, dedupable);
			final var item = new DataItemImpl("fixture-object", offset, size);
			item.dataInput(input);
			final var md = MessageDigest.getInstance("SHA-256");
			final var buf = ByteBuffer.allocate(65_536);
			while (item.position() < item.size()) {
				buf.clear();
				buf.limit((int) Math.min(buf.capacity(), item.size() - item.position()));
				md.update(buf.array(), 0, item.read(buf));
			}
			assertEquals(row[3], toHex(md.digest()), "dedupable=" + dedupable + " offset=" + offset + " size=" + size);
		}
	}

	@Test
	void ringRowsHoldTheRecordedDigestOnEveryChannelPath() throws Exception {
		for (final var row : EXPECTED) {
			if (!Boolean.parseBoolean(row[0])) {
				continue;
			}
			final long offset = Long.parseLong(row[1]);
			final long size = Long.parseLong(row[2]);
			final var input = DataInput.instance(null, "7a42d9c483244167", new SizeInBytes(1 << 20), 16, true, 0.0, true);
			assertEquals(row[3], sha256Hex(DataItemImplTargetRatioTest.writeToSocketCapped(
							item(input, offset, size), 4097)), "socket offset=" + offset);
			assertEquals(row[3], sha256Hex(DataItemImplTargetRatioTest.writeToAsyncCapped(
							item(input, offset, size), 15)), "async offset=" + offset);
			assertEquals(row[3], sha256Hex(DataItemImplTargetRatioTest.writeToFile(item(input, offset, size))),
							"file offset=" + offset);
		}
	}

	@Test
	void anUnalignedRingSliceHoldsTheRecordedWholeObjectsBytes() throws Exception {
		final var input = DataInput.instance(null, "7a42d9c483244167", new SizeInBytes(1 << 20), 16, true, 0.0, true);
		final byte[] whole = DataItemImplTargetRatioTest.readAll(item(input, 0L, 1 << 20), 65_536);
		assertEquals("05214b259a0a48356f41b82aaaf98eaad3626cde6b50ea20cea278c0fbeea678", sha256Hex(whole));
		for (final long from : new long[]{4103L, 1L
		}) {
			final int len = 300_000;
			final byte[] expected = java.util.Arrays.copyOfRange(whole, (int) from, (int) from + len);
			final var slice = item(input, 0L, 1 << 20).slice(from, len);
			assertArrayEquals(expected, DataItemImplTargetRatioTest.readAll(slice, 4097), "read, from=" + from);
			assertArrayEquals(expected, DataItemImplTargetRatioTest.writeToSocketCapped(
							item(input, 0L, 1 << 20).slice(from, len), 15), "socket, from=" + from);
			assertArrayEquals(expected, DataItemImplTargetRatioTest.writeToAsyncCapped(
							item(input, 0L, 1 << 20).slice(from, len), 4097), "async, from=" + from);
			assertArrayEquals(expected, DataItemImplTargetRatioTest.writeToFile(
							item(input, 0L, 1 << 20).slice(from, len)), "file, from=" + from);
		}
	}

	private static DataItemImpl item(final DataInput input, final long offset, final long size) {
		final var item = new DataItemImpl("fixture-object", offset, size);
		item.dataInput(input);
		return item;
	}

	private static String sha256Hex(final byte[] bytes) throws Exception {
		return toHex(MessageDigest.getInstance("SHA-256").digest(bytes));
	}

	private static String toHex(final byte[] bytes) {
		final var sb = new StringBuilder();
		for (final byte b : bytes) {
			sb.append(String.format("%02x", b));
		}
		return sb.toString();
	}
}

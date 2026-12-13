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
 * stamped rows (dedupable=false) from the stamp-fixed code, as the ticket requires. The compressibility rows were
 * recorded from v5.17.4.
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

	/**
	 * Compressibility rows, recorded from the published v5.17.4 engine image: {compressibility, dedupable, layer,
	 * offset, size, SHA-256 of the read output}. Without a ratio, data at a compressibility level must stay
	 * byte-identical to the release. 25, 50 and 75 % give a whole number of 8-byte words per chunk; 33 and 90 % also
	 * write a partial word.
	 */
	private static final String[][] COMPRESSIBLE_V5174 = {
			{"25.0", "true", "0", "0", "12388", "65a4608cdef6f8b233868aec87bc5535bfd35033d280e3beed2609bae41eedae"
			},
			{"25.0", "true", "0", "5500000", "12388", "0e7f65da5b840ca56de1aa7ac1150ce1a2c2a556b9065a3d559eafbb2e20dfad"
			},
			{"25.0", "true", "0", "0", "1048576", "031bfbc12095c929b5af236ecee1ae8a8228db4e1f12eb5246f49602c8b0ef70"
			},
			{"25.0", "true", "0", "6291456", "3145728", "c5f66de488452ae41291ac5f3e7ee1121f886939ad11422bdc7ca7749db54362"
			},
			{"25.0", "false", "0", "0", "12388", "44828faec594addb11552fc53c91461a4761527a5967b65a8069c481e267a54e"
			},
			{"25.0", "false", "0", "5500000", "12388", "6acaf0245bb4bdc0baf5f726b006a7745f6967d440e69a2a953046c6d9b4bf40"
			},
			{"25.0", "false", "0", "0", "1048576", "0233f2836c130e77a0201758a534978f1e018d102539e95605e680969dc79d96"
			},
			{"25.0", "false", "0", "6291456", "3145728", "2bd83213537c4b1e5f18d3f1307e6325dc7bf760551caabad6a207d93886c219"
			},
			{"33.0", "true", "0", "0", "12388", "16ed7f70f8c55c0f0b98ca40ed4f36a7a4111372ed471b5dd652ef05273c5e87"
			},
			{"33.0", "true", "0", "5500000", "12388", "252286fc4124500e617f283c52ea0d4725309b822fc41310247fbe778fd6f4d4"
			},
			{"33.0", "true", "0", "0", "1048576", "d4a31833b992ff0326efea7559c2d5a8eca82af66ed19cd5940957148fab5e28"
			},
			{"33.0", "true", "0", "6291456", "3145728", "61ed926185dea5073de4ec1294105e828f506777d05bf7f36663cedd04e5dbb3"
			},
			{"33.0", "false", "0", "0", "12388", "9fead623a6c4b1e237a7463637f529c8bdfc3c20547d3d4ff2927ff52537b8dd"
			},
			{"33.0", "false", "0", "5500000", "12388", "e4ac76bd541384aa39be451e3500ac74e17f88b6f5cfda9cf133537e057366fa"
			},
			{"33.0", "false", "0", "0", "1048576", "29223a501b349c2aa96cbca7e79860fe2f1d1b6d686185c21257135143e31a86"
			},
			{"33.0", "false", "0", "6291456", "3145728", "f6d6c618872b6bf7340c0a580bd6d038cd03a73888e81990e6cc295630ebec93"
			},
			{"50.0", "true", "0", "0", "12388", "01c1b499c13175637e0a87575cae432974ce6e06c4050dd36553bdac31942bc4"
			},
			{"50.0", "true", "0", "5500000", "12388", "f782bbc6e8bbc085a5754a38fca308b3ec0c8b94522204727a10c43dc607b291"
			},
			{"50.0", "true", "0", "0", "1048576", "55043bf80741e3c43651267fdf41e76ad35cfb82236229221251191bc887d7a8"
			},
			{"50.0", "true", "0", "6291456", "3145728", "e8bf3136b39a26dce6fe7b841806715192e5975291178efd2c9be7c548e5e6df"
			},
			{"50.0", "false", "0", "0", "12388", "22c6a56713551bcc6eead3b57ea72646e67255289ca1609feb7f6231bfba6e84"
			},
			{"50.0", "false", "0", "5500000", "12388", "c348b01f3a9009cb78eb14370d7baad27e1e87719777bd2a51d6c306b52cb43d"
			},
			{"50.0", "false", "0", "0", "1048576", "7afac8e3b5e7f8629a1d05e2c38ab23935dfc6c45aff7c45a0139a8bae3a3986"
			},
			{"50.0", "false", "0", "6291456", "3145728", "78a17340e7a8e090cedede7e6b631b71662afeb14c460a221b1eae5a7da207a4"
			},
			{"75.0", "true", "0", "0", "12388", "e3d630f8519d34d5f49fc82b729d3e9077b123679fcd822f8af1e8f1199ecb15"
			},
			{"75.0", "true", "0", "5500000", "12388", "1359a0c366cf50488619fe4415761710a8a679b1b9d7484a2f976e2f1ce71fbf"
			},
			{"75.0", "true", "0", "0", "1048576", "940495011bc81ed1227c0d7cc89f077aad37ebe0ad7e6108706dc985f987f5dc"
			},
			{"75.0", "true", "0", "6291456", "3145728", "075fb25577e3ecf0dbd045738af175f8592b142229e788350627ccfe1575caf7"
			},
			{"75.0", "false", "0", "0", "12388", "f7bb2ce1113104b21e5da0e1566c896709baa70d6a6b27c25c88a84c14d80e70"
			},
			{"75.0", "false", "0", "5500000", "12388", "055f194264c20890a6eda9263798ac04dde63d5fc481dd9d7951502edc9f892f"
			},
			{"75.0", "false", "0", "0", "1048576", "259fb82ed3e570d20904da982880c21206ec159399efdc2c6adbd55483a6fd7e"
			},
			{"75.0", "false", "0", "6291456", "3145728", "eb015917b31f9f9849f3dd6de0680b65081da818b105b5a2f46f381c7671b889"
			},
			{"90.0", "true", "0", "0", "12388", "bf051f447c6835008100835641637775f25d68951c3e28b4434dfdcaa6054f6f"
			},
			{"90.0", "true", "0", "5500000", "12388", "fc41bf8d7b49719d5635fb5115a73187db3d70fa89916a9449af11be237399c7"
			},
			{"90.0", "true", "0", "0", "1048576", "8bff984dc1eeb59b2084551c956ac4999e52388e71201ecb9f379d5636e40507"
			},
			{"90.0", "true", "0", "6291456", "3145728", "d8257b6bc3ebba962885b47ece46a1492eab971ff595d0e8371dc394d3efdabd"
			},
			{"90.0", "false", "0", "0", "12388", "c2f41ba920919e0ca7890602d9d8199c40b4314dad22c658f256b478290323f5"
			},
			{"90.0", "false", "0", "5500000", "12388", "276da2839c32963a35d1a950cabcfe7eb148d03f190c90bddd3a9ea55fdfdf8c"
			},
			{"90.0", "false", "0", "0", "1048576", "bd2f00e183e70cb6472c8876a87e748d92078136835d9f0123fc70badfaeea35"
			},
			{"90.0", "false", "0", "6291456", "3145728", "69fda1b5b48608551058461c68ff6e40dbe0064f4c74c1f9a9bb1f947955945f"
			},
			{"100.0", "true", "0", "0", "12388", "1fa062a237ffb2c7c3556d3bed19efb263369ab243c1793d6af4c6bd50d1f376"
			},
			{"100.0", "true", "0", "5500000", "12388", "1fa062a237ffb2c7c3556d3bed19efb263369ab243c1793d6af4c6bd50d1f376"
			},
			{"100.0", "true", "0", "0", "1048576", "30e14955ebf1352266dc2ff8067e68104607e750abb9d3b36582b8af909fcb58"
			},
			{"100.0", "true", "0", "6291456", "3145728", "bbd05cf6097ac9b1f89ea29d2542c1b7b67ee46848393895f5a9e43fa1f621e5"
			},
			{"100.0", "false", "0", "0", "12388", "25b1016a12c7d215a72014fbcb4fb1b2978d4fd45eee15cd9df848ee58e760f1"
			},
			{"100.0", "false", "0", "5500000", "12388", "cea71398c26016e3a631d95a82d6777b2e8ba67982b61fdfb8ac7cab0269fa5c"
			},
			{"100.0", "false", "0", "0", "1048576", "9b3bfeca5720462bcd7b92fe6685fa1140861e9b4af347e0ec00338991476837"
			},
			{"100.0", "false", "0", "6291456", "3145728", "4cde644ebced6a892abcc83de68b5d5cea1056ab56c106b46a843484005b6daf"
			},
			{"50.0", "true", "1", "0", "1048576", "08e92c3b04b15f696dd0bec5a9ff0a22d28876ba8b5ae64b727d2550403227b3"
			},
			{"50.0", "false", "1", "0", "1048576", "24c1360e0da8e66c87c01c60f431437ceadae480762befaf39767917b6dd06cf"
			},
			{"90.0", "true", "1", "0", "1048576", "fefa704134d1f21151f42e14454cbe2496f7189987341e46351766da5864332a"
			},
			{"90.0", "false", "1", "0", "1048576", "88530f9ccaccfce9c54c8d21b347be6b1d97c1bde9b11221c00b1499b68060b0"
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
	void compressibleOutputMatchesTheV5174Digests() throws Exception {
		for (final var row : COMPRESSIBLE_V5174) {
			final double compressibility = Double.parseDouble(row[0]);
			final boolean dedupable = Boolean.parseBoolean(row[1]);
			final int layer = Integer.parseInt(row[2]);
			final long offset = Long.parseLong(row[3]);
			final long size = Long.parseLong(row[4]);
			final var input = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes(1 << 20), 16, true, compressibility, dedupable);
			final String what = "compressibility=" + compressibility + " dedupable=" + dedupable + " layer=" + layer
							+ " offset=" + offset + " size=" + size;
			assertEquals(row[5], sha256Hex(DataItemImplTargetRatioTest.readAll(
							DataItemImplTargetRatioTest.item(input, "fixture-object", offset, size, layer), 65_536)), "read, " + what);
			assertEquals(row[5], sha256Hex(DataItemImplTargetRatioTest.writeToSocketCapped(
							DataItemImplTargetRatioTest.item(input, "fixture-object", offset, size, layer), 4097)), "socket, " + what);
			assertEquals(row[5], sha256Hex(DataItemImplTargetRatioTest.writeToAsyncCapped(
							DataItemImplTargetRatioTest.item(input, "fixture-object", offset, size, layer), 15)), "async, " + what);
			assertEquals(row[5], sha256Hex(DataItemImplTargetRatioTest.writeToFile(
							DataItemImplTargetRatioTest.item(input, "fixture-object", offset, size, layer))), "file, " + what);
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

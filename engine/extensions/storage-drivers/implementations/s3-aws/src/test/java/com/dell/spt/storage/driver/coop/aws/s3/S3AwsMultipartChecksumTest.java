package com.dell.spt.storage.driver.coop.aws.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.integrity.IntegrityMetadata;
import com.dell.spt.base.integrity.IntegrityMetadataCodec;
import com.dell.spt.storage.driver.coop.aws.s3.S3AwsMultipartTimingTest.MultipartStub;
import com.dell.spt.storage.driver.coop.aws.s3.S3AwsMultipartTimingTest.MultipartStub.ReceivedRequest;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.system.SizeInBytes;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Checksums on {@code s3-aws} multipart uploads, against a loopback S3 that decodes each part's
 * {@code aws-chunked} body and returns the part's checksum as AWS does. With {@code storage.checksum}
 * enabled, each part carries a checksum of the upload's algorithm, which the client computes over the
 * part, and the completion lists each part's returned checksum: AWS and SeaweedFS refuse a completion
 * whose parts' checksums do not match the upload's algorithm.
 *
 * <p>A whole-object SHA-256 on a PUT large enough for the CRT client to send as a multipart upload of
 * its own would become a full-object SHA-256, which SHA-256 does not support; there the client
 * computes a checksum per part instead.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class S3AwsMultipartChecksumTest {

	private static final int PART_SIZE = 1024;
	private static final int PARTS = 3;
	private static final long RESULT_TIMEOUT_SECONDS = 30;
	/** The smallest part size the CRT client takes, set as its minimum so that the PUT tests stay small. */
	private static final long CRT_MINIMUM_PART_SIZE = 5L * 1024 * 1024;
	private static final Pattern COMPLETED_PART = Pattern.compile("<Part>(.*?)</Part>", Pattern.DOTALL);
	private static final Pattern PART_NUMBER = Pattern.compile("<PartNumber>(\\d+)</PartNumber>");
	private static final Pattern PART_CHECKSUM = Pattern.compile("<(Checksum[A-Z0-9]+)>([^<]*)</Checksum[A-Z0-9]+>");

	/** The configured algorithms, with the trailer each part carries and its completion element. */
	enum Algorithm {
		CRC32("crc32", "x-amz-checksum-crc32", "ChecksumCRC32"), CRC32C("crc32c", "x-amz-checksum-crc32c", "ChecksumCRC32C"), SHA1("sha1", "x-amz-checksum-sha1", "ChecksumSHA1"), SHA256("sha256", "x-amz-checksum-sha256", "ChecksumSHA256"), CRC64_NVME("crc64-nvme", "x-amz-checksum-crc64nvme", "ChecksumCRC64NVME");

		final String configName;
		final String trailer;
		final String completionElement;

		Algorithm(final String configName, final String trailer, final String completionElement) {
			this.configName = configName;
			this.trailer = trailer;
			this.completionElement = completionElement;
		}

		/** The base64 checksum of {@code payload}, as S3 encodes it. */
		String checksum(final byte[] payload) throws Exception {
			final byte[] value = switch (this) {
			case CRC32 -> {
				final var crc = new CRC32();
				crc.update(payload);
				yield ByteBuffer.allocate(4).putInt((int) crc.getValue()).array();
			}
			case CRC32C -> {
				final var crc = new CRC32C();
				crc.update(payload);
				yield ByteBuffer.allocate(4).putInt((int) crc.getValue()).array();
			}
			case SHA1 -> MessageDigest.getInstance("SHA-1").digest(payload);
			case SHA256 -> MessageDigest.getInstance("SHA-256").digest(payload);
			case CRC64_NVME -> ByteBuffer.allocate(8).putLong(crc64Nvme(payload)).array();
			};
			return Base64.getEncoder().encodeToString(value);
		}
	}

	private final MultipartStub stub = new MultipartStub();
	private final LinkedBlockingQueue<Operation<?>> results = new LinkedBlockingQueue<>();
	private S3AwsStorageDriver<DataItem, Operation<DataItem>> driver;

	@TempDir
	Path home;

	@AfterEach
	void stop() throws Exception {
		try {
			if (driver != null) {
				driver.close();
			}
		} finally {
			stub.close();
		}
	}

	/**
	 * Each part carries a checksum of the configured algorithm, computed over the part, and the
	 * completion lists each part's returned checksum under that algorithm's element.
	 */
	@ParameterizedTest
	@EnumSource(Algorithm.class)
	void eachPartCarriesTheConfiguredAlgorithmAndTheCompletionListsItsChecksum(final Algorithm algorithm) throws Exception {
		stub.partChecksumReply = (name, value) -> value;
		start(checksum(algorithm));

		final var parent = upload("upload-" + algorithm.configName);

		assertEquals(Operation.Status.SUCC, parent.status(), parent::toString);
		assertEquals(algorithm.name().replace("_", ""), stub.receivedInitiations.get(0).header("x-amz-checksum-algorithm"));
		final var partChecksums = partChecksums(algorithm);
		assertEquals(PARTS, partChecksums.size(), stub.receivedParts::toString);
		assertEquals(List.of(completion(partChecksums, algorithm)), stub.completionBodies.stream().map(S3AwsMultipartChecksumTest::completedParts).toList());
	}

	/** A target that returns no part checksum gets the completion it gets today, which it completes. */
	@Test
	void aTargetThatReturnsNoPartChecksumGetsPartsListedByETagAlone() throws Exception {
		start(checksum(Algorithm.SHA256));

		final var parent = upload("no-reply");

		assertEquals(Operation.Status.SUCC, parent.status(), parent::toString);
		assertEquals(PARTS, partChecksums(Algorithm.SHA256).size(), "each part still carries its checksum");
		assertEquals(List.of(etagsOnly()), stub.completionBodies.stream().map(S3AwsMultipartChecksumTest::completedParts).toList());
	}

	/** A blank returned checksum is not listed. */
	@ParameterizedTest
	@ValueSource(strings = {"", "   "
	})
	void aBlankReturnedChecksumIsNotListed(final String blank) throws Exception {
		stub.partChecksumReply = (name, value) -> blank;
		start(checksum(Algorithm.CRC32C));

		final var parent = upload("blank-reply");

		assertEquals(Operation.Status.SUCC, parent.status(), parent::toString);
		assertEquals(List.of(etagsOnly()), stub.completionBodies.stream().map(S3AwsMultipartChecksumTest::completedParts).toList());
	}

	/** A part refused once and retried is listed once, with the retry's checksum. */
	@Test
	void aRetriedPartIsListedWithTheRetrysChecksum() throws Exception {
		stub.failPart = n -> n == 1;
		stub.partChecksumReply = (name, value) -> value;
		start(checksum(Algorithm.SHA256));

		final var parent = upload("retried-part");

		assertEquals(Operation.Status.SUCC, parent.status(), parent::toString);
		assertEquals(PARTS + 1, stub.receivedParts.size(), stub.receivedParts::toString);
		final var partChecksums = partChecksums(Algorithm.SHA256);
		assertEquals(PARTS, partChecksums.size());
		assertEquals(List.of(completion(partChecksums, Algorithm.SHA256)), stub.completionBodies.stream().map(S3AwsMultipartChecksumTest::completedParts).toList());
	}

	/**
	 * With checksums off, the requests are those of today: no algorithm on the initiation, the
	 * client's default CRC32 on each part, and no part checksum in the completion even when the
	 * target returns one.
	 */
	@Test
	void withChecksumsOffTheRequestsAreUnchanged() throws Exception {
		stub.partChecksumReply = (name, value) -> value;
		start(Map.of());

		final var parent = upload("checksums-off");

		assertEquals(Operation.Status.SUCC, parent.status(), parent::toString);
		assertNull(stub.receivedInitiations.get(0).header("x-amz-checksum-algorithm"));
		for (final var part : stub.receivedParts) {
			assertEquals("x-amz-checksum-crc32", part.header("x-amz-trailer"), part::toString);
		}
		assertEquals(List.of(etagsOnly()), stub.completionBodies.stream().map(S3AwsMultipartChecksumTest::completedParts).toList());
	}

	/**
	 * A write-verify PUT with a SHA-256 checksum at or below the CRT client's minimum part size is
	 * one PUT that carries the whole object's SHA-256, as today.
	 */
	@ParameterizedTest
	@ValueSource(longs = {1024 * 1024, CRT_MINIMUM_PART_SIZE
	})
	void aWriteVerifyPutAtOrBelowTheCrtMinimumPartSizeCarriesTheWholeObjectSha256(final long size) throws Exception {
		stub.refuseFullObjectSha256 = true;
		start(crtMinimumPartSize(checksum(Algorithm.SHA256)));

		final var item = item("whole-" + size, size);
		final var digest = sha256(item);
		final var put = put(item, digest);

		assertEquals(Operation.Status.SUCC, put.status(), put::toString);
		assertEquals(List.of(), stub.receivedInitiations);
		assertEquals(1, stub.receivedObjectPuts.size());
		assertEquals(Base64.getEncoder().encodeToString(digest), stub.receivedObjectPuts.get(0).header("x-amz-checksum-sha256"));
	}

	/**
	 * A write-verify PUT with a SHA-256 checksum above the CRT client's minimum part size, which the
	 * client sends as a multipart upload, asks for SHA-256 checksums per part, not a full-object
	 * SHA-256, which a conforming target refuses.
	 */
	@Test
	void aWriteVerifyPutAboveTheCrtMinimumPartSizeAsksForChecksumsPerPart() throws Exception {
		stub.refuseFullObjectSha256 = true;
		stub.partChecksumReply = (name, value) -> value;
		start(crtMinimumPartSize(checksum(Algorithm.SHA256)));

		final var item = item("split", CRT_MINIMUM_PART_SIZE + 1);
		final var put = put(item, sha256(item));

		assertEquals(Operation.Status.SUCC, put.status(), put::toString);
		assertEquals(1, stub.receivedInitiations.size(), stub.receivedInitiations::toString);
		final var initiation = stub.receivedInitiations.get(0);
		assertEquals("SHA256", initiation.header("x-amz-checksum-algorithm"), initiation::toString);
		assertFalse("full_object".equalsIgnoreCase(initiation.header("x-amz-checksum-type")), initiation::toString);
		assertTrue(stub.receivedParts.size() >= 2, stub.receivedParts::toString);
		partChecksums(Algorithm.SHA256);
		assertEquals(1, stub.completions.get());
	}

	/** Each part's checksum by part number, checked against the part's payload. */
	private Map<Integer, String> partChecksums(final Algorithm algorithm) throws Exception {
		final Map<Integer, String> checksums = new HashMap<>();
		for (final ReceivedRequest part : stub.receivedParts) {
			assertEquals(algorithm.trailer, part.header("x-amz-trailer"), part::toString);
			final var checksum = part.trailers().get(algorithm.trailer);
			assertEquals(algorithm.checksum(part.payload()), checksum, "the part's checksum is over its payload: " + part);
			checksums.put(part.partNumber(), checksum);
		}
		return checksums;
	}

	/** The completion entries of {@code body}: each part's number, ETag and checksum elements. */
	private static List<Map<String, String>> completedParts(final String body) {
		final List<Map<String, String>> parts = new ArrayList<>();
		final var part = COMPLETED_PART.matcher(body);
		while (part.find()) {
			final Map<String, String> entry = new LinkedHashMap<>();
			final var number = PART_NUMBER.matcher(part.group(1));
			assertTrue(number.find(), part.group(1));
			entry.put("PartNumber", number.group(1));
			final var checksum = PART_CHECKSUM.matcher(part.group(1));
			while (checksum.find()) {
				entry.put(checksum.group(1), checksum.group(2));
			}
			parts.add(entry);
		}
		return parts;
	}

	private static List<Map<String, String>> completion(final Map<Integer, String> partChecksums, final Algorithm algorithm) {
		final List<Map<String, String>> parts = new ArrayList<>();
		for (var n = 1; n <= PARTS; n++) {
			parts.add(Map.of("PartNumber", String.valueOf(n), algorithm.completionElement, partChecksums.get(n)));
		}
		return parts;
	}

	private static List<Map<String, String>> etagsOnly() {
		final List<Map<String, String>> parts = new ArrayList<>();
		for (var n = 1; n <= PARTS; n++) {
			parts.add(Map.of("PartNumber", String.valueOf(n)));
		}
		return parts;
	}

	private static Map<String, Object> checksum(final Algorithm algorithm) {
		return Map.of("storage-checksum-enabled", true, "storage-checksum-algorithm", algorithm.configName);
	}

	private static Map<String, Object> crtMinimumPartSize(final Map<String, Object> overrides) {
		final Map<String, Object> merged = new HashMap<>(overrides);
		merged.put("storage-crt-minimumPartSizeBytes", CRT_MINIMUM_PART_SIZE);
		return merged;
	}

	@SuppressWarnings("unchecked")
	private void start(final Map<String, Object> overrides) throws Exception {
		final var storage = S3AwsMergedConfig.create(home, stub.port(), overrides).configVal("storage");
		driver = (S3AwsStorageDriver<DataItem, Operation<DataItem>>) new S3AwsStorageDriverFactory<DataItem, Operation<DataItem>>()
						.create("s3-aws-multipart-checksum",
										DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("64KB"), 16, false), storage, false, 16);
		driver.operationResultOutput(new ResultOutput(results));
		driver.start();
	}

	/** Uploads {@code name} in {@link #PARTS} parts and returns the parent's last result. */
	private Operation<?> upload(final String name) throws Exception {
		final DataItem item = item(name, (long) PARTS * PART_SIZE);
		assertTrue(driver.put(new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", S3AwsDriverHarness.CREDENTIAL, null, 0, PART_SIZE)));
		final List<Operation<?>> upload = new ArrayList<>();
		while (true) {
			final var result = results.poll(RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertNotNull(result, () -> "the upload did not finish: " + upload);
			upload.add(result);
			if (result instanceof CompositeDataOperation<?> composite
							&& (composite.allSubOperationsDone() || result.status() != Operation.Status.SUCC)) {
				return result;
			}
		}
	}

	/** PUTs {@code item} with write-verify metadata of {@code digest} and returns its result. */
	private Operation<?> put(final DataItem item, final byte[] digest) throws Exception {
		final var op = new DataOperationImpl<DataItem>(0, OpType.CREATE, item, null, "/bucket", S3AwsDriverHarness.CREDENTIAL, null, 0);
		op.integrityMetadata(new IntegrityMetadata(
						IntegrityMetadataCodec.VERSION_1, IntegrityMetadataCodec.ALGORITHM_SHA256, HexFormat.of().formatHex(digest), item.size()));
		assertTrue(driver.put(op));
		final var result = results.poll(RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
		assertNotNull(result, "the PUT did not finish");
		return result;
	}

	private static DataItem item(final String name, final long size) throws Exception {
		final DataItem item = new DataItemImpl(name, 0, size);
		item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
		return item;
	}

	/** The SHA-256 of {@code item}'s content. */
	private static byte[] sha256(final DataItem item) throws Exception {
		final var digest = MessageDigest.getInstance("SHA-256");
		final var buffer = ByteBuffer.allocate(64 * 1024);
		item.position(0);
		long remaining = item.size();
		while (remaining > 0) {
			buffer.clear();
			buffer.limit((int) Math.min(buffer.capacity(), remaining));
			final var read = item.read(buffer);
			assertTrue(read > 0, "the item's content ended early");
			buffer.flip();
			digest.update(buffer);
			remaining -= read;
		}
		item.position(0);
		return digest.digest();
	}

	/** CRC-64/NVME: reflected polynomial 0x9a6c9329ac4bc9b5, initial value and final XOR all ones. */
	private static long crc64Nvme(final byte[] payload) {
		long crc = -1L;
		for (final byte b : payload) {
			crc ^= b & 0xffL;
			for (var bit = 0; bit < 8; bit++) {
				crc = (crc & 1) != 0 ? (crc >>> 1) ^ 0x9a6c9329ac4bc9b5L : crc >>> 1;
			}
		}
		return ~crc;
	}

	private static final class ResultOutput implements Output<Operation<DataItem>> {

		private final LinkedBlockingQueue<Operation<?>> results;

		ResultOutput(final LinkedBlockingQueue<Operation<?>> results) {
			this.results = results;
		}

		@Override
		public boolean put(final Operation<DataItem> value) {
			return results.offer(value);
		}

		@Override
		public int put(final List<Operation<DataItem>> values, final int from, final int to) {
			for (var i = from; i < to; i++) {
				results.offer(values.get(i));
			}
			return to - from;
		}

		@Override
		public int put(final List<Operation<DataItem>> values) {
			return put(values, 0, values.size());
		}

		@Override
		public Input<Operation<DataItem>> getInput() {
			return null;
		}

		@Override
		public void close() {}
	}
}

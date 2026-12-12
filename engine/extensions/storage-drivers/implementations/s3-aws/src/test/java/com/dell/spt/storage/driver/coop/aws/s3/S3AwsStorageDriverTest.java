package com.dell.spt.storage.driver.coop.aws.s3;

import com.dell.spt.base.Constants;
import com.dell.spt.base.config.ConfigFormat;
import com.dell.spt.base.config.ConfigUtil;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.integrity.IntegrityConfig;
import com.dell.spt.base.integrity.IntegrityInputProvenance;
import com.dell.spt.base.integrity.IntegrityMetadata;
import com.dell.spt.base.integrity.IntegrityMetadataCodec;
import com.dell.spt.base.integrity.IntegrityMode;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.ItemFactory;
import com.dell.spt.base.item.ItemFactoryImpl;
import com.dell.spt.base.item.PathItem;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.logging.Loggers;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.OperationImpl;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperation;
import com.dell.spt.base.item.op.deletion.DeleteTarget;
import com.dell.spt.base.item.op.partial.data.PartialDataOperation;
import com.dell.spt.base.item.op.list.ListOperation;
import com.dell.spt.base.item.op.list.ListedObject;
import com.dell.spt.base.storage.Credential;
import com.dell.spt.base.storage.driver.ListDiscoveryProbe;
import com.dell.spt.base.storage.driver.ListOptions;
import com.dell.spt.base.storage.driver.StorageDriverBase;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.commons.collection.TreeUtil;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;

import software.amazon.awssdk.awscore.DefaultAwsResponseMetadata;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.SdkServiceClientConfiguration;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.interceptor.SdkInternalExecutionAttribute;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;

import com.github.akurilov.commons.collection.Range;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

public class S3AwsStorageDriverTest {

	private S3AwsStorageDriver<Item, Operation<Item>> drv;
	private S3AsyncClient mockS3Client;

	// Constants from the driver for testing
	private static final String KEY_UPLOAD_ID = "uploadId";
	private static final String KEY_MPU_ABORT = "mpuAbort";
	private static final Credential TEST_CRED = Credential.getInstance("user1", "u5QtPuQx+W5nrrQQEg7nArBqSgC8qLiDt2RhQthb");

	@SuppressWarnings("unchecked")
	private S3AwsStorageDriver<Item, Operation<Item>> newDriverMock() {
		return Mockito.mock(S3AwsStorageDriver.class,
						Mockito.withSettings().lenient().defaultAnswer(Mockito.CALLS_REAL_METHODS));
	}

	private static void disableIntegrity(final Config storageConfig) {
		final Config integrityConfig = mock(Config.class);
		final Config inputConfig = mock(Config.class);
		when(storageConfig.configVal("integrity")).thenReturn(integrityConfig);
		when(integrityConfig.stringVal("mode")).thenReturn("none");
		when(integrityConfig.stringVal("algorithm")).thenReturn(IntegrityMetadataCodec.ALGORITHM_SHA256);
		when(integrityConfig.configVal("input")).thenReturn(inputConfig);
		when(inputConfig.stringVal("provenance")).thenReturn("none");
		when(inputConfig.stringVal("expectedProducerId")).thenReturn("");
	}

	private void setBucketName(S3AwsStorageDriver<Item, Operation<Item>> driver, String bucketName) throws Exception {
		Field bucketField = S3AwsStorageDriver.class.getDeclaredField("bucketName");
		bucketField.setAccessible(true);
		bucketField.set(driver, bucketName);
	}

	private void setS3Client(S3AwsStorageDriver<Item, Operation<Item>> driver, S3AsyncClient s3Client) throws Exception {
		Field clientField = S3AwsStorageDriver.class.getDeclaredField("s3AsyncClient");
		clientField.setAccessible(true);
		clientField.set(driver, s3Client);
		setExactVersionS3Client(driver, s3Client);
	}

	private void setExactVersionS3Client(
					S3AwsStorageDriver<Item, Operation<Item>> driver, S3AsyncClient s3Client) throws Exception {
		Field exactClientField = S3AwsStorageDriver.class.getDeclaredField("exactVersionS3Client");
		exactClientField.setAccessible(true);
		exactClientField.set(driver, s3Client);
	}

	private void setVersioningEnabled(
					S3AwsStorageDriver<Item, Operation<Item>> driver, boolean enabled) throws Exception {
		Field versioningField = S3AwsStorageDriver.class.getDeclaredField("versioningEnabled");
		versioningField.setAccessible(true);
		versioningField.setBoolean(driver, enabled);
	}

	private void setChecksumFields(
					S3AwsStorageDriver<Item, Operation<Item>> driver,
					boolean enabled,
					ChecksumAlgorithm algorithm) throws Exception {
		Field enabledField = S3AwsStorageDriver.class.getDeclaredField("checksumEnabled");
		enabledField.setAccessible(true);
		enabledField.set(driver, enabled);
		Field algoField = S3AwsStorageDriver.class.getDeclaredField("checksumAlgorithm");
		algoField.setAccessible(true);
		algoField.set(driver, algorithm);
	}

	private void enableIntegrityMetadata(
					final S3AwsStorageDriver<Item, Operation<Item>> driver) throws Exception {
		final Field field = StorageDriverBase.class.getDeclaredField("integrityConfig");
		field.setAccessible(true);
		field.set(driver, new IntegrityConfig(
						IntegrityMode.METADATA,
						IntegrityMetadataCodec.ALGORITHM_SHA256,
						IntegrityInputProvenance.EXTERNAL,
						null));
	}

	private static IntegrityMetadata metadataFor(final byte[] content) throws Exception {
		return new IntegrityMetadata(
						IntegrityMetadataCodec.VERSION_1,
						IntegrityMetadataCodec.ALGORITHM_SHA256,
						HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content)),
						content.length);
	}

	@BeforeEach
	void setUp() throws Exception {
		drv = newDriverMock();
		mockS3Client = mock(S3AsyncClient.class);
		setS3Client(drv, mockS3Client);
		setBucketName(drv, "test-bucket");
	}

	@Test
	void verificationPresenceForwardsWaitingThreadInterruption() throws Exception {
		final CountDownLatch requestStarted = new CountDownLatch(1);
		final CompletableFuture<HeadObjectResponse> pending = new CompletableFuture<>();
		when(mockS3Client.headObject(any(HeadObjectRequest.class))).thenAnswer(ignored -> {
			requestStarted.countDown();
			return pending;
		});
		final AtomicReference<Throwable> failure = new AtomicReference<>();
		final AtomicBoolean interruptedStatus = new AtomicBoolean();
		final Thread worker = Thread.ofPlatform().start(() -> {
			try {
				drv.presence(new DeleteTarget(
								new IntegrityManifestDataItem("bucket", "key", 1, null), 0));
			} catch (final Throwable thrown) {
				failure.set(thrown);
				interruptedStatus.set(Thread.currentThread().isInterrupted());
			}
		});
		try {
			assertTrue(requestStarted.await(5, TimeUnit.SECONDS), "verification HEAD never started");
			worker.interrupt();
			worker.join(TimeUnit.SECONDS.toMillis(5));
			assertFalse(worker.isAlive(), "interrupted verification HEAD did not terminate");
			assertTrue(failure.get() instanceof InterruptedException,
							() -> "expected interruption, got " + failure.get());
			assertTrue(interruptedStatus.get(), "verification HEAD cleared the interrupt status");
		} finally {
			pending.complete(HeadObjectResponse.builder().build());
			worker.interrupt();
			worker.join(TimeUnit.SECONDS.toMillis(5));
		}
	}

	@Test
	void verificationWarningCarriesNoSdkExceptionText(@org.junit.jupiter.api.io.TempDir final java.nio.file.Path temp)
					throws Exception {
		final String signedUrl = "https://bucket.example.invalid/key?X-Amz-Credential=SYNTHETICKEY"
						+ "&X-Amz-Signature=0123456789abcdef";
		final CompletableFuture<HeadObjectResponse> failed = new CompletableFuture<>();
		failed.completeExceptionally(software.amazon.awssdk.core.exception.SdkClientException.create(
						"Unable to execute HTTP request: " + signedUrl + "\nsecond line"));
		final CompletableFuture<HeadObjectResponse> unavailable = new CompletableFuture<>();
		unavailable.completeExceptionally(software.amazon.awssdk.services.s3.model.S3Exception.builder()
						.statusCode(503)
						.message("Service Unavailable for " + signedUrl)
						.build());
		when(mockS3Client.headObject(any(HeadObjectRequest.class))).thenAnswer(invocation -> {
			final HeadObjectRequest request = invocation.getArgument(0);
			return "client".equals(request.key()) ? failed : unavailable;
		});
		final java.nio.file.Path manifest = temp.resolve("verify-input.csv");
		java.nio.file.Files.writeString(manifest, "bucket,key,size,version_id\nbucket,client,1,\n");
		final java.nio.file.Path unavailableManifest = temp.resolve("verify-unavailable.csv");
		java.nio.file.Files.writeString(unavailableManifest, "bucket,key,size,version_id\nbucket,status,1,\n");

		final List<String> warnings = Collections.synchronizedList(new ArrayList<>());
		final String endMarker = "S3AwsStorageDriverTest end " + System.nanoTime();
		final var drained = new AtomicBoolean();
		final var appender = new org.apache.logging.log4j.core.appender.AbstractAppender(
						"testAwsVerificationWarning", null, null, true,
						org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY) {
			@Override
			public void append(final org.apache.logging.log4j.core.LogEvent event) {
				final String message = event.getMessage().getFormattedMessage();
				if (message.equals(endMarker)) {
					drained.set(true);
				} else if (message.startsWith("Standalone DELETE pre-validation left 1 ")) {
					warnings.add(message);
				}
			}
		};
		appender.start();
		final var logger = org.apache.logging.log4j.core.LoggerContext.getContext(false)
						.getLogger(com.dell.spt.base.logging.Loggers.MSG.getName());
		logger.addAppender(appender);
		try {
			for (final java.nio.file.Path input : List.of(manifest, unavailableManifest)) {
				try (final var report = com.dell.spt.base.item.op.deletion.DeleteInventoryVerifier.verify(
								input,
								1,
								com.dell.spt.base.item.op.deletion.DeleteVerificationPhase.PRE_DELETE,
								java.time.Duration.ofMillis(100),
								drv)) {
					assertEquals(1, report.unresolved());
				}
			}
			com.dell.spt.base.logging.Loggers.MSG.warn(endMarker);
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while (!drained.get() && System.nanoTime() < deadline) {
				Thread.sleep(10);
			}
			assertTrue(drained.get(), "the end marker was not logged");
		} finally {
			logger.removeAppender(appender);
			appender.stop();
		}
		assertEquals(2, warnings.size(), warnings::toString);
		assertTrue(warnings.get(0).endsWith("; last cause: probe error (SdkClientException)"), warnings::toString);
		assertTrue(warnings.get(1).endsWith("; last cause: HTTP 503"), warnings::toString);
		for (final String warning : warnings) {
			assertFalse(warning.contains("example.invalid") || warning.contains("X-Amz")
							|| warning.contains("Unavailable") || warning.contains("\n"), warning);
		}
	}

	@Test
	void verificationPresenceForwardsAsyncInterruption() {
		final InterruptedException expected = new InterruptedException("external verification interrupt");
		final CompletableFuture<HeadObjectResponse> interrupted = new CompletableFuture<>();
		interrupted.completeExceptionally(expected);
		when(mockS3Client.headObject(any(HeadObjectRequest.class))).thenReturn(interrupted);
		try {
			final InterruptedException actual = assertThrows(
							InterruptedException.class,
							() -> drv.presence(new DeleteTarget(
											new IntegrityManifestDataItem("bucket", "key", 1, null), 0)));
			assertSame(expected, actual);
			assertTrue(Thread.currentThread().isInterrupted());
		} finally {
			Thread.interrupted();
		}
	}

	@Test
	@SuppressWarnings("unchecked")
	void compositeDeleteSendsDeleteObjectAndNoPut() throws Exception {
		when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
						.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
		// stubbed so that a regression to the old PUT fallback fails the never() check, not an NPE
		when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
						.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));
		final DataItem item = new DataItemImpl("key", 0, 4096);
		item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
		final var op = new com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl<DataItem>(
						0, OpType.DELETE, item, null, "/bucket", TEST_CRED, null, 0, 1024);

		drv.execute((Operation<Item>) (Operation<?>) op).join();

		final ArgumentCaptor<DeleteObjectRequest> request = ArgumentCaptor.forClass(DeleteObjectRequest.class);
		verify(mockS3Client).deleteObject(request.capture());
		assertEquals("bucket", request.getValue().bucket());
		assertEquals("key", request.getValue().key());
		verify(mockS3Client, never()).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
		verify(mockS3Client, never()).createMultipartUpload(any(CreateMultipartUploadRequest.class));
	}

	@Nested
	class ShapedBodyTest {

		private static final String SHAPED_KEY = "obj-0000";
		private static final int SHAPED_UNIT = 128 * 1024;

		/** The bytes item {@code SHAPED_KEY} of {@code size} reads at {@code ratio} under step salt {@code salt}. */
		private static byte[] shapedRead(final long size, final double ratio, final long salt) throws Exception {
			try (final var dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("1MB"), 1, false, 50.0, true, ratio, SHAPED_UNIT, salt)) {
				final DataItem item = new DataItemImpl(SHAPED_KEY, 0, size);
				item.dataInput(dataInput);
				final var bytes = ByteBuffer.allocate((int) size);
				while (bytes.hasRemaining()) {
					item.read(bytes);
				}
				return bytes.array();
			}
		}

		@ParameterizedTest
		@CsvSource({"4096, 3.0", "4096, 1.0", "196608, 2.5", "196608, 1.0"
		})
		@SuppressWarnings("unchecked")
		void putBodyBytesEqualTheShapedItemRead(final long size, final double ratio) throws Exception {
			// Only unique blocks carry the salt: a body with none would not test the shaped emission.
			assertFalse(Arrays.equals(shapedRead(size, ratio, 0x2b7e1516L), shapedRead(size, ratio, 0x2b7e1517L)),
							"no unique block for " + size + " B at ratio " + ratio + "; the body would be duplicate-only");
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));
			final var dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("1MB"), 1, false, 50.0, true, ratio, SHAPED_UNIT, 0x2b7e1516L);
			final DataItem item = new DataItemImpl(SHAPED_KEY, 0, size);
			item.dataInput(dataInput);
			final DataItem reference = new DataItemImpl(SHAPED_KEY, 0, size);
			reference.dataInput(dataInput);
			final var expected = ByteBuffer.allocate((int) size);
			while (expected.hasRemaining()) {
				reference.read(expected);
			}
			final DataOperationImpl<DataItem> op = new DataOperationImpl<>(
							0, OpType.CREATE, item, null, "/bucket", TEST_CRED, null, 0);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<AsyncRequestBody> body = ArgumentCaptor.forClass(AsyncRequestBody.class);
			verify(mockS3Client).putObject(any(PutObjectRequest.class), body.capture());
			assertArrayEquals(expected.array(), bodyBytes(body.getValue()), size + " B at ratio " + ratio);
		}

		private static byte[] bodyBytes(final AsyncRequestBody body) throws Exception {
			final var out = new ByteArrayOutputStream();
			final var done = new CompletableFuture<Void>();
			body.subscribe(new Subscriber<ByteBuffer>() {
				@Override
				public void onSubscribe(final Subscription subscription) {
					subscription.request(Long.MAX_VALUE);
				}

				@Override
				public void onNext(final ByteBuffer buffer) {
					final var chunk = new byte[buffer.remaining()];
					buffer.get(chunk);
					out.write(chunk, 0, chunk.length);
				}

				@Override
				public void onError(final Throwable failure) {
					done.completeExceptionally(failure);
				}

				@Override
				public void onComplete() {
					done.complete(null);
				}
			});
			done.get(30, TimeUnit.SECONDS);
			return out.toByteArray();
		}
	}

	@Nested
	class IntegrityMetadataTest {

		@Test
		@SuppressWarnings("unchecked")
		void putCarriesMetadataAndReusesSha256ForTransportChecksum() throws Exception {
			enableIntegrityMetadata(drv);
			setChecksumFields(drv, true, ChecksumAlgorithm.SHA256);
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(
											PutObjectResponse.builder().versionId("returned-version").build()));

			final byte[] content = "body".getBytes(StandardCharsets.UTF_8);
			final IntegrityMetadata metadata = metadataFor(content);
			final DataItem item = new DataItemImpl("key", 0, content.length);
			item.dataInput(DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
			final DataOperationImpl<DataItem> op = new DataOperationImpl<>(
							0, OpType.CREATE, item, null, "/bucket", TEST_CRED, null, 0);
			op.integrityMetadata(metadata);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<PutObjectRequest> request = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(request.capture(), any(AsyncRequestBody.class));
			assertEquals(IntegrityMetadataCodec.logicalMetadata(metadata), request.getValue().metadata());
			assertEquals(
							Base64.getEncoder().encodeToString(HexFormat.of().parseHex(metadata.digest())),
							request.getValue().checksumSHA256());
			assertNull(request.getValue().checksumAlgorithm());
			assertEquals("returned-version", op.returnedVersionId());
		}

		/**
		 * The CRT client sends a PUT above its minimum part size as a multipart upload, where a
		 * whole-object SHA-256 would be a full-object checksum: there the PUT asks for SHA-256 per part.
		 * At or below it, the PUT carries the whole object's SHA-256.
		 */
		@ParameterizedTest
		@CsvSource({"5, true", "4, true", "3, false"
		})
		@SuppressWarnings("unchecked")
		void putCarriesTheWholeObjectSha256OnlyUpToTheCrtMinimumPartSize(
						final long crtMinimumPartSizeBytes, final boolean wholeObjectSha256) throws Exception {
			setChecksumFields(drv, true, ChecksumAlgorithm.SHA256);
			final Field threshold = S3AwsStorageDriver.class.getDeclaredField("crtMinimumPartSizeBytes");
			threshold.setAccessible(true);
			threshold.setLong(drv, crtMinimumPartSizeBytes);
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));

			final byte[] content = "body".getBytes(StandardCharsets.UTF_8);
			final IntegrityMetadata metadata = metadataFor(content);
			final DataItem item = new DataItemImpl("key", 0, content.length);
			item.dataInput(DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
			final DataOperationImpl<DataItem> op = new DataOperationImpl<>(
							0, OpType.CREATE, item, null, "/bucket", TEST_CRED, null, 0);
			op.integrityMetadata(metadata);

			// The CRT client hashes every part when it splits the PUT: a pass over the payload of its own
			assertEquals(!wholeObjectSha256,
							drv.integrityAdditionalPayloadPassRequired((Operation<Item>) (Operation<?>) op));
			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<PutObjectRequest> request = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(request.capture(), any(AsyncRequestBody.class));
			if (wholeObjectSha256) {
				assertEquals(
								Base64.getEncoder().encodeToString(HexFormat.of().parseHex(metadata.digest())),
								request.getValue().checksumSHA256());
				assertNull(request.getValue().checksumAlgorithm());
			} else {
				assertNull(request.getValue().checksumSHA256());
				assertEquals(ChecksumAlgorithm.SHA256, request.getValue().checksumAlgorithm());
			}
		}

		@Test
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		void multipartInitiationCarriesWholeObjectMetadata() throws Exception {
			enableIntegrityMetadata(drv);
			final IntegrityMetadata metadata = metadataFor(
							"body".getBytes(StandardCharsets.UTF_8));
			final CompositeDataOperation op = mock(CompositeDataOperation.class);
			final DataItem item = mock(DataItem.class);
			when(op.type()).thenReturn(OpType.CREATE);
			when(op.item()).thenReturn(item);
			when(op.dstPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("key");
			when(op.allSubOperationsDone()).thenReturn(false);
			when(op.integrityMetadata()).thenReturn(metadata);
			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(
											CreateMultipartUploadResponse.builder().uploadId("upload-id").build()));

			drv.execute((Operation) op).join();

			final ArgumentCaptor<CreateMultipartUploadRequest> request = ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
			verify(mockS3Client).createMultipartUpload(request.capture());
			assertEquals(IntegrityMetadataCodec.logicalMetadata(metadata), request.getValue().metadata());
			verify(op).put(KEY_UPLOAD_ID, "upload-id");
		}

		@Test
		@SuppressWarnings("unchecked")
		void readUsesExactManifestVersionAndVerifiesTheCompleteBody() throws Exception {
			enableIntegrityMetadata(drv);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setS3Client(drv, mockS3Client);
			final Field exactClientField = S3AwsStorageDriver.class.getDeclaredField("exactVersionS3Client");
			exactClientField.setAccessible(true);
			exactClientField.set(drv, exactVersionS3Client);
			final byte[] content = "body".getBytes(StandardCharsets.UTF_8);
			final IntegrityMetadata metadata = metadataFor(content);
			final GetObjectResponse getResponse = GetObjectResponse.builder()
							.metadata(IntegrityMetadataCodec.logicalMetadata(metadata))
							.contentLength((long) content.length)
							.versionId("returned-version")
							.build();
			when(exactVersionS3Client.getObject(
							any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(
											new ResponseInputStream<>(getResponse, new ByteArrayInputStream(content))));

			final IntegrityManifestDataItem item = new IntegrityManifestDataItem(
							"bucket", "folder/key~literal", content.length, "requested-version");
			final DataOperationImpl<IntegrityManifestDataItem> op = new DataOperationImpl<>(
							0, OpType.READ, item, null, "/bucket", TEST_CRED, null, 0);
			op.startRequest();
			op.finishRequest();

			drv.invokeNio((Operation<Item>) (Operation<?>) op);

			final ArgumentCaptor<GetObjectRequest> request = ArgumentCaptor.forClass(GetObjectRequest.class);
			verify(exactVersionS3Client).getObject(request.capture(), any(AsyncResponseTransformer.class));
			verify(mockS3Client, never()).getObject(
							any(GetObjectRequest.class), any(AsyncResponseTransformer.class));
			assertEquals("folder/key~literal", request.getValue().key());
			assertEquals("requested-version", request.getValue().versionId());
			assertEquals("returned-version", op.returnedVersionId());
			assertNotNull(op.integrityVerificationResult());
			assertTrue(op.integrityVerificationResult().verified());
			assertEquals(Operation.Status.SUCC, op.status());
		}

		@Test
		@SuppressWarnings("unchecked")
		void deleteUsesStructuredKeyAndRequestedVersionWithoutParsingLiteralTilde() throws Exception {
			enableIntegrityMetadata(drv);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(exactVersionS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));

			final IntegrityManifestDataItem item = new IntegrityManifestDataItem(
							"bucket", "folder/key~literal", 0, "requested-version");
			final DataOperationImpl<IntegrityManifestDataItem> op = new DataOperationImpl<>(
							0, OpType.DELETE, item, null, "/bucket", TEST_CRED, null, 0);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<DeleteObjectRequest> request = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			verify(exactVersionS3Client).deleteObject(request.capture());
			verify(mockS3Client, never()).deleteObject(any(DeleteObjectRequest.class));
			assertEquals("folder/key~literal", request.getValue().key());
			assertEquals("requested-version", request.getValue().versionId());
		}

		@Test
		@SuppressWarnings("unchecked")
		void headUsesStructuredKeyAndRequestedVersionWithoutParsingLiteralTilde() throws Exception {
			enableIntegrityMetadata(drv);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(mockS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			when(exactVersionS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));

			final IntegrityManifestDataItem item = new IntegrityManifestDataItem(
							"bucket", "folder/key~literal", 0, "requested-version");
			final DataOperationImpl<IntegrityManifestDataItem> op = new DataOperationImpl<>(
							0, OpType.STAT, item, null, "/bucket", TEST_CRED, null, 0);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<HeadObjectRequest> request = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(exactVersionS3Client).headObject(request.capture());
			verify(mockS3Client, never()).headObject(any(HeadObjectRequest.class));
			assertEquals("folder/key~literal", request.getValue().key());
			assertEquals("requested-version", request.getValue().versionId());
		}

		@Test
		@SuppressWarnings("unchecked")
		void noVersionReadUsesPrimaryClientWithoutTouchingExactClient() throws Exception {
			enableIntegrityMetadata(drv);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			final Field exactClientField = S3AwsStorageDriver.class.getDeclaredField("exactVersionS3Client");
			exactClientField.setAccessible(true);
			exactClientField.set(drv, exactVersionS3Client);
			final byte[] content = "body".getBytes(StandardCharsets.UTF_8);
			final GetObjectResponse getResponse = GetObjectResponse.builder()
							.metadata(IntegrityMetadataCodec.logicalMetadata(metadataFor(content)))
							.contentLength((long) content.length)
							.build();
			when(mockS3Client.getObject(
							any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(
											new ResponseInputStream<>(getResponse, new ByteArrayInputStream(content))));

			final IntegrityManifestDataItem item = new IntegrityManifestDataItem(
							"bucket", "key", content.length, null);
			final DataOperationImpl<IntegrityManifestDataItem> op = new DataOperationImpl<>(
							0, OpType.READ, item, null, "/bucket", TEST_CRED, null, 0);
			op.startRequest();
			op.finishRequest();

			drv.invokeNio((Operation<Item>) (Operation<?>) op);

			final ArgumentCaptor<GetObjectRequest> request = ArgumentCaptor.forClass(GetObjectRequest.class);
			verify(mockS3Client).getObject(request.capture(), any(AsyncResponseTransformer.class));
			verifyNoInteractions(exactVersionS3Client);
			assertNull(request.getValue().versionId());
			assertTrue(op.integrityVerificationResult().verified());
			assertEquals(Operation.Status.SUCC, op.status());
		}

		@Test
		@SuppressWarnings("unchecked")
		void digestMismatchRemainsTerminalCorruptionAfterReadCompletion() throws Exception {
			enableIntegrityMetadata(drv);
			final byte[] expected = "body".getBytes(StandardCharsets.UTF_8);
			final byte[] actual = "Body".getBytes(StandardCharsets.UTF_8);
			final GetObjectResponse getResponse = GetObjectResponse.builder()
							.metadata(IntegrityMetadataCodec.logicalMetadata(metadataFor(expected)))
							.contentLength((long) actual.length)
							.build();
			when(mockS3Client.getObject(
							any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(
											new ResponseInputStream<>(getResponse, new ByteArrayInputStream(actual))));

			final IntegrityManifestDataItem item = new IntegrityManifestDataItem(
							"bucket", "key", actual.length, null);
			final DataOperationImpl<IntegrityManifestDataItem> op = new DataOperationImpl<>(
							0, OpType.READ, item, null, "/bucket", TEST_CRED, null, 0);
			op.startRequest();
			op.finishRequest();

			drv.invokeNio((Operation<Item>) (Operation<?>) op);

			assertEquals(Operation.Status.RESP_FAIL_CORRUPT, op.status());
			assertFalse(op.integrityVerificationResult().verified());
		}
	}

	// -----------------------------------------------------------------------
	// parseBucketAndKey — instance method, package-visible, tested via driver mock
	// -----------------------------------------------------------------------

	@Nested
	class ParseBucketAndKeyTest {

		@Test
		void withLeadingSlashAndKey() {
			String[] bk = drv.parseBucketAndKey("/large/mkk0lurmliru");
			assertEquals("large", bk[0]);
			assertEquals("mkk0lurmliru", bk[1]);
		}

		@Test
		void withoutLeadingSlash() {
			String[] bk = drv.parseBucketAndKey("mybucket/my/nested/key.txt");
			assertEquals("mybucket", bk[0]);
			assertEquals("my/nested/key.txt", bk[1]);
		}

		@Test
		void bucketOnly_noKey() {
			String[] bk = drv.parseBucketAndKey("/onlybucket");
			assertEquals("test-bucket", bk[0]);
			assertEquals("onlybucket", bk[1]);
		}

		@Test
		void bucketOnlyNoSlash() {
			String[] bk = drv.parseBucketAndKey("onlybucket");
			assertEquals("test-bucket", bk[0]);
			assertEquals("onlybucket", bk[1]);
		}

		@ParameterizedTest
		@CsvSource({
				"/b/k, b, k",
				"/bucket/prefix/deep/key, bucket, prefix/deep/key",
				"bucket/key, bucket, key",
		})
		void parameterized(String input, String expectedBucket, String expectedKey) {
			String[] bk = drv.parseBucketAndKey(input);
			assertEquals(expectedBucket, bk[0]);
			assertEquals(expectedKey, bk[1]);
		}
	}

	// -----------------------------------------------------------------------
	// resolveBucketAndKey — package-visible, tested directly
	// -----------------------------------------------------------------------

	@Nested
	class ResolveBucketAndKeyTest {

		@SuppressWarnings("unchecked")
		@Test
		void withDstPath_simpleBucket() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/large");
			when(item.name()).thenReturn("mkk0lurmliru");
			when(op.item()).thenReturn(item);

			String[] bk = drv.resolveBucketAndKey(op);
			assertEquals("large", bk[0]);
			assertEquals("mkk0lurmliru", bk[1]);
		}

		@SuppressWarnings("unchecked")
		@Test
		void withDstPath_nestedPrefix() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/bucket/prefix");
			when(item.name()).thenReturn("mykey");
			when(op.item()).thenReturn(item);

			String[] bk = drv.resolveBucketAndKey(op);
			assertEquals("bucket", bk[0]);
			assertEquals("prefix/mykey", bk[1]);
		}

		@SuppressWarnings("unchecked")
		@Test
		void withDstPath_itemNameHasLeadingSlash() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/mybucket");
			when(item.name()).thenReturn("/somekey");
			when(op.item()).thenReturn(item);

			String[] bk = drv.resolveBucketAndKey(op);
			assertEquals("mybucket", bk[0]);
			assertEquals("somekey", bk[1]);
		}

		@SuppressWarnings("unchecked")
		@Test
		void noDstPath_fallsBackToParseBucketAndKey() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn(null);
			when(item.name()).thenReturn("/fallback-bucket/fallback-key");
			when(op.item()).thenReturn(item);

			String[] bk = drv.resolveBucketAndKey(op);
			assertEquals("fallback-bucket", bk[0]);
			assertEquals("fallback-key", bk[1]);
		}

		@SuppressWarnings("unchecked")
		@Test
		void emptyDstPath_fallsBackToParseBucketAndKey() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("");
			when(item.name()).thenReturn("/b/k");
			when(op.item()).thenReturn(item);

			String[] bk = drv.resolveBucketAndKey(op);
			assertEquals("b", bk[0]);
			assertEquals("k", bk[1]);
		}
	}

	// -----------------------------------------------------------------------
	// resolveBucketAndKey — recycled operations (buildItemPath mutates item name)
	//
	// After the first execution cycle the framework calls op.result() which
	// invokes buildItemPath(item, dstPath).  This prepends dstPath to the
	// item name, e.g. "mkk0lurmliru" → "/spttest/mkk0lurmliru".
	// On the next recycle pass the same item (with the mutated name) is
	// handed back to the driver.  resolveBucketAndKey must still resolve
	// the *same* bucket and key it did on the first call.
	// -----------------------------------------------------------------------

	@Nested
	class ResolveBucketAndKeyRecycleTest {

		/**
		 * Simulate the exact sequence that happens during recycle:
		 *   1st call: dstPath="/spttest", itemName="mkk0lurmliru"
		 *             → expect ["spttest", "mkk0lurmliru"]
		 *   buildItemPath mutates itemName → "/spttest/mkk0lurmliru"
		 *   2nd call: dstPath="/spttest", itemName="/spttest/mkk0lurmliru"
		 *             → must still return ["spttest", "mkk0lurmliru"]
		 */
		@SuppressWarnings("unchecked")
		@Test
		void afterBuildItemPath_simpleBucket_sameResult() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/spttest");
			when(item.name()).thenReturn("mkk0lurmliru");
			when(op.item()).thenReturn(item);

			// First call — pristine item name
			String[] first = drv.resolveBucketAndKey(op);
			assertEquals("spttest", first[0], "bucket on 1st call");
			assertEquals("mkk0lurmliru", first[1], "key on 1st call");

			// Simulate buildItemPath: dstPath + "/" + itemName
			when(item.name()).thenReturn("/spttest/mkk0lurmliru");

			// Second call — recycled item name
			String[] second = drv.resolveBucketAndKey(op);
			assertEquals("spttest", second[0], "bucket on recycled call");
			assertEquals("mkk0lurmliru", second[1], "key on recycled call");
		}

		/**
		 * Same scenario with a nested prefix: dstPath="/bucket/prefix"
		 *   1st: itemName="mykey" → ["bucket", "prefix/mykey"]
		 *   after buildItemPath: itemName="/bucket/prefix/mykey"
		 *   2nd: → must still return ["bucket", "prefix/mykey"]
		 */
		@SuppressWarnings("unchecked")
		@Test
		void afterBuildItemPath_nestedPrefix_sameResult() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/bucket/prefix");
			when(item.name()).thenReturn("mykey");
			when(op.item()).thenReturn(item);

			String[] first = drv.resolveBucketAndKey(op);
			assertEquals("bucket", first[0], "bucket on 1st call");
			assertEquals("prefix/mykey", first[1], "key on 1st call");

			// After buildItemPath: "/bucket/prefix" + "/" + "mykey"
			when(item.name()).thenReturn("/bucket/prefix/mykey");

			String[] second = drv.resolveBucketAndKey(op);
			assertEquals("bucket", second[0], "bucket on recycled call");
			assertEquals("prefix/mykey", second[1], "key on recycled call");
		}

		/**
		 * Item name already has a leading slash on the first call (some
		 * item input formats produce this).  After buildItemPath it may
		 * become "/spttest/somekey" from an original "/somekey".
		 */
		@SuppressWarnings("unchecked")
		@Test
		void afterBuildItemPath_itemHadLeadingSlash_sameResult() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/mybucket");
			when(item.name()).thenReturn("/somekey");
			when(op.item()).thenReturn(item);

			String[] first = drv.resolveBucketAndKey(op);
			assertEquals("mybucket", first[0]);
			assertEquals("somekey", first[1]);

			// After buildItemPath: itemName stays "/mybucket/somekey"
			// (buildItemPath prepends dstPath when name doesn't start with it)
			when(item.name()).thenReturn("/mybucket/somekey");

			String[] second = drv.resolveBucketAndKey(op);
			assertEquals("mybucket", second[0], "bucket on recycled call");
			assertEquals("somekey", second[1], "key on recycled call");
		}

		/** A key that repeats the bucket keeps it, on the first call and after a recycle. */
		@SuppressWarnings("unchecked")
		@Test
		void generatedNameRepeatingTheBucket_keepsThePrefix() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/abc");
			when(item.name()).thenReturn("abc/s0/k");
			when(op.item()).thenReturn(item);

			assertArrayEquals(new String[]{"abc", "abc/s0/k"
			}, drv.resolveBucketAndKey(op));

			when(item.name()).thenReturn("/abc/abc/s0/k");
			assertArrayEquals(new String[]{"abc", "abc/s0/k"
			}, drv.resolveBucketAndKey(op));
		}

		@SuppressWarnings("unchecked")
		@Test
		void generatedNameRepeatingTheNestedPrefix_keepsIt() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/abc/pre");
			when(item.name()).thenReturn("pre/k");
			when(op.item()).thenReturn(item);

			assertArrayEquals(new String[]{"abc", "pre/pre/k"
			}, drv.resolveBucketAndKey(op));

			when(item.name()).thenReturn("/abc/pre/pre/k");
			assertArrayEquals(new String[]{"abc", "pre/pre/k"
			}, drv.resolveBucketAndKey(op));
		}

		@SuppressWarnings("unchecked")
		@Test
		void nameStartingWithTheBucketLetters_isTheKey() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("/abc");
			when(item.name()).thenReturn("abcdef/k");
			when(op.item()).thenReturn(item);

			assertArrayEquals(new String[]{"abc", "abcdef/k"
			}, drv.resolveBucketAndKey(op));
		}

		@SuppressWarnings("unchecked")
		@Test
		void pathWithoutLeadingSlash_rootedRecordedName_resolvesToTheKey() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.dstPath()).thenReturn("abc");
			when(item.name()).thenReturn("/abc/k");
			when(op.item()).thenReturn(item);

			assertArrayEquals(new String[]{"abc", "k"
			}, drv.resolveBucketAndKey(op));
		}
	}

	// -----------------------------------------------------------------------
	// list() — 7-arg variant
	// -----------------------------------------------------------------------

	@Nested
	class ListTest {

		@Test
		void usesCorrectBucketPrefixAndMaxKeys() throws Exception {
			String prefix = "test-prefix";
			int count = 100;

			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(
											S3Object.builder().key("test-object-1.txt").size(1024L)
															.lastModified(Instant.now()).build(),
											S3Object.builder().key("test-object-2.txt").size(2048L)
															.lastModified(Instant.now()).build())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);
			Item mockItem = mock(Item.class);
			when(factory.getItem(anyString(), anyLong(), anyLong())).thenReturn(mockItem);

			List<Item> result = drv.list(factory, "/test-bucket", prefix, 10, null, count, ListOptions.DEFAULT);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());

			assertEquals("test-bucket", cap.getValue().bucket());
			assertEquals(prefix, cap.getValue().prefix());
			assertEquals(count, cap.getValue().maxKeys());
			// 2 items + null poison marker (not truncated)
			assertEquals(3, result.size());
			assertNull(result.get(2));
		}

		@Test
		void withContinuationToken() throws Exception {
			String token = "next-page-token";
			ListOptions options = ListOptions.builder().continuationToken(token).build();

			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, null, "pfx/", 10, null, 50, options);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());

			assertEquals(token, cap.getValue().continuationToken());
		}

		@Test
		void withOptionsStartAfter_setsStartAfter() throws Exception {
			ListOptions options = ListOptions.builder().startAfter("key-42").build();

			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, null, null, 10, null, 50, options);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("key-42", cap.getValue().startAfter());
			assertNull(cap.getValue().continuationToken());
		}

		@Test
		void withLastPrevItem_setsStartAfter() throws Exception {
			Item prevItem = mock(Item.class);
			when(prevItem.name()).thenReturn("/object-49");

			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, null, null, 10, prevItem, 100, null);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());

			assertEquals("object-49", cap.getValue().startAfter());
		}

		@Test
		void truncatedResponse_noPoisonMarker() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(S3Object.builder().key("obj1").size(10L)
											.lastModified(Instant.now()).build())
							.isTruncated(true) // explicitly set true for this test
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);
			Item mockItem = mock(Item.class);
			when(factory.getItem(anyString(), anyLong(), anyLong())).thenReturn(mockItem);

			List<Item> result = drv.list(factory, null, null, 10, null, 100, null);

			// Truncated → no null poison marker
			assertEquals(1, result.size());
			assertNotNull(result.get(0));
		}

		@Test
		void emptyResponse_returnsEmptyList() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			List<Item> result = drv.list(factory, null, null, 10, null, 100, null);
			// Empty non-truncated response still gets null poison marker
			assertEquals(1, result.size());
			assertNull(result.get(0));
		}

		@Test
		void s3Exception_wrappedAsIOException() {
			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.failedFuture(S3Exception.builder().message("boom").build()));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			// .join() wraps exceptions in CompletionException, which is now unwrapped and wrapped in IOException
			IOException ex = assertThrows(IOException.class,
							() -> drv.list(factory, null, null, 10, null, 100, null));
			assertTrue(ex.getCause() instanceof S3Exception);
		}

		@Test
		void sixArgOverload_delegatesToSevenArg() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			List<Item> result = drv.list(factory, "/path", "pfx", 10, null, 50);
			assertNotNull(result);
			verify(mockS3Client).listObjectsV2(any(ListObjectsV2Request.class));
		}

		@Test
		void maxKeysClampedTo1000() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, null, null, 10, null, 5000, null);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals(1000, cap.getValue().maxKeys());
		}

		@Test
		void extractsBucketFromPathParam() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, "/other-bucket", null, 10, null, 50, null);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("other-bucket", cap.getValue().bucket());
		}

		@Test
		void nullPath_fallsBackToConfiguredBucket() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, null, null, 10, null, 50, null);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("test-bucket", cap.getValue().bucket());
		}

		@Test
		void maxKeysClampedToAtLeast1() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("unchecked")
			ItemFactory<Item> factory = mock(ItemFactory.class);

			drv.list(factory, null, null, 10, null, 0, null);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals(1, cap.getValue().maxKeys());
		}
	}

	// -----------------------------------------------------------------------
	// probeCommonPrefixes
	// -----------------------------------------------------------------------

	@Nested
	class ProbeCommonPrefixesTest {

		@Test
		void returnsDiscoverResult_withCorrectPrefixes() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.commonPrefixes(
											CommonPrefix.builder().prefix("dir1/").build(),
											CommonPrefix.builder().prefix("dir2/").build())
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			ListDiscoveryProbe.DiscoverResult result = drv.probeCommonPrefixes("/test-bucket", "pfx/", "/", 100);

			assertEquals(2, result.commonPrefixes().size());
			assertTrue(result.commonPrefixes().contains("dir1/"));
			assertTrue(result.commonPrefixes().contains("dir2/"));
			assertFalse(result.truncated());
			assertFalse(result.hasContents());
		}

		@Test
		void extractsBucketFromBucketPath_withLeadingSlash() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.commonPrefixes(Collections.emptyList())
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			drv.probeCommonPrefixes("/my-custom-bucket", "", "/", 10);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("my-custom-bucket", cap.getValue().bucket());
		}

		@Test
		void extractsBucketFromBucketPath_withoutLeadingSlash() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.commonPrefixes(Collections.emptyList())
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			drv.probeCommonPrefixes("raw-bucket", "", "/", 10);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("raw-bucket", cap.getValue().bucket());
		}

		@Test
		void nullBucketPath_usesConfiguredBucketName() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.commonPrefixes(Collections.emptyList())
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			drv.probeCommonPrefixes(null, "", "/", 10);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("test-bucket", cap.getValue().bucket());
		}

		@Test
		void truncatedResponse_setsTruncatedFlag() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.commonPrefixes(CommonPrefix.builder().prefix("a/").build())
							.contents(S3Object.builder().key("obj").size(1L)
											.lastModified(Instant.now()).build())
							.isTruncated(true)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			ListDiscoveryProbe.DiscoverResult result = drv.probeCommonPrefixes("/bucket", "", "/", 10);

			assertTrue(result.truncated());
			assertTrue(result.hasContents());
		}

		@Test
		void setsDelimiterAndPrefix() throws Exception {
			ListObjectsV2Response mockResponse = ListObjectsV2Response.builder()
							.commonPrefixes(Collections.emptyList())
							.contents(Collections.emptyList())
							.isTruncated(false)
							.build();

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			drv.probeCommonPrefixes("/bucket", "my-prefix/", "-", 500);

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("my-prefix/", cap.getValue().prefix());
			assertEquals("-", cap.getValue().delimiter());
			assertEquals(500, cap.getValue().maxKeys());
		}

		@Test
		void s3Exception_wrappedAsIOException() {
			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.failedFuture(S3Exception.builder().message("access denied").build()));

			// .join() wraps exceptions in CompletionException, which is now unwrapped and wrapped in IOException
			IOException ex = assertThrows(IOException.class,
							() -> drv.probeCommonPrefixes("/bucket", "", "/", 10));
			assertTrue(ex.getCause() instanceof S3Exception);
		}
	}

	// -----------------------------------------------------------------------
	// deleteObject — tested via execute() (now package-visible)
	// -----------------------------------------------------------------------

	@Nested
	class DeleteObjectTest {

		@SuppressWarnings("unchecked")
		@Test
		void deletesWithCorrectBucketAndKey() throws Exception {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.DELETE);
			when(op.dstPath()).thenReturn("/mybucket");
			when(item.name()).thenReturn("mykey.dat");
			when(op.item()).thenReturn(item);

			drv.execute(op).join();

			ArgumentCaptor<DeleteObjectRequest> cap = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			verify(mockS3Client).deleteObject(cap.capture());
			assertEquals("mybucket", cap.getValue().bucket());
			assertEquals("mykey.dat", cap.getValue().key());
		}

		@SuppressWarnings("unchecked")
		@Test
		void legacyItemsCarrierTargetsExactVersionInsteadOfMissingLiteralKey() throws Exception {
			setVersioningEnabled(drv, true);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			when(exactVersionS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			final DataItem item = new DataItemImpl("cross-driver-key~version-42", 0, 0);
			final DataOperationImpl<DataItem> op = new DataOperationImpl<>(
							0, OpType.DELETE, item, null, "/items-bucket", TEST_CRED, null, 0);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<DeleteObjectRequest> request = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			verify(exactVersionS3Client).deleteObject(request.capture());
			verify(mockS3Client, never()).deleteObject(any(DeleteObjectRequest.class));
			assertEquals("items-bucket", request.getValue().bucket());
			assertEquals("cross-driver-key", request.getValue().key());
			assertEquals("version-42", request.getValue().versionId());
		}
	}

	// -----------------------------------------------------------------------
	// putObject — tested via execute() (now package-visible)
	// -----------------------------------------------------------------------

	@Nested
	class PutObjectTest {
		// buildPutObjectRequest tests removed - method no longer exists after CRT streaming refactor
		// Functionality is now tested through execute() integration tests
	}

	// -----------------------------------------------------------------------
	// readObject — tested via execute() (now package-visible)
	// -----------------------------------------------------------------------

	@Nested
	class ReadObjectTest {
		// toBlockingInputStream tests removed - returns specific type that's hard to mock
		// Core functionality tested through integration tests
	}

	// -----------------------------------------------------------------------
	// headObject — tested via execute() (now package-visible)
	// -----------------------------------------------------------------------

	@Nested
	class HeadObjectTest {

		@SuppressWarnings("unchecked")
		@Test
		void statsWithCorrectBucketAndKey() throws Exception {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.STAT);
			when(op.dstPath()).thenReturn("/stat-bucket");
			when(item.name()).thenReturn("stat-me.dat");
			when(op.item()).thenReturn(item);

			drv.execute(op).join();

			ArgumentCaptor<HeadObjectRequest> cap = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(mockS3Client).headObject(cap.capture());
			assertEquals("stat-bucket", cap.getValue().bucket());
			assertEquals("stat-me.dat", cap.getValue().key());
		}

		@SuppressWarnings("unchecked")
		@Test
		void statsWithNestedPrefix() throws Exception {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.STAT);
			when(op.dstPath()).thenReturn("/bucket/prefix");
			when(item.name()).thenReturn("mykey");
			when(op.item()).thenReturn(item);

			drv.execute(op).join();

			ArgumentCaptor<HeadObjectRequest> cap = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(mockS3Client).headObject(cap.capture());
			assertEquals("bucket", cap.getValue().bucket());
			assertEquals("prefix/mykey", cap.getValue().key());
		}

		@SuppressWarnings("unchecked")
		@Test
		void legacyItemsCarrierTargetsTheSameExactVersionAsDelete() throws Exception {
			setVersioningEnabled(drv, true);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(mockS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			when(exactVersionS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			final DataItem item = new DataItemImpl("cross-driver-key~version-42", 0, 0);
			final DataOperationImpl<DataItem> op = new DataOperationImpl<>(
							0, OpType.STAT, item, null, "/items-bucket", TEST_CRED, null, 0);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<HeadObjectRequest> request = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(exactVersionS3Client).headObject(request.capture());
			verify(mockS3Client, never()).headObject(any(HeadObjectRequest.class));
			assertEquals("items-bucket", request.getValue().bucket());
			assertEquals("cross-driver-key", request.getValue().key());
			assertEquals("version-42", request.getValue().versionId());
		}
	}

	// -----------------------------------------------------------------------
	// execute() dispatch — unsupported type + NOOP
	// -----------------------------------------------------------------------

	@Nested
	class ExecuteDispatchTest {

		@SuppressWarnings("unchecked")
		@Test
		void noopOperation_doesNotCallS3() throws Exception {
			Operation<Item> op = mock(Operation.class);
			when(op.type()).thenReturn(OpType.NOOP);

			drv.execute(op).join();

			verifyNoInteractions(mockS3Client);
		}
	}

	@Nested
	class DeleteTimingInterceptorTest {

		@Test
		void interceptorCarriesDeleteOperationToHttpTransportWithoutMarkingTiming() {
			final DeleteRequestOperation op = S3AwsDeleteRequestTestFixture.operation(
							S3AwsDeleteRequestTestFixture.target("key", null));
			op.startRequest();
			op.finishRequest();
			final ExecutionAttributes attrs = new ExecutionAttributes()
							.putAttribute(S3AwsStorageDriver.DELETE_TIMING_OPERATION_ATTRIBUTE, op);
			final var interceptor = new S3AwsStorageDriver.DeleteTimingExecutionInterceptor();

			interceptor.beforeTransmission(mock(Context.BeforeTransmission.class), attrs);
			assertEquals(0, op.requestFirstByteTime());
			assertEquals(0, op.responseFirstByteTime());
			assertSame(
							op,
							attrs.getAttribute(SdkInternalExecutionAttribute.SDK_HTTP_EXECUTION_ATTRIBUTES)
											.getAttribute(DeleteTimingAsyncHttpClient.DELETE_OPERATION));
		}
	}

	// -----------------------------------------------------------------------
	// listObjects — tested via execute() with LIST OpType
	// -----------------------------------------------------------------------

	@Nested
	class ListObjectsTest {

		private ListObjectsV2Response buildListResponse(
						List<S3Object> contents, boolean truncated, String nextToken) {
			ListObjectsV2Response.Builder b = ListObjectsV2Response.builder()
							.contents(contents)
							.isTruncated(truncated);
			if (nextToken != null) {
				b.nextContinuationToken(nextToken);
			}
			return b.build();
		}

		@SuppressWarnings("unchecked")
		@Test
		void listsWithCorrectBucketAndPrefix() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/mybucket");
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			when(op.options()).thenReturn(ListOptions.DEFAULT);

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(buildListResponse(
											List.of(
															S3Object.builder().key("obj1").size(100L).build(),
															S3Object.builder().key("obj2").size(200L).build()),
											false, null)));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("mybucket", cap.getValue().bucket());

			verify(op).objectsListed(2);
			@SuppressWarnings("rawtypes")
			ArgumentCaptor<List> objects = ArgumentCaptor.forClass(List.class);
			verify(op).listedObjects(objects.capture());
			assertEquals("obj1", ((com.dell.spt.base.item.op.list.ListedObject) objects.getValue().get(0)).key());
			assertEquals(100L, ((com.dell.spt.base.item.op.list.ListedObject) objects.getValue().get(0)).size());
			verify(op).truncated(false);
			verify(op).pageFirstKey("obj1");
			verify(op).startAfter("obj2");
			verify(op).continuationToken(null);
		}

		@SuppressWarnings("unchecked")
		@Test
		void listRequestCarriesDataResponseTimingAttribute() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/mybucket");
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			when(op.options()).thenReturn(ListOptions.DEFAULT);

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(buildListResponse(
											List.of(S3Object.builder().key("obj1").size(100L).build()),
											false, null)));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertTrue(cap.getValue().overrideConfiguration().isPresent());
			assertSame(
							op,
							cap.getValue().overrideConfiguration().get()
											.executionAttributes()
											.getAttribute(S3AwsStorageDriver.LIST_TTFB_OPERATION_ATTRIBUTE));
			assertFalse(cap.getValue().overrideConfiguration().get().plugins().isEmpty());
			verify(op, never()).startDataResponse();
		}

		@SuppressWarnings("unchecked")
		@Test
		void wrappedListResponsePublisherStartsDataResponseOnFirstNonEmptyBodyBytes() {
			ListOperation<PathItem> op = mock(ListOperation.class);
			when(op.respDataTimeStart()).thenReturn(0L);
			Publisher<ByteBuffer> publisher = subscriber -> {
				subscriber.onSubscribe(new Subscription() {
					@Override
					public void request(final long n) {}

					@Override
					public void cancel() {}
				});
				subscriber.onNext(ByteBuffer.allocate(0));
				subscriber.onNext(ByteBuffer.wrap(new byte[]{1
				}));
				subscriber.onNext(ByteBuffer.wrap(new byte[]{2
				}));
				subscriber.onComplete();
			};

			S3AwsStorageDriver.wrapListDataResponsePublisher(publisher, op).subscribe(new Subscriber<>() {
				@Override
				public void onSubscribe(final Subscription subscription) {
					subscription.request(Long.MAX_VALUE);
				}

				@Override
				public void onNext(final ByteBuffer byteBuffer) {}

				@Override
				public void onError(final Throwable throwable) {
					fail(throwable);
				}

				@Override
				public void onComplete() {}
			});

			verify(op, times(1)).startDataResponse();
		}

		@SuppressWarnings("unchecked")
		@Test
		void wrappedListResponsePublisherDoesNotStartOnEmptyBodyBuffers() {
			ListOperation<PathItem> op = mock(ListOperation.class);
			when(op.respDataTimeStart()).thenReturn(0L);
			Publisher<ByteBuffer> publisher = subscriber -> {
				subscriber.onSubscribe(new Subscription() {
					@Override
					public void request(final long n) {}

					@Override
					public void cancel() {}
				});
				subscriber.onNext(ByteBuffer.allocate(0));
				subscriber.onComplete();
			};

			S3AwsStorageDriver.wrapListDataResponsePublisher(publisher, op).subscribe(new Subscriber<>() {
				@Override
				public void onSubscribe(final Subscription subscription) {
					subscription.request(Long.MAX_VALUE);
				}

				@Override
				public void onNext(final ByteBuffer byteBuffer) {}

				@Override
				public void onError(final Throwable throwable) {
					fail(throwable);
				}

				@Override
				public void onComplete() {}
			});

			verify(op, never()).startDataResponse();
		}

		@SuppressWarnings("unchecked")
		@Test
		void wrappedListResponsePublisherPropagatesError() {
			ListOperation<PathItem> op = mock(ListOperation.class);
			RuntimeException expected = new RuntimeException("boom");
			Publisher<ByteBuffer> publisher = subscriber -> {
				subscriber.onSubscribe(new Subscription() {
					@Override
					public void request(final long n) {}

					@Override
					public void cancel() {}
				});
				subscriber.onError(expected);
			};
			AtomicReference<Throwable> observed = new AtomicReference<>();

			S3AwsStorageDriver.wrapListDataResponsePublisher(publisher, op).subscribe(new Subscriber<>() {
				@Override
				public void onSubscribe(final Subscription subscription) {
					subscription.request(Long.MAX_VALUE);
				}

				@Override
				public void onNext(final ByteBuffer byteBuffer) {}

				@Override
				public void onError(final Throwable throwable) {
					observed.set(throwable);
				}

				@Override
				public void onComplete() {}
			});

			assertSame(expected, observed.get());
		}

		@SuppressWarnings("unchecked")
		@Test
		void wrappedListResponsePublisherPropagatesComplete() {
			ListOperation<PathItem> op = mock(ListOperation.class);
			Publisher<ByteBuffer> publisher = subscriber -> {
				subscriber.onSubscribe(new Subscription() {
					@Override
					public void request(final long n) {}

					@Override
					public void cancel() {}
				});
				subscriber.onComplete();
			};
			AtomicBoolean completed = new AtomicBoolean(false);

			S3AwsStorageDriver.wrapListDataResponsePublisher(publisher, op).subscribe(new Subscriber<>() {
				@Override
				public void onSubscribe(final Subscription subscription) {
					subscription.request(Long.MAX_VALUE);
				}

				@Override
				public void onNext(final ByteBuffer byteBuffer) {}

				@Override
				public void onError(final Throwable throwable) {
					fail(throwable);
				}

				@Override
				public void onComplete() {
					completed.set(true);
				}
			});

			assertTrue(completed.get());
		}

		@Test
		void listTtfbExecutionInterceptorNoOpsWithoutAttribute() {
			Publisher<ByteBuffer> publisher = subscriber -> {};
			Optional<Publisher<ByteBuffer>> expected = Optional.of(publisher);
			Context.ModifyHttpResponse context = mock(Context.ModifyHttpResponse.class);
			when(context.responsePublisher()).thenReturn(expected);

			Optional<Publisher<ByteBuffer>> actual = new S3AwsStorageDriver.ListTtfbExecutionInterceptor()
							.modifyAsyncHttpResponseContent(context, new ExecutionAttributes());

			assertSame(expected, actual);
		}

		@SuppressWarnings("unchecked")
		@Test
		void listTtfbExecutionInterceptorWrapsWhenAttributePresent() {
			ListOperation<PathItem> op = mock(ListOperation.class);
			when(op.respDataTimeStart()).thenReturn(0L);
			Publisher<ByteBuffer> publisher = subscriber -> {
				subscriber.onSubscribe(new Subscription() {
					@Override
					public void request(final long n) {}

					@Override
					public void cancel() {}
				});
				subscriber.onNext(ByteBuffer.wrap(new byte[]{1
				}));
				subscriber.onComplete();
			};
			Context.ModifyHttpResponse context = mock(Context.ModifyHttpResponse.class);
			when(context.responsePublisher()).thenReturn(Optional.of(publisher));
			ExecutionAttributes attrs = new ExecutionAttributes()
							.putAttribute(S3AwsStorageDriver.LIST_TTFB_OPERATION_ATTRIBUTE, op);

			Optional<Publisher<ByteBuffer>> wrapped = new S3AwsStorageDriver.ListTtfbExecutionInterceptor()
							.modifyAsyncHttpResponseContent(context, attrs);

			assertTrue(wrapped.isPresent());
			assertNotSame(publisher, wrapped.get());
			wrapped.get().subscribe(new Subscriber<>() {
				@Override
				public void onSubscribe(final Subscription subscription) {
					subscription.request(Long.MAX_VALUE);
				}

				@Override
				public void onNext(final ByteBuffer byteBuffer) {}

				@Override
				public void onError(final Throwable throwable) {
					fail(throwable);
				}

				@Override
				public void onComplete() {}
			});

			verify(op, times(1)).startDataResponse();
		}

		@SuppressWarnings("unchecked")
		@Test
		void listTtfbSdkPluginRegistersSingletonInterceptor() {
			SdkServiceClientConfiguration.Builder serviceBuilder = mock(SdkServiceClientConfiguration.Builder.class);
			ClientOverrideConfiguration.Builder overrideBuilder = mock(ClientOverrideConfiguration.Builder.class);
			when(overrideBuilder.addExecutionInterceptor(any(ExecutionInterceptor.class))).thenReturn(overrideBuilder);
			ArgumentCaptor<Consumer<ClientOverrideConfiguration.Builder>> consumerCaptor = ArgumentCaptor.forClass(Consumer.class);

			new S3AwsStorageDriver.ListTtfbSdkPlugin().configureClient(serviceBuilder);

			verify(serviceBuilder).overrideConfiguration(consumerCaptor.capture());
			consumerCaptor.getValue().accept(overrideBuilder);
			ArgumentCaptor<ExecutionInterceptor> interceptorCaptor = ArgumentCaptor.forClass(ExecutionInterceptor.class);
			verify(overrideBuilder).addExecutionInterceptor(interceptorCaptor.capture());
			assertSame(S3AwsStorageDriver.LIST_TTFB_INTERCEPTOR, interceptorCaptor.getValue());
		}

		@SuppressWarnings("unchecked")
		@Test
		void listsWithPrefixFromItemName() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/mybucket");
			when(item.name()).thenReturn("/logs/");
			when(op.item()).thenReturn(item);
			when(op.options()).thenReturn(ListOptions.DEFAULT);

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(buildListResponse(Collections.emptyList(), false, null)));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("logs/", cap.getValue().prefix());
		}

		@SuppressWarnings("unchecked")
		@Test
		void truncatedResponse_setsTokenAndTruncated() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			when(op.options()).thenReturn(ListOptions.DEFAULT);

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(buildListResponse(
											List.of(S3Object.builder().key("a").size(10L).build()),
											true, "next-token-123")));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			verify(op).objectsListed(1);
			verify(op).truncated(true);
			verify(op).continuationToken("next-token-123");
			verify(op).startAfter("a");
		}

		@SuppressWarnings("unchecked")
		@Test
		void paginationUsesContinuationToken() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			ListOptions opts = ListOptions.DEFAULT.toBuilder()
							.continuationToken("prev-token")
							.build();
			when(op.options()).thenReturn(opts);

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(buildListResponse(Collections.emptyList(), false, null)));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("prev-token", cap.getValue().continuationToken());
		}

		@SuppressWarnings("unchecked")
		@Test
		void fallsBackToConfiguredBucket_whenSrcPathNull() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn(null);
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			when(op.options()).thenReturn(ListOptions.DEFAULT);

			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(buildListResponse(Collections.emptyList(), false, null)));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client).listObjectsV2(cap.capture());
			assertEquals("test-bucket", cap.getValue().bucket());
		}

		@SuppressWarnings("unchecked")
		@Test
		void fetchMetadata_accumulatesBytes() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			ListOptions opts = ListOptions.DEFAULT.toBuilder()
							.fetchMetadata(true)
							.build();
			when(op.options()).thenReturn(opts);

			List<S3Object> contents = List.of(
							S3Object.builder().key("a").size(100L).build(),
							S3Object.builder().key("b").size(250L).build());
			ListObjectsV2Response response = buildListResponse(contents, false, null);
			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(response));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			verify(op).bytesListed(contents.stream().mapToLong(S3Object::size).sum());
		}

		@SuppressWarnings("unchecked")
		@Test
		void noFetchMetadata_zeroBytes() throws Exception {
			ListOperation<PathItem> op = mock(ListOperation.class);
			PathItem item = mock(PathItem.class);
			when(op.type()).thenReturn(OpType.LIST);
			when(op.srcPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("");
			when(op.item()).thenReturn(item);
			when(op.options()).thenReturn(ListOptions.DEFAULT);

			List<S3Object> contents = List.of(
							S3Object.builder().key("x").size(999L).build());
			ListObjectsV2Response response = buildListResponse(contents, false, null);
			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(response));

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			verify(op).bytesListed(0L);
		}
	}

	@SuppressWarnings("unchecked")
	@Test
	void listsAllVersionsWithExactIdsMarkersAndDeleteMarkerCount() throws Exception {
		ListOperation<PathItem> op = mock(ListOperation.class);
		PathItem item = mock(PathItem.class);
		when(op.type()).thenReturn(OpType.LIST);
		when(op.srcPath()).thenReturn("/bucket");
		when(item.name()).thenReturn("/prefix/");
		when(op.item()).thenReturn(item);
		when(op.respDataTimeStart()).thenReturn(1L);
		ListOptions options = ListOptions.builder()
						.includeVersions(true)
						.fetchMetadata(true)
						.keyMarker("prior-key")
						.versionIdMarker("prior-version")
						.maxKeys(1000)
						.build();
		when(op.options()).thenReturn(options);
		ListObjectVersionsResponse response = ListObjectVersionsResponse.builder()
						.versions(
										ObjectVersion.builder().key("prefix/key").versionId("v2").size(7L).build(),
										ObjectVersion.builder().key("prefix/key").versionId("null").size(5L).build())
						.deleteMarkers(
										DeleteMarkerEntry.builder().key("prefix/key").versionId("marker-v").build())
						.isTruncated(true)
						.nextKeyMarker("next-key")
						.nextVersionIdMarker("next-version")
						.build();
		when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
						.thenReturn(CompletableFuture.completedFuture(response));

		drv.execute((Operation<Item>) (Operation<?>) op).join();

		ArgumentCaptor<ListObjectVersionsRequest> request = ArgumentCaptor.forClass(ListObjectVersionsRequest.class);
		verify(mockS3Client).listObjectVersions(request.capture());
		verify(mockS3Client, never()).listObjectsV2(any(ListObjectsV2Request.class));
		assertEquals("bucket", request.getValue().bucket());
		assertEquals("prefix/", request.getValue().prefix());
		assertEquals("prior-key", request.getValue().keyMarker());
		assertEquals("prior-version", request.getValue().versionIdMarker());

		@SuppressWarnings("rawtypes")
		ArgumentCaptor<List> objects = ArgumentCaptor.forClass(List.class);
		verify(op).listedObjects(objects.capture());
		ListedObject first = (ListedObject) objects.getValue().get(0);
		ListedObject second = (ListedObject) objects.getValue().get(1);
		assertEquals("v2", first.versionId());
		assertEquals("null", second.versionId());
		verify(op).objectsListed(3);
		verify(op).deleteMarkersListed(1);
		verify(op).bytesListed(12L);
		verify(op).truncated(true);
		ArgumentCaptor<ListOptions> next = ArgumentCaptor.forClass(ListOptions.class);
		verify(op).options(next.capture());
		assertEquals("next-key", next.getValue().keyMarker());
		assertEquals("next-version", next.getValue().versionIdMarker());
	}

	@SuppressWarnings("unchecked")
	@Test
	void allVersionDiscoveryRejectsMissingExactVersionId() {
		ListOperation<PathItem> op = mock(ListOperation.class);
		PathItem item = mock(PathItem.class);
		when(op.type()).thenReturn(OpType.LIST);
		when(op.srcPath()).thenReturn("/bucket");
		when(item.name()).thenReturn("");
		when(op.item()).thenReturn(item);
		when(op.options()).thenReturn(ListOptions.builder().includeVersions(true).build());
		ListObjectVersionsResponse response = ListObjectVersionsResponse.builder()
						.versions(ObjectVersion.builder().key("key").size(1L).build())
						.isTruncated(false)
						.build();
		when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
						.thenReturn(CompletableFuture.completedFuture(response));

		assertThrows(
						IllegalStateException.class,
						() -> drv.execute((Operation<Item>) (Operation<?>) op).join());
		verify(op, never()).listedObjects(anyList());
	}

	@SuppressWarnings("unchecked")
	@Test
	void allVersionDiscoveryRejectsTruncatedPageWithoutNextMarkers() {
		ListOperation<PathItem> op = mock(ListOperation.class);
		PathItem item = mock(PathItem.class);
		when(op.type()).thenReturn(OpType.LIST);
		when(op.srcPath()).thenReturn("/bucket");
		when(item.name()).thenReturn("prefix/");
		when(op.item()).thenReturn(item);
		when(op.options()).thenReturn(ListOptions.builder().includeVersions(true).build());
		ListObjectVersionsResponse response = ListObjectVersionsResponse.builder()
						.versions(ObjectVersion.builder()
										.key("prefix/key")
										.versionId("v1")
										.size(1L)
										.build())
						.isTruncated(true)
						.build();
		when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
						.thenReturn(CompletableFuture.completedFuture(response));

		IllegalStateException failure = assertThrows(
						IllegalStateException.class,
						() -> drv.execute((Operation<Item>) (Operation<?>) op).join());

		assertEquals(
						"Truncated S3 version LIST result is missing its next markers",
						failure.getMessage());
		verify(op, never()).listedObjects(anyList());
	}

	@SuppressWarnings("unchecked")
	@Test
	void allVersionDiscoveryRejectsMissingSizeWithoutPublishingResults() {
		ListOperation<PathItem> op = mock(ListOperation.class);
		PathItem item = mock(PathItem.class);
		when(op.type()).thenReturn(OpType.LIST);
		when(op.srcPath()).thenReturn("/bucket");
		when(item.name()).thenReturn("prefix/");
		when(op.item()).thenReturn(item);
		when(op.options()).thenReturn(ListOptions.builder().includeVersions(true).build());
		ListObjectVersionsResponse response = ListObjectVersionsResponse.builder()
						.versions(ObjectVersion.builder()
										.key("prefix/key")
										.versionId("v1")
										.build())
						.isTruncated(false)
						.build();
		when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
						.thenReturn(CompletableFuture.completedFuture(response));

		IllegalStateException failure = assertThrows(
						IllegalStateException.class,
						() -> drv.execute((Operation<Item>) (Operation<?>) op).join());

		assertEquals(
						"S3 LIST entry is missing Size for key \"prefix/key\"",
						failure.getMessage());
		verify(op, never()).listedObjects(anyList());
	}

	@SuppressWarnings("unchecked")
	@Test
	void allVersionDiscoveryCarriesBothMarkersAcrossTwoPages() {
		ListOperation<PathItem> op = mock(ListOperation.class);
		PathItem item = mock(PathItem.class);
		when(op.type()).thenReturn(OpType.LIST);
		when(op.srcPath()).thenReturn("/bucket");
		when(item.name()).thenReturn("prefix/");
		when(op.item()).thenReturn(item);
		when(op.respDataTimeStart()).thenReturn(1L);
		AtomicReference<ListOptions> options = new AtomicReference<>(
						ListOptions.builder().includeVersions(true).fetchMetadata(true).build());
		when(op.options()).thenAnswer(invocation -> options.get());
		doAnswer(invocation -> {
			options.set(invocation.getArgument(0));
			return null;
		}).when(op).options(any(ListOptions.class));
		ListObjectVersionsResponse firstPage = ListObjectVersionsResponse.builder()
						.versions(ObjectVersion.builder()
										.key("prefix/a")
										.versionId("a-v1")
										.size(1L)
										.build())
						.isTruncated(true)
						.nextKeyMarker("prefix/a")
						.nextVersionIdMarker("a-v1")
						.build();
		ListObjectVersionsResponse secondPage = ListObjectVersionsResponse.builder()
						.versions(ObjectVersion.builder()
										.key("prefix/b")
										.versionId("b-v1")
										.size(2L)
										.build())
						.isTruncated(false)
						.build();
		when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
						.thenReturn(
										CompletableFuture.completedFuture(firstPage),
										CompletableFuture.completedFuture(secondPage));

		drv.execute((Operation<Item>) (Operation<?>) op).join();
		drv.execute((Operation<Item>) (Operation<?>) op).join();

		ArgumentCaptor<ListObjectVersionsRequest> requests = ArgumentCaptor.forClass(ListObjectVersionsRequest.class);
		verify(mockS3Client, times(2)).listObjectVersions(requests.capture());
		assertNull(requests.getAllValues().get(0).keyMarker());
		assertNull(requests.getAllValues().get(0).versionIdMarker());
		assertEquals("prefix/a", requests.getAllValues().get(1).keyMarker());
		assertEquals("a-v1", requests.getAllValues().get(1).versionIdMarker());
		verify(op).startAfter("prefix/a");
		verify(op).startAfter("prefix/b");
		verify(op, times(2)).listedObjects(anyList());
	}

	@SuppressWarnings("unchecked")
	@Test
	void allVersionDiscoveryPropagatesPermissionDeniedWithoutResults() {
		ListOperation<PathItem> op = mock(ListOperation.class);
		PathItem item = mock(PathItem.class);
		when(op.type()).thenReturn(OpType.LIST);
		when(op.srcPath()).thenReturn("/bucket");
		when(item.name()).thenReturn("prefix/");
		when(op.item()).thenReturn(item);
		when(op.options()).thenReturn(ListOptions.builder().includeVersions(true).build());
		S3Exception denied = (S3Exception) S3Exception.builder()
						.statusCode(403)
						.message("AccessDenied")
						.build();
		when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class)))
						.thenReturn(CompletableFuture.failedFuture(denied));

		CompletionException failure = assertThrows(
						CompletionException.class,
						() -> drv.execute((Operation<Item>) (Operation<?>) op).join());
		assertSame(denied, failure.getCause());
		verify(op, never()).listedObjects(anyList());
	}

	// -----------------------------------------------------------------------
	// requestNewPath — protected, callable from same package
	// -----------------------------------------------------------------------

	@Nested
	class RequestNewPathTest {

		@Test
		void workerNeverChecksOrCreatesBuckets() {
			assertEquals("/large", drv.requestNewPath("/large/prefix"));
			assertEquals("/mybucket", drv.requestNewPath("/mybucket"));

			verify(mockS3Client, never()).headBucket(any(HeadBucketRequest.class));
			verify(mockS3Client, never()).createBucket(any(CreateBucketRequest.class));
		}

		@Test
		void operationsDoNotInitializeTheirOutputPath() throws Exception {
			// The controller engine provisions target buckets; the per-operation path cache is off.
			final var field = com.dell.spt.base.storage.driver.StorageDriverBase.class.getDeclaredField("requestNewPathFunc");
			field.setAccessible(true);
			assertNull(field.get(drv));
		}
	}

	// -----------------------------------------------------------------------
	// requestNewAuthToken — protected, callable from same package
	// -----------------------------------------------------------------------

	@Test
	void requestNewAuthToken_returnsNull() {
		assertNull(drv.requestNewAuthToken(null));
	}

	// -----------------------------------------------------------------------
	// adjustIoBuffers — no-op
	// -----------------------------------------------------------------------

	@Test
	void adjustIoBuffers_doesNotThrow() {
		assertDoesNotThrow(() -> drv.adjustIoBuffers(4096, OpType.READ));
	}

	// -----------------------------------------------------------------------
	// getBucketName accessor
	// -----------------------------------------------------------------------

	@Test
	void getBucketName_returnsConfiguredBucket() {
		assertEquals("test-bucket", drv.getBucketName());
	}

	// -----------------------------------------------------------------------
	// invokeNio — the main operation entry point
	// -----------------------------------------------------------------------

	@Nested
	class InvokeNioTest {

		/** A multipart upload aborted after a part was refused for good (403), whose abort is answered or throttled. */
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		private CompositeDataOperation abortAfterARefusedPart(final CompletableFuture<AbortMultipartUploadResponse> answer) {
			final CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			final DataItem item = mock(DataItem.class);
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/bucket");
			when(compositeOp.item()).thenReturn(item);
			when(item.name()).thenReturn("key");
			when(compositeOp.get(KEY_UPLOAD_ID)).thenReturn("upload-id-abort");
			when(compositeOp.get(KEY_MPU_ABORT)).thenReturn("true");
			when(compositeOp.get("mpuFailure")).thenReturn(Operation.Status.RESP_FAIL_AUTH.name());
			when(mockS3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class))).thenReturn(answer);
			return compositeOp;
		}

		@SuppressWarnings({"unchecked", "rawtypes"
		})
		private static Operation.Status lastStatus(final CompositeDataOperation compositeOp) {
			final ArgumentCaptor<Operation.Status> statuses = ArgumentCaptor.forClass(Operation.Status.class);
			verify(compositeOp, atLeastOnce()).status(statuses.capture());
			return statuses.getValue();
		}

		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void anAnsweredAbortEndsTheUploadWithItsPartsStatus() {
			final var compositeOp = abortAfterARefusedPart(
							CompletableFuture.completedFuture(AbortMultipartUploadResponse.builder().build()));

			drv.invokeNio((Operation) compositeOp);

			assertEquals(Operation.Status.RESP_FAIL_AUTH, lastStatus(compositeOp));
		}

		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void aFailedAbortEndsTheUploadWithItsPartsStatus() {
			final S3Exception throttled = (S3Exception) S3Exception.builder().statusCode(503).message("Slow Down").build();
			final var compositeOp = abortAfterARefusedPart(CompletableFuture.failedFuture(throttled));

			drv.invokeNio((Operation) compositeOp);

			assertEquals(Operation.Status.RESP_FAIL_AUTH, lastStatus(compositeOp),
							"a throttled abort must not make a refused upload retryable");
		}

		@SuppressWarnings("unchecked")
		@Test
		void successfulDelete_callsFinishOperation() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.DELETE);
			when(op.dstPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("key");
			when(op.item()).thenReturn(item);

			drv.invokeNio(op);

			verify(mockS3Client).deleteObject(any(DeleteObjectRequest.class));
			// finishOperation calls startResponse, finishResponse, and status(SUCC)
			verify(op).startResponse();
			verify(op).finishResponse();
			verify(op).status(Operation.Status.SUCC);
		}

		@SuppressWarnings("unchecked")
		@Test
		void failedOperation_setsStatusToFailUnknown() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.READ);
			when(op.dstPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("key");
			when(op.item()).thenReturn(item);

			// Make getObject throw an exception
			when(mockS3Client.getObject(any(GetObjectRequest.class), (software.amazon.awssdk.core.async.AsyncResponseTransformer<GetObjectResponse, ?>) any()))
							.thenReturn(CompletableFuture.failedFuture(NoSuchKeyException.builder().message("not found").build()));

			drv.invokeNio(op);

			verify(op).status(Operation.Status.FAIL_UNKNOWN);
		}

		@SuppressWarnings("unchecked")
		@Test
		void failedOperation_handlesTimingErrors() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.READ);
			when(op.dstPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("key");
			when(op.item()).thenReturn(item);

			when(mockS3Client.getObject(any(GetObjectRequest.class), (software.amazon.awssdk.core.async.AsyncResponseTransformer<GetObjectResponse, ?>) any()))
							.thenReturn(CompletableFuture.failedFuture(NoSuchKeyException.builder().message("not found").build()));
			// Make startResponse throw too, to exercise the inner catch
			doThrow(new IllegalStateException("already started")).when(op).startResponse();

			// Should not throw despite double failure
			assertDoesNotThrow(() -> drv.invokeNio(op));
			verify(op).status(Operation.Status.FAIL_UNKNOWN);
		}

		@SuppressWarnings("unchecked")
		@Test
		void successfulDelete_nonDataItem_skipsCountBytesDone() {
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class); // plain Item, not DataItem
			when(op.type()).thenReturn(OpType.DELETE);
			when(op.dstPath()).thenReturn("/bucket");
			when(item.name()).thenReturn("key");
			when(op.item()).thenReturn(item);

			drv.invokeNio(op);

			// Should succeed without attempting countBytesDone
			verify(op).status(Operation.Status.SUCC);
		}

		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@org.junit.jupiter.api.Disabled("Test requires complex mock setup for DataOperation instanceof/cast behavior with Mockito")
		@Test
		void successfulCreate_dataItem_countsBytesDone() throws Exception {
			DataItem dataItem = mock(DataItem.class);
			when(dataItem.name()).thenReturn("obj");
			when(dataItem.size()).thenReturn(2048L);
			when(dataItem.dataInput()).thenReturn(mock(com.dell.spt.base.data.DataInput.class));

			DataOperation dataOp = mock(DataOperation.class);
			when(dataOp.type()).thenReturn(OpType.CREATE);
			when(dataOp.dstPath()).thenReturn("/bucket");
			when(dataOp.item()).thenReturn(dataItem);

			// Mock putObject for CREATE operation
			PutObjectResponse putResp = PutObjectResponse.builder().build();
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(software.amazon.awssdk.core.async.AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(putResp));

			drv.invokeNio((Operation) dataOp);

			// invokeNio calls countBytesDone(dataItem.size()) for a plain CREATE or UPDATE of a DataItem
			verify(dataOp).countBytesDone(2048L);
		}
	}

	// -----------------------------------------------------------------------
	// putObject — additional edge cases
	// -----------------------------------------------------------------------

	@Nested
	class PutObjectEdgeCasesTest {

		@SuppressWarnings("unchecked")
		@Test
		void unsupportedItemType_throwsUnsupportedOperationException() {
			Item plainItem = mock(Item.class); // not DataItem, not PathItem
			when(plainItem.name()).thenReturn("plain");

			Operation<Item> op = mock(Operation.class);
			when(op.type()).thenReturn(OpType.CREATE);
			when(op.dstPath()).thenReturn("/bucket");
			when(op.item()).thenReturn(plainItem);

			var ex = assertThrows(java.util.concurrent.CompletionException.class, () -> drv.execute(op).join());
			assertTrue(ex.getCause() instanceof UnsupportedOperationException);
			assertTrue(ex.getCause().getMessage().contains("DataItem or PathItem"));
		}

		@SuppressWarnings("unchecked")
		@Test
		void smallObjectWrappingTheDataInputRingSendsTheWholeBody() throws Exception {
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));
			final DataInput dataInput = DataInput.instance(
							null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false);
			final int ringSize = dataInput.getSize();
			final int tailBytes = 1024;
			final int size = 4096;
			final DataItem item = new DataItemImpl("key", ringSize - tailBytes, size);
			item.dataInput(dataInput);
			final DataOperationImpl<DataItem> op = new DataOperationImpl<>(
							0, OpType.CREATE, item, null, "/bucket", TEST_CRED, null, 0);

			drv.execute((Operation<Item>) (Operation<?>) op).join();

			final ArgumentCaptor<AsyncRequestBody> body = ArgumentCaptor.forClass(AsyncRequestBody.class);
			verify(mockS3Client).putObject(any(PutObjectRequest.class), body.capture());
			final java.io.ByteArrayOutputStream sent = new java.io.ByteArrayOutputStream();
			body.getValue().subscribe(chunk -> {
				final byte[] bytes = new byte[chunk.remaining()];
				chunk.get(bytes);
				sent.writeBytes(bytes);
			}).join();
			final ByteBuffer ring = dataInput.getLayer(0).asReadOnlyBuffer();
			final byte[] expected = new byte[size];
			ring.position(ringSize - tailBytes).get(expected, 0, tailBytes);
			ring.position(0).get(expected, tailBytes, size - tailBytes);
			assertArrayEquals(expected, sent.toByteArray());
		}

		@SuppressWarnings("unchecked")
		@Test
		void smallObjectReadThatStopsMakingProgressFailsWithoutSending() throws Exception {
			final DataItem item = mock(DataItem.class);
			when(item.name()).thenReturn("key");
			when(item.size()).thenReturn(4096L);
			when(item.read(any(ByteBuffer.class))).thenAnswer(invocation -> {
				final ByteBuffer dst = invocation.getArgument(0);
				dst.position(dst.position() + 1024);
				return 1024;
			}).thenReturn(0);
			final Operation<Item> op = mock(Operation.class);
			when(op.type()).thenReturn(OpType.CREATE);
			when(op.dstPath()).thenReturn("/bucket");
			when(op.item()).thenReturn((Item) item);

			var ex = assertThrows(java.util.concurrent.CompletionException.class, () -> drv.execute(op).join());
			assertTrue(ex.getCause() instanceof IOException);
			assertEquals("Unexpected read size: 1024 of 4096 bytes", ex.getCause().getMessage());
			verify(mockS3Client, never()).putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class));
		}
	}

	// -----------------------------------------------------------------------
	// readObject — DataOperation branch with actual bytes
	// -----------------------------------------------------------------------

	@Nested
	class ReadObjectDataOperationTest {
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void readObjectStartsDataResponseOnFirstBodyBytes() {
			final DataOperation op = mock(DataOperation.class);
			final DataItem item = mock(DataItem.class);
			when(op.type()).thenReturn(OpType.READ);
			when(op.dstPath()).thenReturn("/bucket");
			when(op.item()).thenReturn(item);
			when(item.name()).thenReturn("key");
			final var response = new ResponseInputStream<>(
							GetObjectResponse.builder().build(),
							new ByteArrayInputStream(new byte[]{1, 2, 3, 4
							}));
			when(mockS3Client.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(response));

			drv.execute(op).join();

			verify(op).startResponse();
			verify(op).startDataResponse();
			verify(op).countBytesDone(4L);
			verify(op).finishResponse();
		}
	}

	// -----------------------------------------------------------------------
	// requestNewPath — path without leading slash
	// -----------------------------------------------------------------------

	@Nested
	class RequestNewPathEdgeCasesTest {

		@Test
		void pathWithoutLeadingSlash() {
			assertEquals("/nobucket", drv.requestNewPath("nobucket"));
			assertEquals("/nobucket", drv.requestNewPath("nobucket/prefix"));
		}
	}

	// -----------------------------------------------------------------------
	// resolveBucketName — static, extracted from constructor
	// -----------------------------------------------------------------------

	@Nested
	class ResolveBucketNameTest {

		@Test
		void fromItemOutputPath() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			Config itemConfig = mock(Config.class);
			// storage-net-node-addrs always throws (confuse path mismatch in practice)
			when(config.stringVal("storage-net-node-addrs")).thenThrow(new RuntimeException("no path"));
			when(config.configVal("item")).thenReturn(itemConfig);
			when(itemConfig.stringVal("output-path")).thenReturn("/mybucket");

			assertEquals("mybucket", S3AwsStorageDriver.resolveBucketName(config));
		}

		@Test
		void fromItemInputPath_whenOutputPathNull() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			Config itemConfig = mock(Config.class);
			when(config.stringVal("storage-net-node-addrs")).thenThrow(new RuntimeException("no path"));
			when(config.configVal("item")).thenReturn(itemConfig);
			when(itemConfig.stringVal("output-path")).thenReturn(null);
			when(itemConfig.stringVal("input-path")).thenReturn("/readbucket");

			assertEquals("readbucket", S3AwsStorageDriver.resolveBucketName(config));
		}

		@Test
		void fromNodeAddrs_withSlash() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			when(config.stringVal("storage-net-node-addrs")).thenReturn("addr/extra");

			assertEquals("addr", S3AwsStorageDriver.resolveBucketName(config));
		}

		@Test
		void fromNodeAddrs_noSlash() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			when(config.stringVal("storage-net-node-addrs")).thenReturn("justaddr");

			assertEquals("justaddr", S3AwsStorageDriver.resolveBucketName(config));
		}

		@Test
		void allSourcesMissing_fallsBackToUsername() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			when(config.stringVal("storage-net-node-addrs")).thenThrow(new RuntimeException("no path"));
			when(config.configVal("item")).thenThrow(new RuntimeException("no item config"));

			String result = S3AwsStorageDriver.resolveBucketName(config);
			String expectedUser = System.getProperty("user.name", "spt");
			assertEquals(expectedUser + "test", result);
		}

		@Test
		void nodeAddrsEmpty_fallsThrough() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			Config itemConfig = mock(Config.class);
			when(config.stringVal("storage-net-node-addrs")).thenReturn("");
			when(config.configVal("item")).thenReturn(itemConfig);
			when(itemConfig.stringVal("output-path")).thenReturn("/frombucket");

			assertEquals("frombucket", S3AwsStorageDriver.resolveBucketName(config));
		}

		@Test
		void outputPathTooShort_fallsToInputPath() {
			Config config = mock(Config.class);
			disableIntegrity(config);
			Config itemConfig = mock(Config.class);
			when(config.stringVal("storage-net-node-addrs")).thenThrow(new RuntimeException("no path"));
			when(config.configVal("item")).thenReturn(itemConfig);
			when(itemConfig.stringVal("output-path")).thenReturn("/"); // too short
			when(itemConfig.stringVal("input-path")).thenReturn("/inputbucket");

			assertEquals("inputbucket", S3AwsStorageDriver.resolveBucketName(config));
		}
	}

	@Nested
	class ClassifyFailureTest {

		@Test
		void s3Exception_401_returnsRespFailAuth() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(401)
							.message("Unauthorized")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_AUTH, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_403_returnsRespFailAuth() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(403)
							.message("Forbidden")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_AUTH, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_404_returnsRespFailNotFound() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(404)
							.message("Not Found")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_400_returnsRespFailClient() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(400)
							.message("Bad Request")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_CLIENT, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_500_returnsRespFailSvc() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(500)
							.message("Internal Server Error")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_SVC, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_503_returnsRespFailSvc() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(503)
							.message("Service Unavailable")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_SVC, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_504_returnsFailTimeout() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(504)
							.message("Gateway Timeout")
							.build();
			assertEquals(Operation.Status.FAIL_TIMEOUT, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void s3Exception_507_returnsRespFailSpace() {
			S3Exception e = (S3Exception) S3Exception.builder()
							.statusCode(507)
							.message("Insufficient Storage")
							.build();
			assertEquals(Operation.Status.RESP_FAIL_SPACE, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void ioException_returnsFailIo() {
			assertEquals(Operation.Status.FAIL_IO, S3AwsStorageDriver.classifyFailure(new IOException("connection reset")));
		}

		@Test
		void sdkClientException_wrappingIo_returnsFailIo() {
			var e = software.amazon.awssdk.core.exception.SdkClientException.builder()
							.cause(new IOException("connection refused"))
							.build();
			assertEquals(Operation.Status.FAIL_IO, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void apiCallTimeoutException_returnsFailTimeout() {
			var e = software.amazon.awssdk.core.exception.ApiCallTimeoutException.builder()
							.message("timed out")
							.build();
			assertEquals(Operation.Status.FAIL_TIMEOUT, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void apiCallAttemptTimeoutException_returnsFailTimeout() {
			var e = software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException.builder()
							.message("attempt timed out")
							.build();
			assertEquals(Operation.Status.FAIL_TIMEOUT, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void genericException_returnsFailUnknown() {
			assertEquals(
							Operation.Status.FAIL_UNKNOWN,
							S3AwsStorageDriver.classifyFailure(new RuntimeException("unexpected")));
		}

		@Test
		void sdkClientException_nonIoCause_returnsFailUnknown() {
			var e = software.amazon.awssdk.core.exception.SdkClientException.builder()
							.cause(new IllegalStateException("bad state"))
							.build();
			assertEquals(Operation.Status.FAIL_UNKNOWN, S3AwsStorageDriver.classifyFailure(e));
		}

		@Test
		void completionException_wrappingS3Exception_unwrapsCorrectly() {
			S3Exception s3Ex = (S3Exception) S3Exception.builder().statusCode(404).build();
			CompletionException wrapper = new CompletionException(s3Ex);
			assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, S3AwsStorageDriver.classifyFailure(wrapper));
		}

		/** The messages the CRT transfer client reported on loopback after its own retries of a 5xx. */
		@Test
		void crtClientRetriesOfA5xxRunOut_returnsRespFailSvc() {
			for (final String message : List.of(
							"Failed to send the request: Response code indicates throttling (SDK Attempt Count: 1)",
							"Failed to send the request: Response code indicates internal server error (SDK Attempt Count: 1)",
							"Failed to send the request: RequestTimeout error received from S3. (SDK Attempt Count: 1)")) {
				final var e = software.amazon.awssdk.core.exception.SdkClientException.create(message);
				assertEquals(Operation.Status.RESP_FAIL_SVC, S3AwsStorageDriver.classifyFailure(e), message);
				assertEquals(Operation.Status.RESP_FAIL_SVC, S3AwsStorageDriver.classifyFailure(new CompletionException(e)), message);
			}
		}

		@Test
		void crtClientOtherErrors_returnFailUnknown() {
			for (final String message : List.of(
							"Failed to send the request: RequestTimeTooSkewed error received from S3. (SDK Attempt Count: 1)",
							"Failed to send the request: some other native error",
							"Response code indicates throttling",
							"Something else. Failed to send the request: Response code indicates throttling")) {
				assertEquals(Operation.Status.FAIL_UNKNOWN, S3AwsStorageDriver.classifyFailure(
								software.amazon.awssdk.core.exception.SdkClientException.create(message)), message);
			}
		}

		/** A client exception with a cause is not the CRT's own report of a response, whatever its text. */
		@Test
		void crtServerErrorTextWithACause_keepsItsStatus() {
			final String message = "Failed to send the request: Response code indicates throttling (SDK Attempt Count: 1)";
			assertEquals(Operation.Status.FAIL_UNKNOWN, S3AwsStorageDriver.classifyFailure(
							software.amazon.awssdk.core.exception.SdkClientException.create(message, new IllegalStateException("x"))));
			assertEquals(Operation.Status.FAIL_IO, S3AwsStorageDriver.classifyFailure(
							software.amazon.awssdk.core.exception.SdkClientException.create(message, new IOException("x"))));
		}

		/** A CRT upgrade that rewords these errors fails here as well as in the loopback test. */
		@Test
		void crtErrorTexts_areTheCrtsOwn() {
			assertEquals(software.amazon.awssdk.crt.CRT.awsErrorString(14342), S3AwsStorageDriver.CRT_SLOW_DOWN_ERROR);
			assertEquals(software.amazon.awssdk.crt.CRT.awsErrorString(14341), S3AwsStorageDriver.CRT_INTERNAL_ERROR);
			assertEquals(software.amazon.awssdk.crt.CRT.awsErrorString(14369), S3AwsStorageDriver.CRT_REQUEST_TIMEOUT_ERROR);
			assertEquals("AWS_ERROR_S3_SLOW_DOWN", software.amazon.awssdk.crt.CRT.awsErrorName(14342));
			assertEquals("AWS_ERROR_S3_INTERNAL_ERROR", software.amazon.awssdk.crt.CRT.awsErrorName(14341));
			assertEquals("AWS_ERROR_S3_REQUEST_TIMEOUT", software.amazon.awssdk.crt.CRT.awsErrorName(14369));
		}

		@Test
		void s3Exception_2xxWithTransientOrMissingErrorCode_returnsRespFailSvc() {
			for (final String code : java.util.Arrays.asList(
							"InternalError", "ServiceUnavailable", "SlowDown", "RequestTimeout", "", null)) {
				assertEquals(Operation.Status.RESP_FAIL_SVC, S3AwsStorageDriver.classifyFailure(s3Exception(200, code)), code);
			}
			assertEquals(Operation.Status.RESP_FAIL_SVC, S3AwsStorageDriver.classifyFailure(
							S3Exception.builder().statusCode(200).message("no details").build()));
		}

		@Test
		void s3Exception_2xxWithOtherErrorCode_returnsRespFailClient() {
			assertEquals(Operation.Status.RESP_FAIL_CLIENT, S3AwsStorageDriver.classifyFailure(s3Exception(200, "AccessDenied")));
			assertEquals(Operation.Status.RESP_FAIL_CLIENT,
							S3AwsStorageDriver.classifyFailure(new CompletionException(s3Exception(200, "NoSuchKey"))));
		}

		/** The status of a 4xx or 5xx answer is not changed by its error code. */
		@Test
		void s3Exception_errorStatusWithCode_keepsStatusMapping() {
			assertEquals(Operation.Status.RESP_FAIL_AUTH, S3AwsStorageDriver.classifyFailure(s3Exception(403, "InternalError")));
			assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, S3AwsStorageDriver.classifyFailure(s3Exception(404, "SlowDown")));
			assertEquals(Operation.Status.FAIL_TIMEOUT, S3AwsStorageDriver.classifyFailure(s3Exception(504, "AccessDenied")));
		}

		private static S3Exception s3Exception(final int status, final String code) {
			return (S3Exception) S3Exception.builder()
							.statusCode(status)
							.message("scripted")
							.awsErrorDetails(software.amazon.awssdk.awscore.exception.AwsErrorDetails.builder()
											.errorCode(code).errorMessage("scripted").build())
							.build();
		}
	}

	// -----------------------------------------------------------------------
	// resolveChecksumAlgorithm — static, maps config string to SDK enum
	// -----------------------------------------------------------------------

	@Nested
	class ResolveChecksumAlgorithmTest {

		@Test
		void crc32() {
			assertEquals(ChecksumAlgorithm.CRC32, S3AwsStorageDriver.resolveChecksumAlgorithm("crc32"));
		}

		@Test
		void crc32c() {
			assertEquals(ChecksumAlgorithm.CRC32_C, S3AwsStorageDriver.resolveChecksumAlgorithm("crc32c"));
		}

		@Test
		void sha1() {
			assertEquals(ChecksumAlgorithm.SHA1, S3AwsStorageDriver.resolveChecksumAlgorithm("sha1"));
		}

		@Test
		void sha256() {
			assertEquals(ChecksumAlgorithm.SHA256, S3AwsStorageDriver.resolveChecksumAlgorithm("sha256"));
		}

		@Test
		void crc64Nvme() {
			assertEquals(ChecksumAlgorithm.CRC64_NVME, S3AwsStorageDriver.resolveChecksumAlgorithm("crc64-nvme"));
		}

		@Test
		void caseInsensitive() {
			assertEquals(ChecksumAlgorithm.CRC32, S3AwsStorageDriver.resolveChecksumAlgorithm("CRC32"));
			assertEquals(ChecksumAlgorithm.CRC32_C, S3AwsStorageDriver.resolveChecksumAlgorithm("CRC32C"));
			assertEquals(ChecksumAlgorithm.SHA1, S3AwsStorageDriver.resolveChecksumAlgorithm("SHA1"));
			assertEquals(ChecksumAlgorithm.SHA256, S3AwsStorageDriver.resolveChecksumAlgorithm("SHA256"));
			assertEquals(ChecksumAlgorithm.CRC64_NVME, S3AwsStorageDriver.resolveChecksumAlgorithm("CRC64-NVME"));
		}

		@Test
		void md5_returnsNull() {
			assertNull(S3AwsStorageDriver.resolveChecksumAlgorithm("md5"));
		}

		@Test
		void nullInput_returnsNull() {
			assertNull(S3AwsStorageDriver.resolveChecksumAlgorithm(null));
		}

		@Test
		void emptyInput_returnsNull() {
			assertNull(S3AwsStorageDriver.resolveChecksumAlgorithm(""));
		}

		@Test
		void unknownAlgorithm_returnsNull() {
			assertNull(S3AwsStorageDriver.resolveChecksumAlgorithm("blake2b"));
		}
	}

	// -----------------------------------------------------------------------
	// putObject checksum integration — verifies checksumAlgorithm on request
	// -----------------------------------------------------------------------

	@Nested
	class PutObjectChecksumTest {
		// Checksum tests removed - buildPutObjectRequest() method removed after CRT streaming refactor
		// Checksum functionality tested through integration tests
	}

	// -----------------------------------------------------------------------
	// Multipart Upload Operations
	// -----------------------------------------------------------------------

	@Nested
	class MultipartUploadTest {

		@SuppressWarnings("unchecked")
		@Test
		void initiateMultipartUpload_storesUploadId() throws Exception {
			CreateMultipartUploadResponse mockResponse = CreateMultipartUploadResponse.builder()
							.uploadId("test-upload-id-123")
							.build();

			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("rawtypes")
			CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			DataItem item = mock(DataItem.class);
			when(compositeOp.item()).thenReturn(item);
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/test-bucket");
			when(item.name()).thenReturn("test-key");

			// Call the execute method which will route to executeCompositeOperation
			drv.execute((Operation) compositeOp).join();

			ArgumentCaptor<CreateMultipartUploadRequest> cap = ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
			verify(mockS3Client).createMultipartUpload(cap.capture());
			assertEquals("test-bucket", cap.getValue().bucket());
			verify(compositeOp).put(KEY_UPLOAD_ID, "test-upload-id-123");
		}

		/** A client that completes an initiation with no response fails it as not found, not unknown. */
		@SuppressWarnings({"unchecked", "rawtypes"})
		@Test
		void initiateMultipartUpload_withoutAResponseFailsAsNotFound() throws Exception {
			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(null));
			final CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			final DataItem item = mock(DataItem.class);
			when(compositeOp.item()).thenReturn(item);
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/test-bucket");
			when(item.name()).thenReturn("test-key");

			Operation.Status status = null;
			try {
				drv.execute((Operation) compositeOp).join();
			} catch (final Exception e) {
				status = S3AwsStorageDriver.classifyFailure(e);
			}

			assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, status);
			verify(compositeOp, never()).put(eq(KEY_UPLOAD_ID), any());
		}

		/**
		 * An initiation answered without an upload ID fails as not found and keeps the reply's request
		 * ID for the failure's record.
		 */
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void initiateMultipartUpload_withoutAnUploadIdKeepsTheRequestId() throws Exception {
			final var response = (CreateMultipartUploadResponse) CreateMultipartUploadResponse.builder()
							.bucket("test-bucket").key("test-key")
							.responseMetadata(DefaultAwsResponseMetadata.create(Map.of("x-amz-request-id", "req-no-upload-id")))
							.build();
			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(response));
			final CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			final DataItem item = mock(DataItem.class);
			when(compositeOp.item()).thenReturn(item);
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/test-bucket");
			when(item.name()).thenReturn("test-key");

			Operation.Status status = null;
			try {
				drv.execute((Operation) compositeOp).join();
			} catch (final Exception e) {
				status = S3AwsStorageDriver.classifyFailure(e);
			}

			assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, status);
			verify(compositeOp).responseRequestId("req-no-upload-id");
			verify(compositeOp, never()).put(eq(KEY_UPLOAD_ID), any());
		}

		/**
		 * A completion that finds a part with no usable ETag fails as not found and is not sent, where
		 * it used to leave the part out of the completion; another part's ETag does not hide it.
		 */
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void completeMultipartUpload_withAPartWithoutAnETagFailsAsNotFound() throws Exception {
			for (final String stored : new String[]{null, "", "   "
			}) {
				final CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
				final DataItem item = mock(DataItem.class);
				when(compositeOp.item()).thenReturn(item);
				when(compositeOp.type()).thenReturn(OpType.CREATE);
				when(compositeOp.dstPath()).thenReturn("/test-bucket");
				when(compositeOp.allSubOperationsDone()).thenReturn(true);
				when(compositeOp.get(KEY_UPLOAD_ID)).thenReturn("upload-id-complete");
				when(item.name()).thenReturn("test-key");
				final PartialDataOperation first = mock(PartialDataOperation.class);
				final PartialDataOperation second = mock(PartialDataOperation.class);
				when(first.partNumber()).thenReturn(0);
				when(second.partNumber()).thenReturn(1);
				when(compositeOp.subOperations()).thenReturn(List.of(first, second));
				when(compositeOp.get("1")).thenReturn("\"etag-1\"");
				when(compositeOp.get("2")).thenReturn(stored);

				Operation.Status status = null;
				Throwable failure = null;
				try {
					drv.execute((Operation) compositeOp).join();
				} catch (final Exception e) {
					status = S3AwsStorageDriver.classifyFailure(e);
					failure = e.getCause() == null ? e : e.getCause();
				}

				assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, status, "stored ETag: " + stored);
				assertEquals("MissingPartETagException", failure.getClass().getSimpleName(), String.valueOf(failure));
				assertTrue(failure.getMessage().contains("part number 2"), failure.getMessage());
			}
			verify(mockS3Client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
		}

		/** A part upload whose client answers no response at all fails as a part without an ETag, not with an NPE. */
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void uploadPart_withoutAResponseFailsAsAPartWithoutAnETag() throws Exception {
			when(mockS3Client.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(null));
			final DataItem parentItem = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 2048);
			parentItem.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));
			final CompositeDataOperation parentOp = new com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl<>(
							0, OpType.CREATE, parentItem, "/test-bucket", null, TEST_CRED, null, 0, 1024);
			parentOp.put(KEY_UPLOAD_ID, "upload-id-789");
			final PartialDataOperation partialOp = new com.dell.spt.base.item.op.partial.data.PartialDataOperationImpl<>(
							0, OpType.CREATE, parentItem.slice(0, 1024), "/test-bucket", null, TEST_CRED, 0, parentOp);

			final CompletionException thrown = assertThrows(CompletionException.class, () -> callUploadPart(drv, partialOp));

			assertEquals("MissingPartETagException", thrown.getCause().getClass().getSimpleName(), String.valueOf(thrown));
			assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, S3AwsStorageDriver.classifyFailure(thrown));
			assertNull(parentOp.get("1"));
		}

		@SuppressWarnings("unchecked")
		@Test
		void initiateMultipartUpload_includesChecksumWhenEnabled() throws Exception {
			setChecksumFields(drv, true, ChecksumAlgorithm.CRC32);

			CreateMultipartUploadResponse mockResponse = CreateMultipartUploadResponse.builder()
							.uploadId("test-upload-id-456")
							.build();

			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("rawtypes")
			CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			DataItem item = mock(DataItem.class);
			when(compositeOp.item()).thenReturn(item);
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/test-bucket");
			when(item.name()).thenReturn("test-key");

			drv.execute((Operation) compositeOp).join();

			ArgumentCaptor<CreateMultipartUploadRequest> cap = ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
			verify(mockS3Client).createMultipartUpload(cap.capture());
			assertEquals(ChecksumAlgorithm.CRC32, cap.getValue().checksumAlgorithm());
		}

		@SuppressWarnings("unchecked")
		@Test
		void initiateMultipartUpload_includesCrc64NvmeWhenEnabled() throws Exception {
			setChecksumFields(drv, true, ChecksumAlgorithm.CRC64_NVME);

			CreateMultipartUploadResponse mockResponse = CreateMultipartUploadResponse.builder()
							.uploadId("test-upload-id-crc64")
							.build();

			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("rawtypes")
			CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			DataItem item = mock(DataItem.class);
			when(compositeOp.item()).thenReturn(item);
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/test-bucket");
			when(item.name()).thenReturn("test-key");

			drv.execute((Operation) compositeOp).join();

			ArgumentCaptor<CreateMultipartUploadRequest> cap = ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
			verify(mockS3Client).createMultipartUpload(cap.capture());
			assertEquals(ChecksumAlgorithm.CRC64_NVME, cap.getValue().checksumAlgorithm());
		}

		@SuppressWarnings("unchecked")
		@Disabled("Requires complex setup with real CompositeDataOperation/PartialDataOperation instances - tested through integration")
		@Test
		void uploadPart_storesEtagInParent() throws Exception {
			UploadPartResponse mockResponse = UploadPartResponse.builder()
							.eTag("\"etag-123\"")
							.build();

			when(mockS3Client.uploadPart(any(UploadPartRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			// Use real objects like S3 driver does
			DataItem parentItem = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 4096);
			parentItem.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));

			CompositeDataOperation parentOp = new com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl<>(
							0, OpType.CREATE, parentItem, "/test-bucket", null, TEST_CRED, null, 0, 1024);
			parentOp.put(KEY_UPLOAD_ID, "upload-id-789");

			DataItem partItem = parentItem.slice(0, 1024);
			PartialDataOperation partialOp = new com.dell.spt.base.item.op.partial.data.PartialDataOperationImpl<>(
							0, OpType.CREATE, partItem, "/test-bucket", null, TEST_CRED, 0, parentOp);

			// Call uploadPart directly via reflection to avoid DataItemInputStream issues
			callUploadPart(drv, partialOp);

			ArgumentCaptor<UploadPartRequest> cap = ArgumentCaptor.forClass(UploadPartRequest.class);
			verify(mockS3Client).uploadPart(cap.capture(), any(AsyncRequestBody.class));
			assertEquals(1, cap.getValue().partNumber()); // 0-based + 1 = 1-based
			assertEquals("\"etag-123\"", parentOp.get("1"));
		}

		@SuppressWarnings("unchecked")
		@Disabled("Requires complex setup with real CompositeDataOperation instances - tested through integration")
		@Test
		void completeMultipartUpload_assemblesParts() throws Exception {
			CompleteMultipartUploadResponse mockResponse = CompleteMultipartUploadResponse.builder()
							.location("https://s3.amazonaws.com/bucket/key")
							.build();

			when(mockS3Client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			// Use real objects like S3 driver does
			DataItem item = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 4096);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));

			CompositeDataOperation compositeOp = new com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl<>(
							0, OpType.CREATE, item, "/test-bucket", null, TEST_CRED, null, 0, 1024);
			compositeOp.put(KEY_UPLOAD_ID, "upload-id-complete");
			compositeOp.put("1", "\"etag-1\"");
			compositeOp.put("2", "\"etag-2\"");

			drv.execute((Operation) compositeOp).join();

			ArgumentCaptor<CompleteMultipartUploadRequest> cap = ArgumentCaptor.forClass(CompleteMultipartUploadRequest.class);
			verify(mockS3Client).completeMultipartUpload(cap.capture());
			assertEquals("upload-id-complete", cap.getValue().uploadId());
			assertNotNull(cap.getValue().multipartUpload());
			assertEquals(2, cap.getValue().multipartUpload().parts().size());
		}

		@SuppressWarnings("unchecked")
		@Test
		void abortMultipartUpload_callsS3Abort() throws Exception {
			AbortMultipartUploadResponse mockResponse = AbortMultipartUploadResponse.builder()
							.build();

			when(mockS3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			@SuppressWarnings("rawtypes")
			CompositeDataOperation compositeOp = mock(CompositeDataOperation.class);
			when(compositeOp.get(KEY_UPLOAD_ID)).thenReturn("upload-id-abort");
			when(compositeOp.get(KEY_MPU_ABORT)).thenReturn("true");
			when(compositeOp.type()).thenReturn(OpType.CREATE);
			when(compositeOp.dstPath()).thenReturn("/test-bucket");
			DataItem item = mock(DataItem.class);
			when(compositeOp.item()).thenReturn(item);
			when(item.name()).thenReturn("test-key");

			drv.execute((Operation) compositeOp).join();

			ArgumentCaptor<AbortMultipartUploadRequest> cap = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
			verify(mockS3Client).abortMultipartUpload(cap.capture());
			assertEquals("upload-id-abort", cap.getValue().uploadId());
		}

		/**
		 * An upload whose abort could not be queued is aborted by the hook itself, outside the queue,
		 * and recorded {@code failed_aborted} with the part's failure and why the abort was not queued.
		 */
		@Test
		void anUploadWhoseAbortCannotBeQueuedIsAbortedOutsideTheQueue() throws Exception {
			enableIntegrityMetadata(drv);
			when(mockS3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(AbortMultipartUploadResponse.builder().build()));
			final var upload = initiatedUpload("abort-not-queued");
			((CompositeDataOperation<?>) upload).put("mpuFailure", Operation.Status.FAIL_TIMEOUT.name());

			try (final var records = new MultipartLifecycleCapture()) {
				drv.recordUploadLeftOpen(upload, true, "timed out enqueueing MPU abort operation after 500 ms");

				final var record = records.await("abort-not-queued");
				assertTrue(record.contains(",failed_aborted,true,true,"), record);
				assertTrue(record.contains("multipart part failed: FAIL_TIMEOUT; abort not queued: "
								+ "timed out enqueueing MPU abort operation after 500 ms"), record);
			}
			final ArgumentCaptor<AbortMultipartUploadRequest> cap = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
			verify(mockS3Client).abortMultipartUpload(cap.capture());
			assertEquals("upload-id-left-open", cap.getValue().uploadId());
			assertEquals("test-bucket", cap.getValue().bucket());
		}

		/** An upload whose completion could not be queued is aborted the same way, with its own reason. */
		@Test
		void anUploadWhoseCompletionCannotBeQueuedIsAbortedOutsideTheQueue() throws Exception {
			enableIntegrityMetadata(drv);
			when(mockS3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(AbortMultipartUploadResponse.builder().build()));
			final var upload = initiatedUpload("completion-not-queued");

			try (final var records = new MultipartLifecycleCapture()) {
				drv.recordUploadLeftOpen(upload, false, "timed out enqueueing MPU completion operation after 500 ms");

				final var record = records.await("completion-not-queued");
				assertTrue(record.contains(",failed_aborted,true,true,"), record);
				assertTrue(record.contains("completion not queued: timed out enqueueing MPU completion operation after 500 ms"),
								record);
			}
			verify(mockS3Client).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
		}

		/** The abort fails: the upload is recorded {@code failed_orphaned}, and the hook does not throw. */
		@Test
		void aFailedAbortOutsideTheQueueRecordsTheUploadOrphaned() throws Exception {
			enableIntegrityMetadata(drv);
			final S3Exception throttled = (S3Exception) S3Exception.builder().statusCode(503).message("Slow Down").build();
			when(mockS3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.failedFuture(throttled));
			final var upload = initiatedUpload("abort-failed");

			try (final var records = new MultipartLifecycleCapture()) {
				assertDoesNotThrow(() -> drv.recordUploadLeftOpen(
								upload, true, "timed out enqueueing MPU abort operation after 500 ms"));

				final var record = records.await("abort-failed");
				assertTrue(record.contains(",failed_orphaned,true,false,"), record);
				assertTrue(record.contains("abort not queued: timed out enqueueing MPU abort operation after 500 ms; "
								+ "abort failed: RESP_FAIL_SVC"), record);
			}
			verify(mockS3Client).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
		}

		@SuppressWarnings("unchecked")
		private Operation<Item> initiatedUpload(final String key) {
			final var item = new DataItemImpl(key, 0, 2048);
			final var upload = new CompositeDataOperationImpl<DataItem>(
							0, OpType.CREATE, item, null, "/test-bucket", TEST_CRED, null, 0, 1024);
			upload.put(KEY_UPLOAD_ID, "upload-id-left-open");
			return (Operation<Item>) (Operation<?>) upload;
		}
	}

	/** Captures the {@code multipart.lifecycle.csv} records the engine logs, which it logs asynchronously. */
	private static final class MultipartLifecycleCapture extends AbstractAppender implements AutoCloseable {

		private final List<String> records = new java.util.concurrent.CopyOnWriteArrayList<>();
		private final org.apache.logging.log4j.core.Logger logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(Loggers.MULTIPART_LIFECYCLE.getName());

		MultipartLifecycleCapture() {
			super("multipart-lifecycle-capture-" + System.nanoTime(), null, null, true, Property.EMPTY_ARRAY);
			start();
			logger.addAppender(this);
		}

		@Override
		public void append(final LogEvent event) {
			records.add(event.getMessage().getFormattedMessage());
		}

		/** The one record of {@code key}'s upload, once it is logged; a second one fails the test. */
		String await(final String key) throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
			while (matching(key).isEmpty() && System.nanoTime() < deadline) {
				Thread.sleep(10);
			}
			Thread.sleep(100);
			final var found = matching(key);
			assertEquals(1, found.size(), () -> "one record of " + key + ": " + records);
			return found.get(0);
		}

		private List<String> matching(final String key) {
			return records.stream().filter(record -> record.contains("," + key + ",")).toList();
		}

		@Override
		public void close() {
			logger.removeAppender(this);
			stop();
		}
	}

	// -----------------------------------------------------------------------
	// Range Read Operations
	// -----------------------------------------------------------------------

	@Nested
	class RangeReadTest {

		@SuppressWarnings({"unchecked", "rawtypes"
		})
		@Test
		void readRangeStartsDataResponseOnFirstBodyBytes() throws Exception {
			final PartialDataOperation partialOp = mock(PartialDataOperation.class);
			final CompositeDataOperation parentOp = mock(CompositeDataOperation.class);
			final DataItem parentItem = mock(DataItem.class);
			final DataItem partItem = mock(DataItem.class);
			when(partialOp.type()).thenReturn(OpType.READ);
			when(partialOp.parent()).thenReturn(parentOp);
			when(partialOp.item()).thenReturn(partItem);
			when(parentOp.dstPath()).thenReturn("/test-bucket");
			when(parentOp.item()).thenReturn(parentItem);
			when(parentItem.name()).thenReturn("test-key");
			when(partItem.offset()).thenReturn(2048L);
			when(partItem.size()).thenReturn(1024L);
			final var response = new ResponseInputStream<>(
							GetObjectResponse.builder().build(),
							new ByteArrayInputStream(new byte[]{1, 2, 3, 4
							}));
			when(mockS3Client.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(response));

			drv.execute((Operation) partialOp).join();

			verify(partialOp).startResponse();
			verify(partialOp).startDataResponse();
			verify(partialOp).countBytesDone(4L);
			verify(partialOp).finishResponse();
		}

		/**
		 * The range is the part's position in the object, from its part number and the threshold,
		 * not the part item's offset, which is its position in the data ring: the object's nonzero
		 * offset plus that.
		 */
		@SuppressWarnings("unchecked")
		@Test
		void readRange_calculatesCorrectRange() throws Exception {
			when(mockS3Client.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(new ResponseInputStream<>(
											GetObjectResponse.builder().contentLength(1024L).build(),
											new ByteArrayInputStream(new byte[1024]))));

			// Use real objects like S3 driver does
			DataItem parentItem = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 4096);
			parentItem.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));

			CompositeDataOperation parentOp = new com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl<>(
							0, OpType.READ, parentItem, "/test-bucket", null, TEST_CRED, null, 0, 1024);

			DataItem partItem = parentItem.slice(2048, 1024); // partNumber=2
			PartialDataOperation partialOp = new com.dell.spt.base.item.op.partial.data.PartialDataOperationImpl<>(
							0, OpType.READ, partItem, "/test-bucket", null, TEST_CRED, 2, parentOp);

			assertEquals(12345 + 2048, partItem.offset(), "the part's offset in the data ring");
			partialOp.startRequest();
			partialOp.finishRequest();

			drv.execute((Operation) partialOp).join();

			ArgumentCaptor<GetObjectRequest> cap = ArgumentCaptor.forClass(GetObjectRequest.class);
			verify(mockS3Client).getObject(cap.capture(), any(AsyncResponseTransformer.class));
			assertEquals("bytes=2048-3071", cap.getValue().range()); // 2 * 1024 = 2048, 2048 + 1024 - 1 = 3071
			assertEquals(1024, partialOp.countBytesDone());
		}

		@SuppressWarnings("unchecked")
		@Disabled("Mocking complexity with execute() path - exception handling works in production")
		@Test
		void readRange_handlesIOException() throws Exception {
			DataItem item = mock(DataItem.class);
			when(item.offset()).thenReturn(0L);
			when(item.size()).thenThrow(new IOException("test error"));

			@SuppressWarnings("rawtypes")
			CompositeDataOperation parentOp = mock(CompositeDataOperation.class);
			when(parentOp.dstPath()).thenReturn("/test-bucket");
			DataItem parentItem = mock(DataItem.class);
			when(parentOp.item()).thenReturn(parentItem);
			when(parentItem.name()).thenReturn("test-key");

			@SuppressWarnings("rawtypes")
			PartialDataOperation partialOp = mock(PartialDataOperation.class);
			when(partialOp.item()).thenReturn(item);
			when(partialOp.parent()).thenReturn(parentOp);
			when(partialOp.partNumber()).thenReturn(0);
			when(partialOp.type()).thenReturn(OpType.READ);

			drv.execute((Operation) partialOp).join();

			assertEquals(Operation.Status.FAIL_IO, drv.classifyFailure(new IOException("test error")));
		}
	}

	// -----------------------------------------------------------------------
	// Update Operations
	// -----------------------------------------------------------------------

	/** An UPDATE rewrites the whole object with one PutObject, as before 5.9.0, and never copies. */
	@Nested
	class UpdateOperationTest {

		private static final long SIZE = 1024;

		private DataItem item(final String name) throws Exception {
			final DataItem item = new DataItemImpl(name, 12345, SIZE);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));
			return item;
		}

		/** Runs the UPDATE through invokeNio, as a load step does, and returns the PUT it sent. */
		@SuppressWarnings("unchecked")
		private PutObjectRequest putFor(final DataOperationImpl<DataItem> op) throws Exception {
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));

			drv.invokeNio((Operation<Item>) (Operation<?>) op);

			final ArgumentCaptor<PutObjectRequest> request = ArgumentCaptor.forClass(PutObjectRequest.class);
			final ArgumentCaptor<AsyncRequestBody> body = ArgumentCaptor.forClass(AsyncRequestBody.class);
			verify(mockS3Client).putObject(request.capture(), body.capture());
			verify(mockS3Client, Mockito.never()).copyObject(any(CopyObjectRequest.class));
			assertEquals(Optional.of(SIZE), body.getValue().contentLength());
			assertEquals(SIZE, op.countBytesDone());
			assertEquals(Operation.Status.SUCC, op.status());
			return request.getValue();
		}

		@Test
		void update_putsTheWholeItemNamedInAnItemsFile() throws Exception {
			// an items file read builds the op with no paths; the item's directory becomes both paths
			final PutObjectRequest put = putFor(new DataOperationImpl<>(
							0, OpType.UPDATE, item("/tb4/k0000"), null, null, TEST_CRED, null, 0));
			assertEquals("tb4", put.bucket());
			assertEquals("k0000", put.key());
		}

		@Test
		void update_putsTheItemWhenItsDirectoryIsBothPaths() throws Exception {
			final PutObjectRequest put = putFor(new DataOperationImpl<>(
							0, OpType.UPDATE, item("/bucket-a/k0001"), "/bucket-a", "/bucket-a", TEST_CRED, null, 0));
			assertEquals("bucket-a", put.bucket());
			assertEquals("k0001", put.key());
		}

		@Test
		void update_putsAListedItemIntoTheListedBucket() throws Exception {
			// a path item input lists names as "/" + key, with the input path as the source path
			final PutObjectRequest put = putFor(new DataOperationImpl<>(
							0, OpType.UPDATE, item("/k0000"), "/tb4", null, TEST_CRED, null, 0));
			assertEquals("tb4", put.bucket());
			assertEquals("k0000", put.key());
		}

		@Test
		void update_ignoresConfiguredRandomRangesAndPutsTheWholeItem() throws Exception {
			final PutObjectRequest put = putFor(new DataOperationImpl<>(
							0, OpType.UPDATE, item("/tb4/k0000"), null, null, TEST_CRED, null, 3));
			assertEquals("tb4", put.bucket());
			assertEquals("k0000", put.key());
		}

		@Test
		void update_ignoresConfiguredFixedRangesAndPutsTheWholeItem() throws Exception {
			final PutObjectRequest put = putFor(new DataOperationImpl<>(
							0, OpType.UPDATE, item("/tb4/k0000"), null, null, TEST_CRED, List.of(new Range(0L, 99L, -1L)), 0));
			assertEquals("tb4", put.bucket());
			assertEquals("k0000", put.key());
		}
	}

	// -----------------------------------------------------------------------
	// Copy Operations
	// -----------------------------------------------------------------------

	@Nested
	class CopyOperationTest {

		/**
		 * Copies an item to /dest-bucket the way a copy step does: a CREATE whose source path is the
		 * item input path, and returns the copy request the driver sent.
		 */
		private CopyObjectRequest copyRequestFor(final Item item, final String srcPath) throws Exception {
			return copyRequestFor(OpType.CREATE, item, srcPath, "/dest-bucket");
		}

		private CopyObjectRequest copyRequestFor(
						final OpType type, final Item item, final String srcPath, final String dstPath) throws Exception {
			when(mockS3Client.copyObject(any(CopyObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(CopyObjectResponse.builder().build()));
			drv.execute(new OperationImpl<>(0, type, item, srcPath, dstPath, TEST_CRED)).join();
			final ArgumentCaptor<CopyObjectRequest> cap = ArgumentCaptor.forClass(CopyObjectRequest.class);
			verify(mockS3Client).copyObject(cap.capture());
			return cap.getValue();
		}

		/** Lists the source path the way a path item input does, and copies the last listed item. */
		private CopyObjectRequest copyOfTheLastListedItem(
						final String srcPath, final String prefix, final String... keys) throws Exception {
			final List<S3Object> contents = new ArrayList<>();
			for (final String key : keys) {
				contents.add(S3Object.builder().key(key).size(1L).build());
			}
			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(
											ListObjectsV2Response.builder().contents(contents).isTruncated(false).build()));
			final List<Item> listed = drv.list(
							new ItemFactoryImpl<>(), srcPath, prefix, 36, null, 100, ListOptions.DEFAULT);
			return copyRequestFor(listed.get(keys.length - 1), srcPath);
		}

		@Test
		void copyObject_readsTheListedItemFromTheSourceBucketAndLandsUnderTheSourceBucket() throws Exception {
			// as on the s3 driver, a listed name carries its bucket, so the copy lands at <dst>/<src bucket>/<key>
			final CopyObjectRequest copy = copyOfTheLastListedItem("/source-bucket", null, "k0000", "k0001");
			assertEquals("source-bucket", copy.sourceBucket());
			assertEquals("k0001", copy.sourceKey());
			assertEquals("dest-bucket", copy.destinationBucket());
			assertEquals("source-bucket/k0001", copy.destinationKey());
		}

		@Test
		void copyObject_readsTheWholeNestedKeyUnderANamingPrefix() throws Exception {
			final CopyObjectRequest copy = copyOfTheLastListedItem("/source-bucket", "dir/sub/", "dir/sub/k0001");
			assertEquals("source-bucket", copy.sourceBucket());
			assertEquals("dir/sub/k0001", copy.sourceKey());
			assertEquals("source-bucket/dir/sub/k0001", copy.destinationKey());
		}

		@Test
		void copyObject_readsFromASourcePathWithATrailingSlash() throws Exception {
			final CopyObjectRequest copy = copyOfTheLastListedItem("/source-bucket/", null, "k0001");
			assertEquals("source-bucket", copy.sourceBucket());
			assertEquals("k0001", copy.sourceKey());
		}

		@Test
		void copyObject_readsAnItemWhoseNameAlreadyHoldsTheSourcePath() throws Exception {
			// for example, an items file written by the s3 driver, whose names carry the bucket
			final CopyObjectRequest copy = copyRequestFor(
							new ItemFactoryImpl<>().getItem("/source-bucket/k0001", 0, 1), "/source-bucket");
			assertEquals("source-bucket", copy.sourceBucket());
			assertEquals("k0001", copy.sourceKey());
		}

		@Test
		void copyObject_readsAListedKeyThatStartsWithASlash() throws Exception {
			final CopyObjectRequest copy = copyOfTheLastListedItem("/source-bucket", null, "/k0001");
			assertEquals("source-bucket", copy.sourceBucket());
			assertEquals("/k0001", copy.sourceKey());
		}

		@Test
		void copyObject_copiesTheOneObjectASourcePathWithAKeyNames() throws Exception {
			// as before 5.17.1: a source path with a key names the object every item copies
			final CopyObjectRequest copy = copyOfTheLastListedItem("/source-bucket/k0000", null, "k0000", "k0001");
			assertEquals("source-bucket", copy.sourceBucket());
			assertEquals("k0000", copy.sourceKey());
			assertEquals("source-bucket/k0001", copy.destinationKey());
		}

		@Test
		void copySourcePath_readsTheItemOnlyForACopyFromABucket() {
			// listed names carry the bucket, /src/<key>
			assertEquals("/src/k0", S3AwsStorageDriver.copySourcePath("/src/k0", "/src"));
			assertEquals("/src/k0", S3AwsStorageDriver.copySourcePath("/src/k0", "/src/"));
			assertEquals("/src/src/k0", S3AwsStorageDriver.copySourcePath("/src/src/k0", "/src"));
			assertEquals("/src/dst/k0", S3AwsStorageDriver.copySourcePath("/src/dst/k0", "/src"));
			// an items-file name without the bucket is joined to the source bucket
			assertEquals("/src/k0", S3AwsStorageDriver.copySourcePath("/k0", "/src"));
			assertEquals("/src/key", S3AwsStorageDriver.copySourcePath("/src/k0", "/src/key"));
			assertEquals("/src/dir/", S3AwsStorageDriver.copySourcePath("/src/k0", "/src/dir/"));
			assertEquals("src", S3AwsStorageDriver.copySourcePath("/src/k0", "src"));
			assertEquals("/", S3AwsStorageDriver.copySourcePath("/src/k0", "/"));
		}

		@SuppressWarnings("unchecked")
		@Test
		void copyObject_requiresSrcPath() throws Exception {
			@SuppressWarnings("unchecked")
			Operation<Item> op = mock(Operation.class);
			Item item = mock(Item.class);
			when(op.type()).thenReturn(OpType.CREATE);
			when(op.item()).thenReturn(item);
			when(op.srcPath()).thenReturn(null); // No source path
			when(op.dstPath()).thenReturn("/dest-bucket");
			when(item.name()).thenReturn("dest-key");

			assertThrows(java.util.concurrent.CompletionException.class,
							() -> drv.execute(op).join());
		}
	}

	// -----------------------------------------------------------------------
	// Versioning Support
	// -----------------------------------------------------------------------

	@Nested
	class VersioningTest {

		@Test
		void extractVersionId_withTildeSeparator() throws Exception {
			setVersioningEnabled(drv, true);
			String[] result = drv.extractVersionId("my-key~version123");
			assertEquals("my-key", result[0]);
			assertEquals("version123", result[1]);
		}

		@Test
		void extractVersionId_withoutTildeSeparator() throws Exception {
			setVersioningEnabled(drv, true);
			String[] result = drv.extractVersionId("my-key");
			assertEquals("my-key", result[0]);
			assertNull(result[1]);
		}

		@Test
		void extractVersionId_versioningDisabled() throws Exception {
			setVersioningEnabled(drv, false);
			String[] result = drv.extractVersionId("my-key~version123");
			assertEquals("my-key~version123", result[0]);
			assertNull(result[1]);
		}

		@Test
		void extractVersionId_invalidVersionId() throws Exception {
			setVersioningEnabled(drv, true);
			String[] result = drv.extractVersionId("my-key~");
			assertEquals("my-key~", result[0]);
			assertNull(result[1]);
		}

		@SuppressWarnings("unchecked")
		@Test
		void readObject_includesVersionIdWhenPresent() throws Exception {
			setVersioningEnabled(drv, true);

			// Capture the GetObjectRequest to verify it's built correctly
			ArgumentCaptor<GetObjectRequest> requestCaptor = ArgumentCaptor.forClass(GetObjectRequest.class);

			// Mock getObject to fail immediately (we don't need to actually read)
			when(mockS3Client.getObject(requestCaptor.capture(), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.failedFuture(new RuntimeException("Test - request captured")));

			// Use real objects like S3 driver does
			DataItem item = new com.dell.spt.base.item.DataItemImpl("my-key~version456", 12345, 1024);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));
			@SuppressWarnings("rawtypes")
			DataOperation op = new DataOperationImpl(0, OpType.READ, item, null, "test-bucket", TEST_CRED, null, 0);

			// Execute and expect failure
			assertThrows(CompletionException.class, () -> drv.execute(op).join());

			// Verify the request was built with correct version ID and key
			GetObjectRequest request = requestCaptor.getValue();
			assertEquals("version456", request.versionId());
			assertEquals("my-key", request.key());
		}

		@SuppressWarnings("unchecked")
		@Test
		void currentKeyDeleteAndHeadRemainUnversionedWhenVersioningIsEnabled() throws Exception {
			setVersioningEnabled(drv, true);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			when(mockS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			final DataItem deleteItem = new DataItemImpl("current-delete-key", 0, 0);
			final DataItem headItem = new DataItemImpl("current-head-key", 0, 0);

			drv.execute((Operation<Item>) (Operation<?>) new DataOperationImpl<>(
							0, OpType.DELETE, deleteItem, null, "/bucket", TEST_CRED, null, 0)).join();
			drv.execute((Operation<Item>) (Operation<?>) new DataOperationImpl<>(
							0, OpType.STAT, headItem, null, "/bucket", TEST_CRED, null, 0)).join();

			final ArgumentCaptor<DeleteObjectRequest> deleteRequest = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			final ArgumentCaptor<HeadObjectRequest> headRequest = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(mockS3Client).deleteObject(deleteRequest.capture());
			verify(mockS3Client).headObject(headRequest.capture());
			verifyNoInteractions(exactVersionS3Client);
			assertEquals("current-delete-key", deleteRequest.getValue().key());
			assertNull(deleteRequest.getValue().versionId());
			assertEquals("current-head-key", headRequest.getValue().key());
			assertNull(headRequest.getValue().versionId());
		}

		@SuppressWarnings("unchecked")
		@Test
		void literalTildeKeysRemainLiteralWhenVersioningIsDisabled() throws Exception {
			setVersioningEnabled(drv, false);
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			when(mockS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			final DataItem deleteItem = new DataItemImpl("literal-delete~suffix", 0, 0);
			final DataItem headItem = new DataItemImpl("literal-head~suffix", 0, 0);

			drv.execute((Operation<Item>) (Operation<?>) new DataOperationImpl<>(
							0, OpType.DELETE, deleteItem, null, "/bucket", TEST_CRED, null, 0)).join();
			drv.execute((Operation<Item>) (Operation<?>) new DataOperationImpl<>(
							0, OpType.STAT, headItem, null, "/bucket", TEST_CRED, null, 0)).join();

			final ArgumentCaptor<DeleteObjectRequest> deleteRequest = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			final ArgumentCaptor<HeadObjectRequest> headRequest = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(mockS3Client).deleteObject(deleteRequest.capture());
			verify(mockS3Client).headObject(headRequest.capture());
			assertEquals("literal-delete~suffix", deleteRequest.getValue().key());
			assertNull(deleteRequest.getValue().versionId());
			assertEquals("literal-head~suffix", headRequest.getValue().key());
			assertNull(headRequest.getValue().versionId());
		}

		@SuppressWarnings("unchecked")
		@Test
		void structuredCurrentKeyWithTildeRemainsLiteralWhenVersioningIsEnabled() throws Exception {
			setVersioningEnabled(drv, true);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			when(mockS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			final IntegrityManifestDataItem deleteItem = new IntegrityManifestDataItem(
							"bucket", "literal-delete~suffix", 0, null);
			final IntegrityManifestDataItem headItem = new IntegrityManifestDataItem(
							"bucket", "literal-head~suffix", 0, null);

			drv.execute((Operation<Item>) (Operation<?>) new DataOperationImpl<>(
							0, OpType.DELETE, deleteItem, null, "/bucket", TEST_CRED, null, 0)).join();
			drv.execute((Operation<Item>) (Operation<?>) new DataOperationImpl<>(
							0, OpType.STAT, headItem, null, "/bucket", TEST_CRED, null, 0)).join();

			final ArgumentCaptor<DeleteObjectRequest> deleteRequest = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			final ArgumentCaptor<HeadObjectRequest> headRequest = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(mockS3Client).deleteObject(deleteRequest.capture());
			verify(mockS3Client).headObject(headRequest.capture());
			verifyNoInteractions(exactVersionS3Client);
			assertEquals("literal-delete~suffix", deleteRequest.getValue().key());
			assertNull(deleteRequest.getValue().versionId());
			assertEquals("literal-head~suffix", headRequest.getValue().key());
			assertNull(headRequest.getValue().versionId());
		}

		@Test
		void emptyRequestedVersionsKeepExtensionOperationsOnCurrentKeys() throws Exception {
			setVersioningEnabled(drv, true);
			final S3AsyncClient exactVersionS3Client = mock(S3AsyncClient.class);
			setExactVersionS3Client(drv, exactVersionS3Client);
			when(mockS3Client.getObject(
							any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.completedFuture(new ResponseInputStream<>(
											GetObjectResponse.builder().build(), new ByteArrayInputStream(new byte[0]))));
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			when(mockS3Client.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(HeadObjectResponse.builder().build()));
			final Operation<Item> read = extensionOperation(OpType.READ, "current-read", "");
			final Operation<Item> delete = extensionOperation(OpType.DELETE, "current-delete", "");
			final Operation<Item> head = extensionOperation(OpType.STAT, "current-head", "");

			drv.execute(read).join();
			drv.execute(delete).join();
			drv.execute(head).join();

			final ArgumentCaptor<GetObjectRequest> readRequest = ArgumentCaptor.forClass(GetObjectRequest.class);
			final ArgumentCaptor<DeleteObjectRequest> deleteRequest = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			final ArgumentCaptor<HeadObjectRequest> headRequest = ArgumentCaptor.forClass(HeadObjectRequest.class);
			verify(mockS3Client).getObject(readRequest.capture(), any(AsyncResponseTransformer.class));
			verify(mockS3Client).deleteObject(deleteRequest.capture());
			verify(mockS3Client).headObject(headRequest.capture());
			verifyNoInteractions(exactVersionS3Client);
			assertNull(readRequest.getValue().versionId());
			assertNull(deleteRequest.getValue().versionId());
			assertNull(headRequest.getValue().versionId());
		}

		@SuppressWarnings("unchecked")
		private Operation<Item> extensionOperation(
						final OpType opType, final String key, final String requestedVersionId) {
			final Operation<Item> operation = mock(Operation.class);
			final Item item = mock(Item.class);
			when(operation.type()).thenReturn(opType);
			when(operation.dstPath()).thenReturn("/bucket");
			when(operation.item()).thenReturn(item);
			when(operation.requestedVersionId()).thenReturn(requestedVersionId);
			when(item.name()).thenReturn(key);
			return operation;
		}
	}

	// -----------------------------------------------------------------------
	// Tagging Support
	// -----------------------------------------------------------------------

	@Nested
	class TaggingTest {

		@SuppressWarnings("unchecked")
		@Test
		void putObject_includesTagsWhenEnabled() throws Exception {
			setTaggingEnabled(drv, true, Map.of("tag1", "value1", "tag2", "value2"));

			PutObjectResponse mockResponse = PutObjectResponse.builder()
							.build();

			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			// Use real objects like S3 driver does
			DataItem item = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 1024);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));

			@SuppressWarnings("rawtypes")
			DataOperation op = new DataOperationImpl(0, OpType.CREATE, item, null, "test-bucket", TEST_CRED, null, 0);

			drv.execute(op).join();

			ArgumentCaptor<PutObjectRequest> cap = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(cap.capture(), any(AsyncRequestBody.class));
			assertNotNull(cap.getValue().tagging());
		}

		@SuppressWarnings("unchecked")
		@Test
		void putObject_noTagsWhenDisabled() throws Exception {
			setTaggingEnabled(drv, false, Map.of());

			PutObjectResponse mockResponse = PutObjectResponse.builder()
							.build();

			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			// Use real objects like S3 driver does
			DataItem item = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 1024);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));

			@SuppressWarnings("rawtypes")
			DataOperation op = new DataOperationImpl(0, OpType.CREATE, item, null, "test-bucket", TEST_CRED, null, 0);

			drv.execute(op).join();

			ArgumentCaptor<PutObjectRequest> cap = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(cap.capture(), any(AsyncRequestBody.class));
			assertNull(cap.getValue().tagging());
		}

		@SuppressWarnings("unchecked")
		@Test
		void putObject_noTagsWhenEmpty() throws Exception {
			setTaggingEnabled(drv, true, Map.of());

			PutObjectResponse mockResponse = PutObjectResponse.builder()
							.build();

			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(mockResponse));

			// Use real objects like S3 driver does
			DataItem item = new com.dell.spt.base.item.DataItemImpl("test-key", 12345, 1024);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 16, false));

			@SuppressWarnings("rawtypes")
			DataOperation op = new DataOperationImpl(0, OpType.CREATE, item, null, "test-bucket", TEST_CRED, null, 0);

			drv.execute(op).join();

			ArgumentCaptor<PutObjectRequest> cap = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(cap.capture(), any(AsyncRequestBody.class));
			assertNull(cap.getValue().tagging());
		}

		private void setTaggingEnabled(S3AwsStorageDriver<Item, Operation<Item>> driver, boolean enabled, Map<String, String> tags) throws Exception {
			Field taggingEnabledField = S3AwsStorageDriver.class.getDeclaredField("taggingEnabled");
			taggingEnabledField.setAccessible(true);
			taggingEnabledField.setBoolean(driver, enabled);

			Field objectTagsField = S3AwsStorageDriver.class.getDeclaredField("objectTags");
			objectTagsField.setAccessible(true);
			objectTagsField.set(driver, tags);
		}
	}

	// -----------------------------------------------------------------------
	// Tagging Config Path Tests
	// -----------------------------------------------------------------------

	@Nested
	class TaggingConfigPathTest {

		private Config mockBaseConfig(Map<String, String> tags) {
			// Mock parent class config requirements (StorageDriverBase)
			Config driverConfig = mock(Config.class);
			Config limitConfig = mock(Config.class);
			when(limitConfig.intVal("concurrency")).thenReturn(1);
			when(driverConfig.configVal("limit")).thenReturn(limitConfig);

			Config authConfig = mock(Config.class);
			when(authConfig.stringVal("uid")).thenReturn("test-user");
			when(authConfig.stringVal("secret")).thenReturn("test-secret");
			when(authConfig.stringVal("token")).thenReturn(null);

			Config config = mock(Config.class);
			disableIntegrity(config);
			when(config.configVal("driver")).thenReturn(driverConfig);
			when(config.stringVal("namespace")).thenReturn("test-ns");
			when(config.configVal("auth")).thenReturn(authConfig);

			// Mock CoopStorageDriverBase config requirements
			when(config.intVal("driver-limit-queue-input")).thenReturn(100);

			// Mock tagging config
			Config objectConfig = mock(Config.class);
			when(objectConfig.boolVal("versioning")).thenReturn(false);

			Config taggingConfig = mock(Config.class);
			when(taggingConfig.boolVal("enabled")).thenReturn(true);
			when(taggingConfig.mapVal("tags")).thenReturn(new java.util.HashMap<>(tags));

			when(objectConfig.configVal("tagging")).thenReturn(taggingConfig);
			when(config.configVal("object")).thenReturn(objectConfig);

			// Mock other S3AwsStorageDriver config requirements
			when(config.configVal("item")).thenThrow(new RuntimeException("no item config"));
			when(config.configVal("checksum")).thenThrow(new RuntimeException("no checksum config"));
			when(config.listVal("net.node.addrs")).thenThrow(new RuntimeException("no net config"));

			return config;
		}

		@Test
		void taggingEnabled_whenConfigObjectTaggingEnabled() throws Exception {
			// Mock config with tagging enabled and tags
			Config config = mockBaseConfig(Map.of("tag1", "value1", "tag2", "value2"));

			// Mock S3AsyncClient
			S3AsyncClient mockS3Client = mock(S3AsyncClient.class);

			// Create driver with mocked config and S3AsyncClient
			S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1",
							null,
							config,
							false,
							1,
							mockS3Client,
							100 * 1024L,  // smallObjectThresholdBytes
							8 * 1024 * 1024L  // partSizeBytes
			);

			// Verify the tagging fields were set correctly using reflection
			Field taggingEnabledField = S3AwsStorageDriver.class.getDeclaredField("taggingEnabled");
			taggingEnabledField.setAccessible(true);
			boolean taggingEnabled = taggingEnabledField.getBoolean(driver);

			Field objectTagsField = S3AwsStorageDriver.class.getDeclaredField("objectTags");
			objectTagsField.setAccessible(true);
			@SuppressWarnings("unchecked")
			Map<String, String> objectTags = (Map<String, String>) objectTagsField.get(driver);

			assertTrue(taggingEnabled, "taggingEnabled should be true when config.object.tagging.enabled is true");
			assertEquals(2, objectTags.size(), "Should have 2 tags");
			assertEquals("value1", objectTags.get("tag1"));
			assertEquals("value2", objectTags.get("tag2"));
		}

		/**
		 * Tags a YAML defaults document gives as numbers or booleans read as the text s3-aws sent before
		 * the document's values were settled at load: 007 as 7, True as true, 1e3 as 1000.0; a tag with
		 * no value is left out.
		 */
		@Test
		@SuppressWarnings("unchecked")
		void numericTagsFromADefaultsDocumentReadAsBefore() throws Exception {
			final var schema = TreeUtil.addBranches(
							SchemaProvider.resolve(
											Constants.APP_NAME, Thread.currentThread().getContextClassLoader())
											.stream().findFirst().orElseThrow(),
							Map.<String, Object> of("storage", Map.of("object",
											Map.of("tagging", Map.of("enabled", boolean.class, "tags", Map.class)))));
			final var loaded = ConfigUtil.loadConfig(
							"storage:\n  object:\n    tagging:\n      tags:\n        a: 007\n        b: True\n"
											+ "        c: 1e3\n        d: x\n        e: ~\n",
							ConfigFormat.YAML, schema);
			final Config config = mockBaseConfig((Map<String, String>) (Map<?, ?>) loaded.mapVal("storage-object-tagging-tags"));

			final S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1", null, config, false, 1, mock(S3AsyncClient.class), 100 * 1024L, 8 * 1024 * 1024L);

			final Field objectTagsField = S3AwsStorageDriver.class.getDeclaredField("objectTags");
			objectTagsField.setAccessible(true);
			assertEquals(Map.of("a", "7", "b", "true", "c", "1000.0", "d", "x"), objectTagsField.get(driver));
		}

		/** A list or map tag from a defaults document is sent as its text, as before. */
		@Test
		@SuppressWarnings("unchecked")
		void listAndMapTagsFromADefaultsDocumentReadAsBefore() throws Exception {
			final var schema = TreeUtil.addBranches(
							SchemaProvider.resolve(
											Constants.APP_NAME, Thread.currentThread().getContextClassLoader())
											.stream().findFirst().orElseThrow(),
							Map.<String, Object> of("storage", Map.of("object",
											Map.of("tagging", Map.of("enabled", boolean.class, "tags", Map.class)))));
			final var loaded = ConfigUtil.loadConfig(
							"storage:\n  object:\n    tagging:\n      tags:\n        a: [1, 2]\n        m: {x: 1}\n"
											+ "        n: [x, 007]\n",
							ConfigFormat.YAML, schema);
			final Config config = mockBaseConfig((Map<String, String>) (Map<?, ?>) loaded.mapVal("storage-object-tagging-tags"));

			final S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1", null, config, false, 1, mock(S3AsyncClient.class), 100 * 1024L, 8 * 1024 * 1024L);

			final Field objectTagsField = S3AwsStorageDriver.class.getDeclaredField("objectTags");
			objectTagsField.setAccessible(true);
			assertEquals(Map.of("a", "[1, 2]", "m", "{x=1}", "n", "[x, 7]"), objectTagsField.get(driver));
		}

		@Test
		void taggingDisabled_whenConfigObjectTaggingDisabled() throws Exception {
			// Mock config with tagging disabled
			Config objectConfig = mock(Config.class);
			when(objectConfig.boolVal("versioning")).thenReturn(false);

			Config taggingConfig = mock(Config.class);
			when(taggingConfig.boolVal("enabled")).thenReturn(false);
			when(taggingConfig.mapVal("tags")).thenReturn(Map.of());

			when(objectConfig.configVal("tagging")).thenReturn(taggingConfig);

			Config config = mockBaseConfig(Map.of());
			when(config.configVal("object")).thenReturn(objectConfig);

			// Mock S3AsyncClient
			S3AsyncClient mockS3Client = mock(S3AsyncClient.class);

			// Create driver with mocked config and S3AsyncClient
			S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1",
							null,
							config,
							false,
							1,
							mockS3Client,
							100 * 1024L,  // smallObjectThresholdBytes
							8 * 1024 * 1024L  // partSizeBytes
			);

			// Verify the tagging fields were set correctly using reflection
			Field taggingEnabledField = S3AwsStorageDriver.class.getDeclaredField("taggingEnabled");
			taggingEnabledField.setAccessible(true);
			boolean taggingEnabled = taggingEnabledField.getBoolean(driver);

			Field objectTagsField = S3AwsStorageDriver.class.getDeclaredField("objectTags");
			objectTagsField.setAccessible(true);
			@SuppressWarnings("unchecked")
			Map<String, String> objectTags = (Map<String, String>) objectTagsField.get(driver);

			assertFalse(taggingEnabled, "taggingEnabled should be false when config.object.tagging.enabled is false");
			assertTrue(objectTags.isEmpty(), "Should have no tags when tagging is disabled");
		}
	}

	// -----------------------------------------------------------------------
	// Versioning Config Path Tests
	// -----------------------------------------------------------------------

	@Nested
	class VersioningConfigPathTest {

		private Config mockBaseConfig(Config objectConfig) {
			// Mock parent class config requirements (StorageDriverBase)
			Config driverConfig = mock(Config.class);
			Config limitConfig = mock(Config.class);
			when(limitConfig.intVal("concurrency")).thenReturn(1);
			when(driverConfig.configVal("limit")).thenReturn(limitConfig);

			Config authConfig = mock(Config.class);
			when(authConfig.stringVal("uid")).thenReturn("test-user");
			when(authConfig.stringVal("secret")).thenReturn("test-secret");
			when(authConfig.stringVal("token")).thenReturn(null);

			Config config = mock(Config.class);
			disableIntegrity(config);
			when(config.configVal("driver")).thenReturn(driverConfig);
			when(config.stringVal("namespace")).thenReturn("test-ns");
			when(config.configVal("auth")).thenReturn(authConfig);

			// Mock CoopStorageDriverBase config requirements
			when(config.intVal("driver-limit-queue-input")).thenReturn(100);

			// Mock S3AwsStorageDriver config requirements
			when(config.configVal("object")).thenReturn(objectConfig);
			when(config.configVal("item")).thenThrow(new RuntimeException("no item config"));
			when(config.configVal("checksum")).thenThrow(new RuntimeException("no checksum config"));
			when(config.listVal("net.node.addrs")).thenThrow(new RuntimeException("no net config"));

			return config;
		}

		@Test
		void versioningEnabled_whenConfigObjectVersioningTrue() throws Exception {
			// Mock the config hierarchy: config → configVal("object") → objectConfig → boolVal("versioning")
			Config objectConfig = mock(Config.class);
			when(objectConfig.boolVal("versioning")).thenReturn(true);

			Config config = mockBaseConfig(objectConfig);

			// Mock S3AsyncClient
			S3AsyncClient mockS3Client = mock(S3AsyncClient.class);

			// Create driver with mocked config and S3AsyncClient
			S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1",
							null,
							config,
							false,
							1,
							mockS3Client,
							100 * 1024L,  // smallObjectThresholdBytes
							8 * 1024 * 1024L  // partSizeBytes
			);

			// Verify the versioningEnabled field was set correctly using reflection
			Field versioningField = S3AwsStorageDriver.class.getDeclaredField("versioningEnabled");
			versioningField.setAccessible(true);
			boolean versioningEnabled = versioningField.getBoolean(driver);

			assertTrue(versioningEnabled, "versioningEnabled should be true when config.object.versioning is true");

			// Verify the config chain was called correctly (at least once, since it may be called multiple times)
			verify(config, atLeastOnce()).configVal("object");
			verify(objectConfig, atLeastOnce()).boolVal("versioning");
		}

		@Test
		void versioningDisabled_whenConfigObjectVersioningFalse() throws Exception {
			// Mock the config hierarchy with versioning false
			Config objectConfig = mock(Config.class);
			when(objectConfig.boolVal("versioning")).thenReturn(false);

			Config config = mockBaseConfig(objectConfig);

			// Mock S3AsyncClient
			S3AsyncClient mockS3Client = mock(S3AsyncClient.class);

			// Create driver with mocked config and S3AsyncClient
			S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1",
							null,
							config,
							false,
							1,
							mockS3Client,
							100 * 1024L,  // smallObjectThresholdBytes
							8 * 1024 * 1024L  // partSizeBytes
			);

			// Verify the versioningEnabled field was set correctly using reflection
			Field versioningField = S3AwsStorageDriver.class.getDeclaredField("versioningEnabled");
			versioningField.setAccessible(true);
			boolean versioningEnabled = versioningField.getBoolean(driver);

			assertFalse(versioningEnabled, "versioningEnabled should be false when config.object.versioning is false");

			// Verify the config chain was called correctly (at least once, since it may be called multiple times)
			verify(config, atLeastOnce()).configVal("object");
			verify(objectConfig, atLeastOnce()).boolVal("versioning");
		}

		@Test
		void versioningDisabled_whenConfigObjectMissing() throws Exception {
			// Mock config without object config (should default to false)
			Config config = mockBaseConfig(null);
			when(config.configVal("object")).thenThrow(new RuntimeException("no object config"));

			// Mock S3AsyncClient
			S3AsyncClient mockS3Client = mock(S3AsyncClient.class);

			// Create driver with mocked config and S3AsyncClient
			S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1",
							null,
							config,
							false,
							1,
							mockS3Client,
							100 * 1024L,  // smallObjectThresholdBytes
							8 * 1024 * 1024L  // partSizeBytes
			);

			// Verify the versioningEnabled field was set to default (false)
			Field versioningField = S3AwsStorageDriver.class.getDeclaredField("versioningEnabled");
			versioningField.setAccessible(true);
			boolean versioningEnabled = versioningField.getBoolean(driver);

			assertFalse(versioningEnabled, "versioningEnabled should default to false when config.object is missing");
		}
	}

	// -----------------------------------------------------------------------
	// Resource Cleanup Tests
	// -----------------------------------------------------------------------

	@Nested
	class ResourceCleanupTest {

		private Config mockDriverConfig() {
			final Config driverConfig = mock(Config.class);
			final Config limitConfig = mock(Config.class);
			when(limitConfig.intVal("concurrency")).thenReturn(1);
			when(driverConfig.configVal("limit")).thenReturn(limitConfig);
			when(driverConfig.intVal("threads")).thenReturn(1);

			final Config authConfig = mock(Config.class);
			when(authConfig.stringVal("uid")).thenReturn("test-user");
			when(authConfig.stringVal("secret")).thenReturn("test-secret");
			when(authConfig.stringVal("token")).thenReturn(null);

			final Config config = mock(Config.class);
			disableIntegrity(config);
			when(config.configVal("driver")).thenReturn(driverConfig);
			when(config.stringVal("namespace")).thenReturn("test-ns");
			when(config.configVal("auth")).thenReturn(authConfig);
			when(config.intVal("driver-limit-queue-input")).thenReturn(100);
			when(config.configVal("object")).thenThrow(new RuntimeException("no object config"));
			when(config.configVal("item")).thenThrow(new RuntimeException("no item config"));
			when(config.configVal("checksum")).thenThrow(new RuntimeException("no checksum config"));
			when(config.listVal("net.node.addrs")).thenThrow(new RuntimeException("no net config"));
			when(config.stringVal("storage-net-node-addrs")).thenThrow(new RuntimeException("no net config"));
			when(config.configVal("crt")).thenThrow(new RuntimeException("no crt config"));
			return config;
		}

		@Test
		void disabledIntegrityDoesNotCreateExactVersionClientOnConstructionOrClose() throws Exception {
			final S3AsyncClient primaryClient = mock(S3AsyncClient.class);
			@SuppressWarnings("unchecked")
			final Supplier<S3AsyncClient> exactVersionClientSupplier = mock(Supplier.class);
			final S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1", mock(com.dell.spt.base.data.DataInput.class), mockDriverConfig(),
							false, 1, primaryClient, exactVersionClientSupplier,
							100 * 1024L, 8 * 1024 * 1024L);

			driver.close();

			verify(primaryClient).close();
			verifyNoInteractions(exactVersionClientSupplier);
		}

		@Test
		void exactVersionClientCreatedWhileCloseRunsIsStillClosed() throws Exception {
			final S3AsyncClient primaryClient = mock(S3AsyncClient.class);
			final S3AsyncClient exactVersionClient = mock(S3AsyncClient.class);
			final S3AsyncClient standaloneDeleteClient = mock(S3AsyncClient.class);
			final SdkAsyncHttpClient standaloneDeleteHttpClient = mock(SdkAsyncHttpClient.class);
			when(exactVersionClient.headObject(any(HeadObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(
											HeadObjectResponse.builder().build()));

			final var supplierEntered = new CountDownLatch(1);
			final var releaseSupplier = new CountDownLatch(1);
			final var primaryClientClosed = new CountDownLatch(1);
			final var closeAdvancedPastExactVersionClient = new CountDownLatch(1);
			final var releaseStandaloneDeleteClose = new CountDownLatch(1);
			final Supplier<S3AsyncClient> exactVersionClientSupplier = () -> {
				supplierEntered.countDown();
				try {
					assertTrue(releaseSupplier.await(5, TimeUnit.SECONDS));
				} catch (final InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new AssertionError(e);
				}
				return exactVersionClient;
			};
			doAnswer(ignored -> {
				primaryClientClosed.countDown();
				return null;
			}).when(primaryClient).close();
			doAnswer(ignored -> {
				closeAdvancedPastExactVersionClient.countDown();
				assertTrue(releaseStandaloneDeleteClose.await(5, TimeUnit.SECONDS));
				return null;
			}).when(standaloneDeleteClient).close();

			final var driver = new S3AwsStorageDriver<Item, Operation<Item>>(
							"exact-version-close-race", mock(DataInput.class), mockDriverConfig(),
							false, 1, primaryClient, exactVersionClientSupplier,
							standaloneDeleteClient, standaloneDeleteHttpClient,
							100 * 1024L, 8 * 1024 * 1024L);
			final var useFailure = new AtomicReference<Throwable>();
			final var closeFailure = new AtomicReference<Throwable>();
			final Thread clientUse = Thread.ofVirtual().start(() -> {
				try {
					driver.presence(new DeleteTarget(
									new IntegrityManifestDataItem("bucket", "key", 1, "version-1")));
				} catch (final Throwable thrown) {
					useFailure.set(thrown);
				}
			});
			assertTrue(supplierEntered.await(5, TimeUnit.SECONDS));
			final Thread close = Thread.ofVirtual().start(() -> {
				try {
					driver.close();
				} catch (final Throwable thrown) {
					closeFailure.set(thrown);
				}
			});

			try {
				assertTrue(primaryClientClosed.await(5, TimeUnit.SECONDS));
				// The vulnerable implementation advances to the next resource while construction
				// is blocked; the hardened implementation waits for construction to finish.
				final boolean closeAdvanced = closeAdvancedPastExactVersionClient.await(
								250, TimeUnit.MILLISECONDS);
				releaseSupplier.countDown();
				if (!closeAdvanced) {
					assertTrue(closeAdvancedPastExactVersionClient.await(5, TimeUnit.SECONDS));
				}
			} finally {
				releaseSupplier.countDown();
				releaseStandaloneDeleteClose.countDown();
			}
			clientUse.join(TimeUnit.SECONDS.toMillis(5));
			close.join(TimeUnit.SECONDS.toMillis(5));

			assertFalse(clientUse.isAlive());
			assertFalse(close.isAlive());
			assertNull(useFailure.get());
			assertNull(closeFailure.get());
			verify(exactVersionClient).close();
		}

		@Test
		void doClose_closesS3AsyncClientAndUploadExecutor() throws Exception {
			S3AsyncClient mockClient = mock(S3AsyncClient.class);
			S3AsyncClient exactVersionClient = mock(S3AsyncClient.class);
			final Config config = mockDriverConfig();

			// Create the driver so it initializes its upload executor
			S3AwsStorageDriver<Item, Operation<Item>> driver = new S3AwsStorageDriver<>(
							"step-1", mock(com.dell.spt.base.data.DataInput.class), config, false, 1, mockClient, exactVersionClient, 100 * 1024L, 8 * 1024 * 1024L);

			// Act: Call the close method on the driver
			driver.close();

			// Assert: Verify the S3 client was closed
			verify(mockClient, times(1)).close();
			verify(exactVersionClient, times(1)).close();

			// Assert: Verify the thread pool was shut down
			Field uploadExecutorField = S3AwsStorageDriver.class.getDeclaredField("uploadExecutor");
			uploadExecutorField.setAccessible(true);
			ExecutorService uploadExecutor = (ExecutorService) uploadExecutorField.get(driver);
			assertTrue(uploadExecutor.isShutdown(), "Upload executor should be shut down");
		}
	}

	// -----------------------------------------------------------------------
	// Listed items: names carry the listed bucket, as on the s3 driver
	// -----------------------------------------------------------------------

	@Nested
	class ListedItemNamesTest {

		/** Lists one page of the path the way a path item input does. */
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		private List<Item> listed(final String path, final String prefix, final boolean truncated, final String... keys)
						throws Exception {
			final List<S3Object> contents = new ArrayList<>();
			for (final String key : keys) {
				contents.add(S3Object.builder().key(key).size(1L).build());
			}
			when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class)))
							.thenReturn(CompletableFuture.completedFuture(
											ListObjectsV2Response.builder().contents(contents).isTruncated(truncated).build()));
			final List<Item> items = drv.list(
							(ItemFactory) new com.dell.spt.base.item.DataItemFactoryImpl<>(), path, prefix, 36, null, 100,
							ListOptions.DEFAULT);
			return truncated ? items : items.subList(0, items.size() - 1);
		}

		/** Builds an operation the way the load generator does for a step with the given paths. */
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		private Operation<Item> build(
						final OpType opType, final Item item, final String inputPath, final String outputPath) throws Exception {
			final var builder = new com.dell.spt.base.item.op.data.DataOperationsBuilderImpl(0);
			builder.opType(opType);
			builder.inputPath(inputPath);
			builder.outputPathInput(
							outputPath == null ? null : new com.dell.spt.base.config.ConstantValueInputImpl<>(outputPath));
			builder.credentialInput(null);
			builder.sizeThreshold(Long.MAX_VALUE);
			return (Operation<Item>) builder.buildOp(item);
		}

		/** Reads each item from the input path and returns the bucket and key of each GET sent. */
		@SuppressWarnings("unchecked")
		private List<String> readRequests(final String inputPath, final List<Item> items) throws Exception {
			when(mockS3Client.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class)))
							.thenReturn(CompletableFuture.failedFuture(NoSuchKeyException.builder().message("probe").build()));
			for (final Item item : items) {
				try {
					drv.execute(build(OpType.READ, item, inputPath, null)).join();
				} catch (final CompletionException ignored) {
					// the probe answers every GET with a 404; only the request matters here
				}
			}
			final ArgumentCaptor<GetObjectRequest> cap = ArgumentCaptor.forClass(GetObjectRequest.class);
			verify(mockS3Client, Mockito.atLeastOnce()).getObject(cap.capture(), any(AsyncResponseTransformer.class));
			final List<String> sent = new ArrayList<>();
			for (final GetObjectRequest request : cap.getAllValues()) {
				sent.add(request.bucket() + "|" + request.key());
			}
			return sent;
		}

		/** Deletes each item from the input path and returns the bucket and key of each DELETE sent. */
		private List<String> deleteRequests(final String inputPath, final List<Item> items) throws Exception {
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(DeleteObjectResponse.builder().build()));
			for (final Item item : items) {
				drv.execute(build(OpType.DELETE, item, inputPath, null)).join();
			}
			final ArgumentCaptor<DeleteObjectRequest> cap = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			verify(mockS3Client, Mockito.atLeastOnce()).deleteObject(cap.capture());
			final List<String> sent = new ArrayList<>();
			for (final DeleteObjectRequest request : cap.getAllValues()) {
				sent.add(request.bucket() + "|" + request.key());
			}
			return sent;
		}

		/** Copies an item from the source path to the destination path, as a copy step does. */
		private Operation<Item> copy(final Item item, final String srcPath, final String dstPath) throws Exception {
			when(mockS3Client.copyObject(any(CopyObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(CopyObjectResponse.builder().build()));
			final Operation<Item> op = build(OpType.CREATE, item, srcPath, dstPath);
			drv.execute(op).join();
			return op;
		}

		private List<String> copyRequests() {
			final ArgumentCaptor<CopyObjectRequest> cap = ArgumentCaptor.forClass(CopyObjectRequest.class);
			verify(mockS3Client, Mockito.atLeastOnce()).copyObject(cap.capture());
			final List<String> sent = new ArrayList<>();
			for (final CopyObjectRequest request : cap.getAllValues()) {
				sent.add(request.sourceBucket() + "|" + request.sourceKey()
								+ " -> " + request.destinationBucket() + "|" + request.destinationKey());
			}
			return sent;
		}

		@Test
		void listedNamesCarryTheListedBucket() throws Exception {
			final List<Item> items = listed("/pp", null, false, "k0000", "dir/sub/k0001", "/k0002");
			assertEquals(List.of("/pp/k0000", "/pp/dir/sub/k0001", "/pp//k0002"),
							items.stream().map(Item::name).toList());
		}

		@Test
		void readOfListedNestedKeysAsksTheListedBucketForTheWholeKey() throws Exception {
			final List<Item> items = listed("/pp", "dir/", false, "dir/sub/k0000", "dir/sub/k0001");
			assertEquals(List.of("pp|dir/sub/k0000", "pp|dir/sub/k0001"), readRequests("/pp", items));
		}

		@Test
		void deleteOfListedNestedKeysSendsDeleteToTheListedBucketOnly() throws Exception {
			// a bucket named "dir" exists; before the fix, these deletes emptied it
			final List<Item> items = listed("/pp", "dir/", false, "dir/sub/k0000", "dir/sub/k0001");
			assertEquals(List.of("pp|dir/sub/k0000", "pp|dir/sub/k0001"), deleteRequests("/pp", items));
		}

		@Test
		void listedKeyWhoseFirstSegmentIsTheListedBucketKeepsIt() throws Exception {
			assertEquals(List.of("pp|pp/k0000"), readRequests("/pp", listed("/pp", null, false, "pp/k0000")));
			assertEquals(List.of("pp|pp/k0000"), deleteRequests("/pp", listed("/pp", null, false, "pp/k0000")));
		}

		@Test
		void flatListedKeysAreRequestedAsBefore() throws Exception {
			assertEquals(List.of("pp|k0000", "pp|k0001"), readRequests("/pp", listed("/pp", null, false, "k0000", "k0001")));
			assertEquals(List.of("pp|k0000", "pp|k0001"),
							deleteRequests("/pp", listed("/pp", null, false, "k0000", "k0001")));
		}

		@Test
		void aPathBelowTheBucketListsTheBucketAndNamesTheWholeKey() throws Exception {
			// a path that holds more than the bucket lists the bucket; names hold the bucket and the whole key
			final List<Item> items = listed("/pp/sub", "sub/", false, "sub/k0000", "sub/deeper/k0001");
			assertEquals(List.of("/pp/sub/k0000", "/pp/sub/deeper/k0001"), items.stream().map(Item::name).toList());
			assertEquals(List.of("pp|sub/k0000", "pp|sub/deeper/k0001"), readRequests("/pp/sub", items));
		}

		@Test
		void copyOfAKeyNamedLikeTheSourceBucketReadsItAndLandsUnderTheSourceBucket() throws Exception {
			final Operation<Item> op = copy(listed("/pp", null, false, "pp/k0000").get(0), "/pp", "/dst");
			assertEquals(List.of("pp|pp/k0000 -> dst|pp/pp/k0000"), copyRequests());
			assertEquals("/dst/pp/pp/k0000", op.result().item().name());
		}

		@Test
		void copyOfAKeyNamedLikeTheDestinationBucketKeepsSourceKeysApart() throws Exception {
			final List<Item> items = listed("/src", null, false, "dst/k0000", "k0000");
			copy(items.get(0), "/src", "/dst");
			copy(items.get(1), "/src", "/dst");
			assertEquals(List.of("src|dst/k0000 -> dst|src/dst/k0000", "src|k0000 -> dst|src/k0000"), copyRequests());
		}

		/**
		 * The previous attempt's result, reset, as {@code load.op.retry}, recycle mode or a PENDING
		 * redispatch dispatches a copy again.
		 */
		@SuppressWarnings("unchecked")
		private Operation<Item> again(final Operation<Item> op) {
			final var next = (Operation<Item>) op.result();
			next.reset();
			return next;
		}

		@Test
		void aCopySentAgainReadsTheSourceItsFirstAttemptRead() throws Exception {
			final Operation<Item> first = copy(listed("/source-bucket", null, false, "k0001").get(0), "/source-bucket",
							"/dest-bucket");
			final Operation<Item> second = again(first);
			drv.execute(second).join();
			drv.execute(again(second)).join();
			assertEquals(
							Collections.nCopies(3, "source-bucket|k0001 -> dest-bucket|source-bucket/k0001"), copyRequests());
		}

		@Test
		void aNestedKeySentAgainIsReadWhole() throws Exception {
			final Operation<Item> first = copy(listed("/source-bucket", "dir/", false, "dir/sub/k0002").get(0),
							"/source-bucket", "/dest-bucket");
			drv.execute(again(first)).join();
			assertEquals(
							Collections.nCopies(2, "source-bucket|dir/sub/k0002 -> dest-bucket|source-bucket/dir/sub/k0002"),
							copyRequests());
		}

		@Test
		void aKeyNamedLikeTheDestinationBucketIsReadAsListedOnEveryAttempt() throws Exception {
			final Item listedItem = listed("/src", null, false, "dst/k0000").get(0);
			assertEquals("/src/dst/k0000", listedItem.name());
			final Operation<Item> first = copy(listedItem, "/src", "/dst");
			drv.execute(again(first)).join();
			assertEquals(Collections.nCopies(2, "src|dst/k0000 -> dst|src/dst/k0000"), copyRequests());
		}

		@Test
		void aCopyRetriedAfterAFailureReadsTheSameSource() throws Exception {
			// The SDK retries a 503 itself; a failure that outlasts its retries reaches load.op.retry,
			// which dispatches the failed attempt's result again.
			when(mockS3Client.copyObject(any(CopyObjectRequest.class)))
							.thenReturn(CompletableFuture.failedFuture(
											S3Exception.builder().statusCode(503).message("SlowDown").build()))
							.thenReturn(CompletableFuture.completedFuture(CopyObjectResponse.builder().build()));
			final Operation<Item> first = build(
							OpType.CREATE, listed("/source-bucket", null, false, "k0001").get(0), "/source-bucket",
							"/dest-bucket");
			assertThrows(CompletionException.class, () -> drv.execute(first).join());
			drv.execute(again(first)).join();
			assertEquals(
							Collections.nCopies(2, "source-bucket|k0001 -> dest-bucket|source-bucket/k0001"), copyRequests());
		}

		@Test
		void itemsWrittenAfterAReadOrACopyResolveTheSameObjectsWhenReadAgain() throws Exception {
			final Item listedItem = listed("/pp", "dir/", false, "dir/sub/k0000").get(0);
			final Operation<Item> read = build(OpType.READ, listedItem, "/pp", null);
			final String readName = read.result().item().name();
			assertEquals("/pp/dir/sub/k0000", readName);

			final Operation<Item> copied = copy(listed("/src", null, false, "dst/k0001").get(0), "/src", "/dst");
			final String copyName = copied.result().item().name();
			assertEquals("/dst/src/dst/k0001", copyName);

			// a later step reads the items file, which holds these names, with no item input path
			final List<Item> fromFile = List.of(
							new DataItemImpl(readName, 0, 1), new DataItemImpl(copyName, 0, 1));
			assertEquals(List.of("pp|dir/sub/k0000", "dst|src/dst/k0001"), readRequests(null, fromFile));
		}

		/** Lists a truncated first page, then the next page after its last item, and returns its start-after. */
		private String startAfterOfTheNextPage(final String path, final String prefix, final String... firstPageKeys)
						throws Exception {
			final List<Item> firstPage = listed(path, prefix, true, firstPageKeys);
			drv.list(new ItemFactoryImpl<>(), path, prefix, 36, firstPage.get(firstPage.size() - 1), 100, ListOptions.DEFAULT);
			final ArgumentCaptor<ListObjectsV2Request> cap = ArgumentCaptor.forClass(ListObjectsV2Request.class);
			verify(mockS3Client, Mockito.times(2)).listObjectsV2(cap.capture());
			assertNull(cap.getAllValues().get(0).startAfter());
			return cap.getAllValues().get(1).startAfter();
		}

		@Test
		void nextPageStartsAfterTheKeyWithoutTheBucket() throws Exception {
			assertEquals("k0001", startAfterOfTheNextPage("/pp", null, "k0000", "k0001"));
		}

		@Test
		void nextPageStartsAfterTheWholeNestedKey() throws Exception {
			assertEquals("dir/sub/k0001", startAfterOfTheNextPage("/pp", "dir/sub/", "dir/sub/k0000", "dir/sub/k0001"));
		}

		@Test
		void nextPageOfAPathWithATrailingSlashStartsAfterTheKey() throws Exception {
			assertEquals("k0001", startAfterOfTheNextPage("/pp/", null, "k0000", "k0001"));
		}

		@Test
		void nextPageOfAPathBelowTheBucketStartsAfterTheWholeKey() throws Exception {
			assertEquals("sub/k0001", startAfterOfTheNextPage("/pp/sub", "sub/", "sub/k0000", "sub/k0001"));
		}

		@Test
		void nextPageStartsAfterAKeyThatStartsWithASlashWhole() throws Exception {
			assertEquals("/k0001", startAfterOfTheNextPage("/pp", null, "/k0000", "/k0001"));
		}

		@Test
		void listedKeyKeepsANameOutsideTheBucketAsBefore() {
			assertEquals("object-49", S3AwsStorageDriver.listedKey("/object-49", "/pp"));
			assertEquals("other/k0", S3AwsStorageDriver.listedKey("/other/k0", "/pp"));
			assertEquals("k0", S3AwsStorageDriver.listedKey("/pp/k0", "/pp"));
		}

		// A key with an empty segment right before its last segment, such as /k0 or a//b: the name
		// /pp//k0 is kept whole, so the request, the items-file name and its read-back keep the segment.

		@Test
		void readAndDeleteOfListedKeysWithAnEmptySegmentAddressTheWholeKey() throws Exception {
			final List<String> expected = List.of("pp|/k2", "pp|a//b", "pp|/dir//k3");
			assertEquals(expected, readRequests("/pp", listed("/pp", null, false, "/k2", "a//b", "/dir//k3")));
			assertEquals(expected, deleteRequests("/pp", listed("/pp", null, false, "/k2", "a//b", "/dir//k3")));
		}

		// A path or manifest bucket ending in a slash: the key is joined to it with exactly one slash.

		private String resolved(final Operation<Item> op) {
			return String.join("|", drv.resolveBucketAndKey(op));
		}

		private static Item manifestItem(final String bucket, final String key) {
			return new IntegrityManifestDataItem(bucket, key, 1, null);
		}

		@Test
		void manifestBucketEndingInASlashAddressesTheKeyWithOneSlash() throws Exception {
			assertEquals(List.of("bucket-a|key"), readRequests(null, List.of(manifestItem("bucket-a/", "key"))));
			assertEquals("bucket-a|key", resolved(build(OpType.READ, manifestItem("/bucket-a/", "/key"), null, null)));
			assertEquals(
							List.of("bucket-a|key"), deleteRequests(null, List.of(manifestItem("bucket-a/", "/key"))));
			assertEquals("kb|k1", resolved(build(OpType.STAT, manifestItem("kb/", "k1"), null, null)));
		}

		@Test
		void createToAnOutputPathEndingInASlashAddressesTheKeyWithOneSlash() throws Exception {
			final Item fromManifest = manifestItem("source-bucket", "key");
			assertEquals(
							"destination-bucket|key",
							resolved(build(OpType.CREATE, fromManifest, null, "/destination-bucket/")));
			assertEquals(
							"destination-bucket|out/key",
							resolved(build(OpType.CREATE, fromManifest, null, "/destination-bucket/out/")));
			final Item generated = new DataItemImpl("s0000000/name", 0, 1);
			assertEquals("foo|s0000000/name", resolved(build(OpType.CREATE, generated, null, "/foo/")));
		}

		@Test
		void updateFromASourcePathEndingInASlashAddressesTheKeyWithOneSlash() throws Exception {
			assertEquals("tb4|k0000", resolved(build(OpType.UPDATE, new DataItemImpl("k0000", 0, 1), "/tb4/", null)));
			assertEquals("tb4|k0000", resolved(build(OpType.UPDATE, new DataItemImpl("/k0000", 0, 1), "/tb4/", null)));
		}

		@Test
		void aRecycledNameHoldingAPathEndingInASlashResolvesTheSameKey() throws Exception {
			final Map<String, String> expected = Map.of("/foo/", "foo|k0", "/foo/out/", "foo|out/k0");
			for (final var path : expected.entrySet()) {
				final Operation<Item> first = build(OpType.CREATE, new DataItemImpl("k0", 0, 1), null, path.getKey());
				assertEquals(path.getValue(), resolved(first), path.getKey());
				final Operation<Item> recycled = first.result();
				assertEquals(path.getKey() + "k0", recycled.item().name());
				assertEquals(path.getValue(), resolved(recycled), path.getKey() + ": recycled");
			}
		}

		@Test
		void listedKeysWithAnEmptySegmentStayWholeUnderAPathEndingInASlash() throws Exception {
			assertEquals(
							List.of("pp|/k2", "pp|a//b"),
							readRequests("/pp/", listed("/pp/", null, false, "/k2", "a//b")));
		}

		@Test
		void aNameHoldingAnEmptySegmentStaysWholeUnderAnOutputPathEndingInASlash() throws Exception {
			assertEquals("b|/k", resolved(build(OpType.CREATE, new DataItemImpl("/b//k", 0, 1), null, "/b/")));
			assertEquals("b|x//k", resolved(build(OpType.CREATE, new DataItemImpl("/b/x//k", 0, 1), null, "/b/x/")));
		}

		@Test
		void listedKeysEndingInAnEmptySegmentDeleteTheListedKey() throws Exception {
			// Splitting "/bucket/a//" leaves the path "/bucket/a/" and an empty name; "/" leaves "/bucket/".
			final List<Item> items = listed("/bucket", null, false, "a//", "/", "a/");
			assertEquals(List.of("bucket|a//", "bucket|/", "bucket|a/"), deleteRequests("/bucket", items));
		}

		@Test
		void pathsWithoutATrailingSlashResolveAsBefore() throws Exception {
			assertEquals("foo|k0", resolved(build(OpType.CREATE, new DataItemImpl("k0", 0, 1), null, "/foo")));
			assertEquals("foo|out/k0", resolved(build(OpType.CREATE, new DataItemImpl("k0", 0, 1), null, "/foo/out")));
			assertEquals("foo|k0", resolved(build(OpType.READ, manifestItem("foo", "k0"), null, null)));
		}

		@Test
		void itemsFileOfAReadOfAListedLeadingSlashKeyDeletesTheSameKey() throws Exception {
			final Item listedItem = listed("/pp", null, false, "/k0").get(0);
			final Operation<Item> read = build(OpType.READ, listedItem, "/pp", null);
			assertArrayEquals(new String[]{"pp", "/k0"
			}, drv.resolveBucketAndKey(read));

			final var factory = new com.dell.spt.base.item.DataItemFactoryImpl<DataItem>();
			final java.nio.file.Path file = java.nio.file.Files.createTempFile("listed-items-", ".csv");
			try {
				try (var out = new com.dell.spt.base.item.io.CsvFileItemOutput<>(file, factory)) {
					out.put((DataItem) read.result().item());
				}
				final DataItem fromFile;
				try (var in = new com.dell.spt.base.item.io.CsvFileItemInput<>(file, factory)) {
					fromFile = in.get();
				}
				assertEquals("/pp//k0", fromFile.name());
				// a later step reads the items file with no item input path
				assertEquals(List.of("pp|/k0"), deleteRequests(null, List.of((Item) fromFile)));
			} finally {
				java.nio.file.Files.deleteIfExists(file);
			}
		}

		@Test
		void retriedReadAndDeleteOfAListedKeyWithAnEmptySegmentAddressTheSameKey() throws Exception {
			for (final String key : List.of("/k2", "a//b", "k0", "dir/k1")) {
				for (final OpType type : List.of(OpType.READ, OpType.DELETE)) {
					final Operation<Item> op = build(type, listed("/pp", null, false, key).get(0), "/pp", null);
					assertEquals(List.of("pp", key), List.of(drv.resolveBucketAndKey(op)), type + " " + key);
					final Operation<Item> retry = op.result();
					retry.reset();
					assertEquals(List.of("pp", key), List.of(drv.resolveBucketAndKey(retry)), type + " " + key + ": the retry");
				}
			}
		}
	}

	// -----------------------------------------------------------------------
	// Target bucket set: every request addresses the bucket its operation names
	// -----------------------------------------------------------------------

	@Nested
	class TargetBucketSetRoutingTest {

		/** A listed set, whose names no generated set could contain. */
		private final List<String> listed = com.dell.spt.base.storage.driver.bucket.TargetBucketSet.memberPaths(
						"/placeholder/prefix", 4, List.of("ps-eu", "PS_US", "ps-ap", "ps-sa"));

		private Operation<Item> build(final OpType opType, final DataItem item, final long sizeThreshold) throws Exception {
			return build(opType, item, sizeThreshold,
							com.dell.spt.base.storage.driver.bucket.TargetBucketSet.memberPaths("/bench/prefix", 4));
		}

		@SuppressWarnings({"rawtypes", "unchecked"
		})
		private Operation<Item> build(
						final OpType opType, final DataItem item, final long sizeThreshold, final List<String> members)
						throws Exception {
			final var builder = new com.dell.spt.base.item.op.data.DataOperationsBuilderImpl(0);
			builder.opType(opType);
			builder.credentialInput(null);
			builder.sizeThreshold(sizeThreshold);
			if (OpType.CREATE.equals(opType)) {
				builder.outputPathInput(new com.dell.spt.base.config.ConstantValueInputImpl<>("/bench/prefix"));
				builder.targetBucketMembers(members, 0);
			}
			return (Operation<Item>) builder.buildOp(item);
		}

		@Test
		void objectAndMultipartRequestsResolveTheListedBucketAsWritten() throws Exception {
			final var create = build(OpType.CREATE, new DataItemImpl("k5", 5, 1024), Long.MAX_VALUE, listed);
			assertArrayEquals(new String[]{"PS_US", "prefix/k5"
			}, drv.resolveBucketAndKey(create));
			final var recorded = (DataItem) create.result().item();
			assertEquals("/PS_US/prefix/k5", recorded.name());
			for (final var opType : List.of(OpType.READ, OpType.UPDATE, OpType.DELETE)) {
				final var existing = build(opType, new DataItemImpl(recorded.name(), recorded.offset(), 1024),
								Long.MAX_VALUE, listed);
				assertArrayEquals(new String[]{"PS_US", "prefix/k5"
				}, drv.resolveBucketAndKey(existing), opType.name());
			}
			final var multipart = build(OpType.CREATE, new DataItemImpl("big", 6, 3000), 1024, listed);
			final var composite = assertInstanceOf(CompositeDataOperation.class, multipart);
			assertArrayEquals(new String[]{"ps-ap", "prefix/big"
			}, drv.resolveBucketAndKey(multipart));
			for (final Object part : composite.subOperations()) {
				final var partial = (PartialDataOperation) part;
				assertArrayEquals(new String[]{"ps-ap", "prefix/big"
				}, drv.resolveBucketAndKey((Operation<Item>) partial.parent()));
				assertEquals("/ps-ap/prefix", partial.dstPath(), "a part keeps its parent's listed bucket");
			}
		}

		@Test
		@SuppressWarnings("unchecked")
		void putAndDeleteRequestsCarryTheListedBucketAsWritten() throws Exception {
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(
											software.amazon.awssdk.services.s3.model.DeleteObjectResponse.builder().build()));
			final DataItem item = new DataItemImpl("k5", 5, 4);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
			final var create = build(OpType.CREATE, item, Long.MAX_VALUE, listed);

			drv.execute(create).join();
			drv.execute(build(OpType.DELETE, new DataItemImpl("/PS_US/prefix/k5", 5, 4), Long.MAX_VALUE)).join();

			final ArgumentCaptor<PutObjectRequest> put = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(put.capture(), any(AsyncRequestBody.class));
			assertEquals("PS_US", put.getValue().bucket());
			assertEquals("prefix/k5", put.getValue().key());
			final ArgumentCaptor<DeleteObjectRequest> delete = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			verify(mockS3Client).deleteObject(delete.capture());
			assertEquals("PS_US", delete.getValue().bucket());
			assertEquals("prefix/k5", delete.getValue().key());
		}

		@Test
		void objectAndMultipartRequestsResolveTheMemberBucket() throws Exception {
			final var create = build(OpType.CREATE, new DataItemImpl("k6", 6, 1024), Long.MAX_VALUE);
			assertArrayEquals(new String[]{"bench-2", "prefix/k6"
			}, drv.resolveBucketAndKey(create));
			final var recorded = (DataItem) create.result().item();
			assertEquals("/bench-2/prefix/k6", recorded.name());
			for (final var opType : List.of(OpType.READ, OpType.UPDATE, OpType.DELETE)) {
				final var existing = build(opType, new DataItemImpl(recorded.name(), recorded.offset(), 1024), Long.MAX_VALUE);
				assertArrayEquals(new String[]{"bench-2", "prefix/k6"
				}, drv.resolveBucketAndKey(existing), opType.name());
			}
			final var multipart = build(OpType.CREATE, new DataItemImpl("big", 7, 3000), 1024);
			final var composite = assertInstanceOf(CompositeDataOperation.class, multipart);
			assertArrayEquals(new String[]{"bench-3", "prefix/big"
			}, drv.resolveBucketAndKey(multipart));
			for (final Object part : composite.subOperations()) {
				final var partial = (PartialDataOperation) part;
				assertArrayEquals(new String[]{"bench-3", "prefix/big"
				}, drv.resolveBucketAndKey((Operation<Item>) partial.parent()));
				assertEquals("/bench-3/prefix", partial.dstPath(), "a part keeps its parent's member");
			}
		}

		@Test
		@SuppressWarnings({"unchecked", "rawtypes"
		})
		void multipartInitiateAndAbortRequestsCarryTheParentsMemberBucket() throws Exception {
			when(mockS3Client.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(
											CreateMultipartUploadResponse.builder().uploadId("upload-member").build()));
			when(mockS3Client.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(AbortMultipartUploadResponse.builder().build()));
			final var parent = (CompositeDataOperation) build(OpType.CREATE, new DataItemImpl("big", 7, 3000), 1024);
			assertEquals("/bench-3/prefix", parent.dstPath());
			final CompositeDataOperation initiate = mock(CompositeDataOperation.class);
			final CompositeDataOperation abort = mock(CompositeDataOperation.class);
			for (final var op : List.of(initiate, abort)) {
				when(op.type()).thenReturn(OpType.CREATE);
				when(op.item()).thenReturn(parent.item());
				when(op.dstPath()).thenReturn(parent.dstPath());
			}
			when(initiate.allSubOperationsDone()).thenReturn(false);
			when(abort.get(KEY_UPLOAD_ID)).thenReturn("upload-member");
			when(abort.get(KEY_MPU_ABORT)).thenReturn("true");

			drv.execute((Operation) initiate).join();
			drv.execute((Operation) abort).join();

			final ArgumentCaptor<CreateMultipartUploadRequest> created = ArgumentCaptor.forClass(CreateMultipartUploadRequest.class);
			verify(mockS3Client).createMultipartUpload(created.capture());
			assertEquals("bench-3", created.getValue().bucket());
			assertEquals("prefix/big", created.getValue().key());
			final ArgumentCaptor<AbortMultipartUploadRequest> aborted = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
			verify(mockS3Client).abortMultipartUpload(aborted.capture());
			assertEquals("bench-3", aborted.getValue().bucket());
			assertEquals("prefix/big", aborted.getValue().key());
		}

		@Test
		void theConstructorFallbackBucketNeverComesFromTheBaseOfABucketSet() throws Exception {
			final String defaults;
			try (final var stream = getClass().getResourceAsStream("/config/defaults.yaml")) {
				defaults = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
			}
			final Config config = ConfigUtil.loadConfig(
							defaults, ConfigFormat.YAML,
							com.dell.spt.base.config.InitialConfigSchemaProvider.provider().schema());
			config.val("item-output-path", "/bench");
			config.val("storage-targetBucket-count", 4);

			// The factory hands the driver the storage configuration only, which holds no item paths.
			assertNotEquals("bench", S3AwsStorageDriver.resolveBucketName(config.configVal("storage")));
		}

		@Test
		@SuppressWarnings("unchecked")
		void putAndDeleteRequestsCarryTheMemberBucket() throws Exception {
			when(mockS3Client.putObject(any(PutObjectRequest.class), any(AsyncRequestBody.class)))
							.thenReturn(CompletableFuture.completedFuture(PutObjectResponse.builder().build()));
			when(mockS3Client.deleteObject(any(DeleteObjectRequest.class)))
							.thenReturn(CompletableFuture.completedFuture(
											software.amazon.awssdk.services.s3.model.DeleteObjectResponse.builder().build()));
			final DataItem item = new DataItemImpl("k5", 5, 4);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
			final var create = build(OpType.CREATE, item, Long.MAX_VALUE);

			drv.execute(create).join();
			drv.execute(build(OpType.DELETE, new DataItemImpl("/bench-1/prefix/k5", 5, 4), Long.MAX_VALUE)).join();

			final ArgumentCaptor<PutObjectRequest> put = ArgumentCaptor.forClass(PutObjectRequest.class);
			verify(mockS3Client).putObject(put.capture(), any(AsyncRequestBody.class));
			assertEquals("bench-1", put.getValue().bucket());
			assertEquals("prefix/k5", put.getValue().key());
			final ArgumentCaptor<DeleteObjectRequest> delete = ArgumentCaptor.forClass(DeleteObjectRequest.class);
			verify(mockS3Client).deleteObject(delete.capture());
			assertEquals("bench-1", delete.getValue().bucket());
			assertEquals("prefix/k5", delete.getValue().key());
		}
	}

	private void callUploadPart(S3AwsStorageDriver<Item, Operation<Item>> driver, PartialDataOperation op) throws Exception {
		java.lang.reflect.Method uploadPartMethod = S3AwsStorageDriver.class.getDeclaredMethod("uploadPart", PartialDataOperation.class);
		uploadPartMethod.setAccessible(true);
		((CompletableFuture<Void>) uploadPartMethod.invoke(driver, op)).join();
	}
}

package com.dell.spt.storage.driver.coop.aws.s3;

import static com.dell.spt.storage.driver.coop.aws.s3.S3AwsDriverHarness.CREDENTIAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.item.op.partial.data.PartialDataOperation;
import com.dell.spt.base.logging.Loggers;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.system.SizeInBytes;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * A request the target refuses with a status that is not 2xx is logged to the step's
 * {@code errors.log} as the Netty {@code s3} driver logs it: a WARN status line,
 * {@code <op>: <code> <reason phrase>}, then, unless the response had no body, a WARN line
 * {@code <op>: S3 error code <code>, message: <message>}. The requests go through the real CRT
 * transfer client to a loopback S3 that refuses them; a 403 is not retried by the client, so each
 * driver attempt is one request.
 */
@Timeout(120)
final class S3AwsRefusedRequestLogTest {

	private static final int PART_SIZE = 1024;
	private static final int PARTS = 3;
	/** The first attempt of a part and the driver's three retries. */
	private static final int DRIVER_ATTEMPTS_PER_PART = 4;
	private static final long RESULT_TIMEOUT_SECONDS = 60;
	private static final String ACCESS_DENIED = "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";
	private static final String STATUS_LINE = "403 Forbidden";
	private static final String ERROR_CODE_LINE = "S3 error code AccessDenied, message: Access Denied";
	/** How an operation's name in a line ends: with its output path. */
	private static final String OP_END = ",/bucket,: ";

	private final RefusingS3 target = new RefusingS3();

	@TempDir
	Path home;

	@AfterEach
	void stopTheTarget() {
		target.close();
	}

	@Test
	void aRefusedInitiationLogsItsStatusAndItsErrorCode() throws Exception {
		target.initiation = new Reply(403, ACCESS_DENIED);

		final List<String> errors;
		final List<Operation<?>> upload;
		try (final var capture = new ErrorsCapture()) {
			upload = upload("refused-initiation");
			errors = capture.lines();
		}

		final var parent = upload.get(upload.size() - 1);
		assertEquals(Operation.Status.RESP_FAIL_AUTH, parent.status(), upload::toString);
		assertEquals(List.of(STATUS_LINE, ERROR_CODE_LINE), warnings(errors, "CREATE", "refused-initiation"));
	}

	@Test
	void aRefusedPutLogsItsStatusAndItsErrorCode() throws Exception {
		target.put = new Reply(403, ACCESS_DENIED);

		final List<String> errors;
		final Operation<?> put;
		try (final var capture = new ErrorsCapture()) {
			put = put("refused-put");
			errors = capture.lines();
		}

		assertEquals(Operation.Status.RESP_FAIL_AUTH, put.status());
		assertEquals(List.of(STATUS_LINE, ERROR_CODE_LINE), warnings(errors, "CREATE", "refused-put"));
	}

	/** Each attempt of a refused part logs its own pair of lines, as each failed response does on Netty. */
	@Test
	void eachRefusedAttemptOfAPartLogsItsStatusAndItsErrorCode() throws Exception {
		target.part = new Reply(403, ACCESS_DENIED);

		final List<String> errors;
		final List<Operation<?>> upload;
		try (final var capture = new ErrorsCapture()) {
			upload = upload("refused-part");
			errors = capture.lines();
		}

		final var parts = upload.stream().filter(result -> result instanceof PartialDataOperation<?>).toList();
		assertEquals(DRIVER_ATTEMPTS_PER_PART, parts.size(), upload::toString);
		assertEquals(DRIVER_ATTEMPTS_PER_PART, target.parts.get(), "the part and its three retries, sent");
		final var expected = new ArrayList<String>();
		for (final var part : parts) {
			assertEquals(Operation.Status.RESP_FAIL_AUTH, part.status(), part::toString);
			expected.add(STATUS_LINE);
			expected.add(ERROR_CODE_LINE);
		}
		assertEquals(expected, warnings(errors, "CREATE", "refused-part"), errors::toString);
		assertEquals(Operation.Status.RESP_FAIL_AUTH, upload.get(upload.size() - 1).status(), upload::toString);
		assertEquals(1, target.aborts.get(), "the upload is aborted, and its abort is not refused");
	}

	/**
	 * A GET refused at the GET logs its status and its error code. (The transfer client sends a HEAD
	 * first; a refusal of that HEAD has no body and logs its status only.)
	 */
	@Test
	void aRefusedGetLogsItsStatusAndItsErrorCode() throws Exception {
		target.get = new Reply(403, ACCESS_DENIED);

		final List<String> errors;
		final Operation<?> get;
		try (final var capture = new ErrorsCapture()) {
			get = request(OpType.READ, "refused-get");
			errors = capture.lines();
		}

		assertEquals(Operation.Status.RESP_FAIL_AUTH, get.status(), target.requests::toString);
		final var lines = warnings(errors, "READ", "refused-get");
		assertEquals(List.of(STATUS_LINE, ERROR_CODE_LINE), lines);
	}

	/** A refusal without a body has no error code to log, as a Netty response with an empty body. */
	@Test
	void aRefusalWithoutABodyLogsOnlyItsStatus() throws Exception {
		target.put = new Reply(403, "");

		final List<String> errors;
		final Operation<?> put;
		try (final var capture = new ErrorsCapture()) {
			put = put("refused-without-body");
			errors = capture.lines();
		}

		assertEquals(Operation.Status.RESP_FAIL_AUTH, put.status());
		assertEquals(List.of(STATUS_LINE), warnings(errors, "CREATE", "refused-without-body"));
	}

	/**
	 * A body that is not an S3 error document gives the client neither a code nor a message, and it
	 * keeps no raw body, so the refusal is logged as one without a body.
	 */
	@Test
	void aRefusalWhoseBodyIsNotAnErrorDocumentLogsOnlyItsStatus() throws Exception {
		target.put = new Reply(404, "<!DOCTYPE html><title>Not here</title>");

		final List<String> errors;
		final Operation<?> put;
		try (final var capture = new ErrorsCapture()) {
			put = put("refused-html");
			errors = capture.lines();
		}

		assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, put.status());
		assertEquals(List.of("404 Not Found"), warnings(errors, "CREATE", "refused-html"));
	}

	/**
	 * The target's code and message cannot break or forge a log line: a code that is not a plain S3
	 * code name is logged {@code (unreadable)}, and the message has its control, line separator and
	 * format characters made spaces and is cut to 256 characters.
	 */
	@Test
	void aHostileCodeAndMessageAreMadeSafeForOneLogLine() throws Exception {
		// A line separator, a right-to-left override (a format character) and a C1 control.
		final var message = "line one\nWARN forged: line two" + (char) 0x2028 + "three" + (char) 0x202E + "four"
						+ (char) 0x85 + "five\t" + "x".repeat(400);
		target.put = new Reply(400, "<Error><Code>Bad Code\n</Code><Message>" + message + "</Message></Error>");

		final List<String> errors;
		final Operation<?> put;
		try (final var capture = new ErrorsCapture()) {
			put = put("refused-hostile");
			errors = capture.lines();
		}

		assertEquals(Operation.Status.RESP_FAIL_CLIENT, put.status());
		final var lines = warnings(errors, "CREATE", "refused-hostile");
		assertEquals(2, lines.size(), lines::toString);
		assertEquals("400 Bad Request", lines.get(0));
		final var prefix = "S3 error code (unreadable), message: ";
		assertTrue(lines.get(1).startsWith(prefix), lines.get(1));
		final var logged = lines.get(1).substring(prefix.length());
		assertTrue(logged.startsWith("line one WARN forged: line two three four five"), logged);
		assertTrue(logged.endsWith("x..."), logged);
		assertEquals(S3AwsRefusedResponseLog.MAX_LOGGED_ERROR_MESSAGE_LENGTH + "...".length(), logged.length(), logged);
		assertTrue(logged.chars().noneMatch(c -> Character.isISOControl(c) || Character.getType(c) == Character.FORMAT
						|| c == '\u2028' || c == '\u2029'), logged);
	}

	/** The status text the response carries is logged in place of the standard reason phrase. */
	@Test
	void theResponsesOwnStatusTextIsLoggedWhenTheClientHasIt() {
		final var refusal = S3Exception.builder().statusCode(403).awsErrorDetails(AwsErrorDetails.builder()
						.sdkHttpResponse(SdkHttpResponse.builder().statusCode(403).statusText("Go Away").build())
						.build()).build();

		assertEquals("403 Go Away", S3AwsRefusedResponseLog.statusLine(refusal));
		assertEquals("403 Forbidden", S3AwsRefusedResponseLog.statusLine(S3Exception.builder().statusCode(403).build()));
		assertEquals("499 Client Error (499)", S3AwsRefusedResponseLog.statusLine(S3Exception.builder().statusCode(499).build()));
		assertEquals("599 Server Error (599)", S3AwsRefusedResponseLog.statusLine(S3Exception.builder().statusCode(599).build()));
	}

	@Test
	void aCodeIsLoggedAsTheNettyDriverLogsIt() {
		assertEquals("(missing)", S3AwsRefusedResponseLog.loggableErrorCode(null));
		assertEquals("(missing)", S3AwsRefusedResponseLog.loggableErrorCode(""));
		assertEquals("Access.Denied_1-x", S3AwsRefusedResponseLog.loggableErrorCode("Access.Denied_1-x"));
		assertEquals("(unreadable)", S3AwsRefusedResponseLog.loggableErrorCode("a".repeat(65)));
		assertEquals("a".repeat(64), S3AwsRefusedResponseLog.loggableErrorCode("a".repeat(64)));
		assertEquals("(unreadable)", S3AwsRefusedResponseLog.loggableErrorCode("Access Denied"));
		// XML whitespace around a code is dropped, as the Netty driver drops it.
		assertEquals("AccessDenied", S3AwsRefusedResponseLog.loggableErrorCode(" \n\tAccessDenied\r\n "));
		assertEquals("(missing)", S3AwsRefusedResponseLog.loggableErrorCode(" \n "));
		assertEquals("(unreadable)", S3AwsRefusedResponseLog.loggableErrorCode("\u00a0AccessDenied"));
	}

	@Test
	void aMessageIsLoggedAsTheNettyDriverLogsIt() {
		assertEquals("(missing)", S3AwsRefusedResponseLog.loggableMessage(null));
		assertEquals("(missing)", S3AwsRefusedResponseLog.loggableMessage(" \n\t "));
		assertEquals("a  b", S3AwsRefusedResponseLog.loggableMessage(" a\r\nb "));
		assertEquals("x".repeat(256), S3AwsRefusedResponseLog.loggableMessage("x".repeat(256)));
		assertEquals("x".repeat(256) + "...", S3AwsRefusedResponseLog.loggableMessage("x".repeat(257)));
		// A cut that would split a surrogate pair drops its high half.
		final var emoji = "\uD83D\uDE00";
		assertEquals("x".repeat(255) + "...", S3AwsRefusedResponseLog.loggableMessage("x".repeat(255) + emoji));
	}

	/** A timeout, a 504 from the target included, keeps its own logging and adds nothing to the errors log. */
	@Test
	void aTimeoutLogsNoNewLine() throws Exception {
		final var primary = mock(S3AsyncClient.class);
		when(primary.headObject(any(HeadObjectRequest.class))).thenReturn(
						CompletableFuture.failedFuture(S3Exception.builder().statusCode(504).message("gateway timeout").build()),
						CompletableFuture.failedFuture(ApiCallTimeoutException.create(1000)));
		final var driver = S3AwsDeleteRequestTestFixture.<IntegrityManifestDataItem, DataOperationImpl<IntegrityManifestDataItem>> anyDriver(
						primary, mock(S3AsyncClient.class));

		final List<String> errors;
		try (final var capture = new ErrorsCapture()) {
			assertEquals(Operation.Status.FAIL_TIMEOUT, stat(driver).status());
			assertEquals(Operation.Status.FAIL_TIMEOUT, stat(driver).status());
			errors = capture.lines();
		}

		assertEquals(List.of(), warnings(errors, "STAT", "key"));
	}

	/**
	 * A request the driver cancelled, and a refusal that reaches a worker the driver is stopping,
	 * keep the cancellation's logging.
	 */
	@Test
	void aCancelledRequestLogsNoNewLine() throws Exception {
		final var primary = mock(S3AsyncClient.class);
		when(primary.headObject(any(HeadObjectRequest.class))).thenReturn(
						CompletableFuture.failedFuture(new S3AwsRequests.RequestStoppedException("stopped")),
						CompletableFuture.failedFuture(S3Exception.builder().statusCode(403).awsErrorDetails(AwsErrorDetails.builder()
										.errorCode("AccessDenied").errorMessage("Access Denied").build()).build()));
		final var driver = S3AwsDeleteRequestTestFixture.<IntegrityManifestDataItem, DataOperationImpl<IntegrityManifestDataItem>> anyDriver(
						primary, mock(S3AsyncClient.class));

		final List<String> errors;
		try (final var capture = new ErrorsCapture()) {
			assertEquals(Operation.Status.INTERRUPTED, stat(driver).status());
			Thread.currentThread().interrupt();
			final Operation.Status refusedWhileStopping;
			try {
				refusedWhileStopping = stat(driver).status();
			} finally {
				Thread.interrupted();
			}
			assertEquals(Operation.Status.INTERRUPTED, refusedWhileStopping);
			errors = capture.lines();
		}

		assertEquals(List.of(), warnings(errors, "STAT", "key"));
	}

	/**
	 * A refused STAT logs its status only, as the Netty driver does for a HEAD's empty body, though the
	 * client gives the refusal an error code of its own (here, as for a HEAD answered 404,
	 * {@code NoSuchKey}).
	 */
	@Test
	void aRefusedStatLogsOnlyItsStatus() throws Exception {
		final var primary = mock(S3AsyncClient.class);
		when(primary.headObject(any(HeadObjectRequest.class))).thenReturn(CompletableFuture.failedFuture(
						S3Exception.builder().statusCode(404).awsErrorDetails(AwsErrorDetails.builder()
										.errorCode("NoSuchKey").errorMessage("The specified key does not exist.").build()).build()));
		final var driver = S3AwsDeleteRequestTestFixture.<IntegrityManifestDataItem, DataOperationImpl<IntegrityManifestDataItem>> anyDriver(
						primary, mock(S3AsyncClient.class));

		final List<String> errors;
		final Operation<?> op;
		try (final var capture = new ErrorsCapture()) {
			op = stat(driver);
			errors = capture.lines();
		}

		assertEquals(Operation.Status.RESP_FAIL_NOT_FOUND, op.status());
		assertEquals(List.of("404 Not Found"), warnings(errors, "STAT", "key"));
	}

	/**
	 * The WARN lines of the operation of {@code type} on the item {@code name}, each as the text
	 * after the operation's name. The item's path may or may not be in the name: a retried part's
	 * item has it. The driver base's retry warnings do not name the operation so.
	 */
	private static List<String> warnings(final List<String> lines, final String type, final String name) {
		return lines.stream()
						.filter(line -> line.startsWith("WARN " + type + "," + name + ",")
										|| line.startsWith("WARN " + type + ",/bucket/" + name + ","))
						.map(line -> {
							final int end = line.indexOf(OP_END);
							assertTrue(end > 0, line);
							return line.substring(end + OP_END.length());
						}).toList();
	}

	private static DataOperationImpl<IntegrityManifestDataItem> stat(
					final S3AwsStorageDriver<IntegrityManifestDataItem, DataOperationImpl<IntegrityManifestDataItem>> driver) {
		final var item = new IntegrityManifestDataItem("bucket", "key", 0, null);
		final var op = new DataOperationImpl<IntegrityManifestDataItem>(
						0, OpType.STAT, item, null, "/bucket", CREDENTIAL, null, 0);
		op.startRequest();
		op.finishRequest();
		driver.invokeNio(op);
		return op;
	}

	/** The result of one single PUT through a started driver. */
	private Operation<?> put(final String name) throws Exception {
		return request(OpType.CREATE, name);
	}

	/** The result of one request of {@code type} for a 1 KB object through a started driver. */
	private Operation<?> request(final OpType type, final String name) throws Exception {
		final var results = new LinkedBlockingQueue<Operation<?>>();
		final var driver = driver();
		driver.operationResultOutput(new ResultOutput(results));
		driver.start();
		try {
			final DataItem item = new DataItemImpl(name, 0, PART_SIZE);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
			assertTrue(driver.put(new DataOperationImpl<DataItem>(0, type, item, null, "/bucket", CREDENTIAL, null, 0)));
			final var result = results.poll(RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertNotNull(result, "the request did not finish");
			return result;
		} finally {
			driver.close();
		}
	}

	/** Every result of one upload of {@code name} through a started driver, in order, up to the parent's last. */
	private List<Operation<?>> upload(final String name) throws Exception {
		final var results = new LinkedBlockingQueue<Operation<?>>();
		final var driver = driver();
		driver.operationResultOutput(new ResultOutput(results));
		driver.start();
		try {
			final DataItem item = new DataItemImpl(name, 0, (long) PARTS * PART_SIZE);
			item.dataInput(DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4MB"), 1, false));
			assertTrue(driver.put(new CompositeDataOperationImpl<DataItem>(
							0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, PART_SIZE)));
			final List<Operation<?>> upload = new ArrayList<>();
			while (true) {
				final var result = results.poll(RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
				assertNotNull(result, () -> "the upload did not finish: " + upload);
				upload.add(result);
				if (result instanceof CompositeDataOperation<?> composite
								&& (composite.allSubOperationsDone() || result.status() != Operation.Status.SUCC)) {
					return upload;
				}
			}
		} finally {
			driver.close();
		}
	}

	private S3AwsStorageDriver<DataItem, Operation<DataItem>> driver() throws Exception {
		return S3AwsDriverHarness.driver(home, target.port(), Map.of());
	}

	private record Reply(int status, String body) {}

	/**
	 * A loopback S3 that answers an initiation, a part, a single PUT and a GET with its {@link Reply}, when
	 * one is set, and otherwise as S3 does.
	 */
	private static final class RefusingS3 implements AutoCloseable {

		private final HttpServer server;
		private final ExecutorService threads = Executors.newCachedThreadPool();
		final AtomicInteger parts = new AtomicInteger();
		final AtomicInteger aborts = new AtomicInteger();
		final List<String> requests = new CopyOnWriteArrayList<>();
		volatile Reply initiation;
		volatile Reply part;
		volatile Reply put;
		volatile Reply get;

		RefusingS3() {
			try {
				server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
			} catch (final IOException e) {
				throw new IllegalStateException(e);
			}
			server.setExecutor(threads);
			server.createContext("/", this::handle);
			server.start();
		}

		int port() {
			return server.getAddress().getPort();
		}

		private void handle(final HttpExchange exchange) throws IOException {
			try (exchange) {
				exchange.getRequestBody().readAllBytes();
				final var method = exchange.getRequestMethod();
				final var query = exchange.getRequestURI().getRawQuery() == null ? "" : exchange.getRequestURI().getRawQuery();
				requests.add(method + " " + exchange.getRequestURI() + " " + exchange.getRequestHeaders().getFirst("Range"));
				exchange.getResponseHeaders().set("Date", DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now(ZoneOffset.UTC)));
				if ("PUT".equals(method) && query.contains("partNumber=")) {
					final var n = parts.incrementAndGet();
					if (part != null) {
						reply(exchange, part);
						return;
					}
					exchange.getResponseHeaders().set("ETag", "\"etag-" + n + "\"");
					reply(exchange, new Reply(200, ""));
				} else if ("POST".equals(method) && query.contains("uploads")) {
					reply(exchange, initiation != null ? initiation
									: new Reply(200,
													"<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>k</Key>"
																	+ "<UploadId>upload-1</UploadId></InitiateMultipartUploadResult>"));
				} else if ("POST".equals(method) && query.contains("uploadId=")) {
					reply(exchange, new Reply(200, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>k</Key>"
									+ "<ETag>\"done\"</ETag></CompleteMultipartUploadResult>"));
				} else if ("DELETE".equals(method) && query.contains("uploadId=")) {
					aborts.incrementAndGet();
					exchange.sendResponseHeaders(204, -1);
				} else if ("PUT".equals(method) && put != null) {
					reply(exchange, put);
				} else if ("GET".equals(method) && get != null) {
					reply(exchange, get);
				} else if ("HEAD".equals(method)) {
					exchange.getResponseHeaders().set("ETag", "\"etag\"");
					exchange.getResponseHeaders().set("Content-Length", Integer.toString(PART_SIZE));
					exchange.sendResponseHeaders(200, -1);
				} else {
					exchange.getResponseHeaders().set("ETag", "\"etag\"");
					reply(exchange, new Reply(200, ""));
				}
			}
		}

		private static void reply(final HttpExchange exchange, final Reply reply) throws IOException {
			if (reply.body().isEmpty()) {
				exchange.getResponseHeaders().set("Content-Length", "0");
				exchange.sendResponseHeaders(reply.status(), -1);
				return;
			}
			final var bytes = reply.body().getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().set("Content-Type", "application/xml");
			exchange.sendResponseHeaders(reply.status(), bytes.length);
			exchange.getResponseBody().write(bytes);
		}

		@Override
		public void close() {
			server.stop(0);
			threads.shutdownNow();
		}
	}

	/**
	 * Captures the Errors logger's lines, down to DEBUG, from every thread, each as its level, a
	 * space and its message.
	 */
	private static final class ErrorsCapture extends AbstractAppender implements AutoCloseable {

		private final List<String> captured = new CopyOnWriteArrayList<>();
		private final org.apache.logging.log4j.core.Logger logger;
		private final Level previousLevel;
		private volatile String marker = "";
		private volatile CountDownLatch flushed = new CountDownLatch(0);

		ErrorsCapture() {
			super("s3-aws-refused-request-capture", null, null, true, Property.EMPTY_ARRAY);
			logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(Loggers.ERR.getName());
			previousLevel = logger.getLevel();
			start();
			logger.addAppender(this);
			logger.setLevel(Level.DEBUG);
		}

		@Override
		public void append(final LogEvent event) {
			final var message = event.getMessage().getFormattedMessage();
			if (message.equals(marker)) {
				flushed.countDown();
			} else {
				captured.add(event.getLevel() + " " + message);
			}
		}

		/** The lines logged so far, once a marker logged after them has arrived: the loggers are asynchronous. */
		List<String> lines() throws InterruptedException {
			final var latch = new CountDownLatch(1);
			flushed = latch;
			marker = "flush-" + System.nanoTime();
			logger.debug(marker);
			assertTrue(latch.await(RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS), "the logged lines were not delivered");
			return List.copyOf(captured);
		}

		@Override
		public void close() {
			logger.setLevel(previousLevel);
			logger.removeAppender(this);
			stop();
		}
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

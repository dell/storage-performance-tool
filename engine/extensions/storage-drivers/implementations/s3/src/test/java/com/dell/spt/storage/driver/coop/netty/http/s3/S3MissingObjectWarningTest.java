package com.dell.spt.storage.driver.coop.netty.http.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.item.op.deletion.DeleteRequest;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperationImpl;
import com.dell.spt.base.item.op.deletion.DeleteTarget;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.storage.Credential;
import com.dell.spt.base.storage.driver.StorageDriverBase;
import com.dell.spt.storage.driver.coop.netty.NettyStorageDriver;
import com.dell.spt.storage.driver.coop.netty.http.HttpResponseHandlerBase;
import com.github.akurilov.commons.io.Output;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Through the S3 response handler, with the driver's missing-object warnings limited as a random-items
 * read asks: a 404's status line and its S3 error body are logged at the same level, WARN for the first
 * {@code MISSING_OBJECT_WARNINGS} and DEBUG after; any other failure, and a DELETE answer, stay at WARN.
 */
final class S3MissingObjectWarningTest {

	private static final int BUDGET = 10;
	private static final String NO_SUCH_KEY = "<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>";
	private static final String SLOW_DOWN = "<Error><Code>SlowDown</Code><Message>later</Message></Error>";

	private S3StorageDriverTest.TestS3Driver driver;
	private S3ResponseHandler<Item, Operation<Item>> handler;
	private EmbeddedChannel channel;

	@BeforeEach
	void setUp() throws Exception {
		driver = new S3StorageDriverTest.TestS3Driver(S3StorageDriverTest.baseConfig(
						false, 4, false, null, "s3.us-east-1.amazonaws.com:443"));
		setOpResultOut(driver);
		handler = new S3ResponseHandler<>(driver, false, false, null);
		channel = new EmbeddedChannel();
		channel.attr(NettyStorageDriver.ATTR_KEY_RELEASED).set(Boolean.TRUE); // no connection pool here
	}

	@AfterEach
	void tearDown() throws Exception {
		channel.close().syncUninterruptibly();
		driver.close();
	}

	@Test
	void pastTheBudgetAMissingObjectsBodyIsLoggedAtDebugAndOtherFailuresStayAtWarn() throws Exception {
		driver.limitMissingObjectWarnings();
		try (final var errors = new ErrorsLogCapture()) {
			for (int i = 0; i <= BUDGET; i++) {
				fail(read("missing-" + i), HttpStatusClass.CLIENT_ERROR, HttpResponseStatus.NOT_FOUND, NO_SUCH_KEY);
			}
			final String last = "missing-" + BUDGET;
			fail(read("busy"), HttpStatusClass.SERVER_ERROR, HttpResponseStatus.SERVICE_UNAVAILABLE, SLOW_DOWN);

			final List<String> warn = errors.drained().stream().map(ErrorsLogCapture.Line::message).toList();
			final List<String> debug = errors.drainedDebugMessages();
			assertEquals(BUDGET, count(warn, "missing-", "S3 error code NoSuchKey"), warn::toString);
			assertEquals(BUDGET, count(warn, "missing-", "404"), warn::toString);
			assertTrue(debug.stream().anyMatch(m -> m.contains(last) && m.contains("S3 error code NoSuchKey")),
							"the body past the budget is at DEBUG");
			assertTrue(debug.stream().anyMatch(m -> m.contains(last) && m.contains("404")),
							"the status line past the budget is at DEBUG");
			assertEquals(1, count(warn, "busy", "S3 error code SlowDown"), warn::toString);
		}
	}

	@Test
	void aDeleteAnswerResetsTheLevelAfterALimitedMissingObject() throws Exception {
		driver.limitMissingObjectWarnings();
		for (int i = 0; i <= BUDGET; i++) {
			handler.handleResponseStatus(read("missing-" + i), HttpStatusClass.CLIENT_ERROR, HttpResponseStatus.NOT_FOUND);
		}
		assertFalse(warnFailure(), "the last 404 was past the budget");
		handler.handleResponseStatus(asItemOperation(deleteRequest()), HttpStatusClass.CLIENT_ERROR,
						HttpResponseStatus.NOT_FOUND);
		assertTrue(warnFailure(), "a DELETE answer's body is logged at WARN as before");
	}

	@Test
	void withoutTheLimitEveryMissingObjectIsWarnedAbout() throws Exception {
		try (final var errors = new ErrorsLogCapture()) {
			for (int i = 0; i <= BUDGET; i++) {
				fail(read("missing-" + i), HttpStatusClass.CLIENT_ERROR, HttpResponseStatus.NOT_FOUND, NO_SUCH_KEY);
			}
			final List<String> warn = errors.drained().stream().map(ErrorsLogCapture.Line::message).toList();
			assertEquals(BUDGET + 1, count(warn, "missing-", "S3 error code NoSuchKey"), warn::toString);
		}
	}

	private void fail(final Operation<Item> op, final HttpStatusClass statusClass,
					final HttpResponseStatus status, final String body) throws Exception {
		handler.handleResponseStatus(op, statusClass, status);
		final ByteBuf chunk = Unpooled.copiedBuffer(body, StandardCharsets.UTF_8);
		try {
			handler.handleResponseContentChunk(channel, op, chunk);
		} finally {
			chunk.release();
		}
		handler.handleResponseContentFinish(channel, op);
	}

	private static long count(final List<String> lines, final String op, final String text) {
		return lines.stream().filter(line -> line.contains(op) && line.contains(text)).count();
	}

	private boolean warnFailure() throws Exception {
		final Field field = HttpResponseHandlerBase.class.getDeclaredField("warnFailure");
		field.setAccessible(true);
		return field.getBoolean(handler);
	}

	private static Operation<Item> read(final String name) {
		return asItemOperation(new DataOperationImpl<DataItemImpl>(
						0, OpType.READ, new DataItemImpl(name, 0L, 2048), null, "/bucket/", Credential.NONE, null, 0));
	}

	private static DeleteRequestOperationImpl deleteRequest() {
		return new DeleteRequestOperationImpl(0, new DeleteRequest("bucket", Credential.NONE,
						List.of(new DeleteTarget(new IntegrityManifestDataItem("bucket", "k", 0, null)))));
	}

	@SuppressWarnings("unchecked")
	private static Operation<Item> asItemOperation(final Operation<?> op) {
		return (Operation<Item>) op;
	}

	@SuppressWarnings("unchecked")
	private static void setOpResultOut(final S3StorageDriverTest.TestS3Driver drv) throws Exception {
		final Output<Operation<Item>> output = Mockito.mock(Output.class);
		Mockito.when(output.put(Mockito.<Operation<Item>> any())).thenReturn(true);
		final Field field = StorageDriverBase.class.getDeclaredField("opResultOut");
		field.setAccessible(true);
		field.set(drv, output);
	}
}

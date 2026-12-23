package com.dell.spt.storage.driver.coop.netty.http.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.item.op.Operation;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * The S3 error body of a failed response is logged at the level its status line was: WARN as always,
 * or DEBUG for a missing object past the driver's warning budget.
 */
final class S3FailedResponseLevelTest {

	private static final String BODY = "<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>";

	private static Operation<?> op(final String name) {
		final Operation<?> op = mock(Operation.class);
		when(op.toString()).thenReturn(name);
		return op;
	}

	private static ByteBuf body() {
		return Unpooled.copiedBuffer(BODY, StandardCharsets.UTF_8);
	}

	@Test
	void theTwoArgumentFormStillLogsAtWarn() throws Exception {
		final ByteBuf content = body();
		try (final var errors = new ErrorsLogCapture()) {
			S3ResponseHandler.logFailedResponse(op("op-default"), content);
			assertTrue(errors.drained().stream().anyMatch(l -> l.message().startsWith("op-default: S3 error code")));
		} finally {
			content.release();
		}
	}

	@Test
	void aLimitedMissingObjectLogsItsBodyAtDebug() throws Exception {
		final ByteBuf content = body();
		try (final var errors = new ErrorsLogCapture()) {
			final int readerIndex = content.readerIndex();
			S3ResponseHandler.logFailedResponse(op("op-limited"), content, false);
			assertEquals(readerIndex, content.readerIndex(), "the body is not consumed");
			assertTrue(errors.drained().stream().noneMatch(l -> l.message().startsWith("op-limited")), "nothing at WARN");
			assertTrue(errors.drainedDebugMessages().stream().anyMatch(m -> m.startsWith("op-limited: S3 error code")));
		} finally {
			content.release();
		}
	}
}

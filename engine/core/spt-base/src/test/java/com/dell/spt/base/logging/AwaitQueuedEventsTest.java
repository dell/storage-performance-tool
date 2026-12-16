package com.dell.spt.base.logging;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractOutputStreamAppender;
import org.apache.logging.log4j.core.appender.OutputStreamManager;
import org.apache.logging.log4j.core.async.AsyncLoggerContext;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

class AwaitQueuedEventsTest {

	@Test
	void aConsumerStuckWritingDoesNotHoldTheCallerPastTheTimeout() throws Exception {
		final var context = (LoggerContext) LogManager.getContext();
		assertInstanceOf(AsyncLoggerContext.class, context);
		final var name = Loggers.ERR.getName();
		final var loggerConfig = context.getConfiguration().getLoggerConfig(name);
		assertTrue(loggerConfig.getName().equals(name), "the Errors logger has its own logger config");
		final var entered = new CountDownLatch(1);
		final var release = new CountDownLatch(1);
		final var appenderName = "stuck-console-" + UUID.randomUUID();
		final var manager = new OutputStreamManager(new BlockingStream(entered, release), appenderName,
						PatternLayout.createDefaultLayout(), false) {};
		final var received = new CountDownLatch(1);
		final var appender = new AbstractOutputStreamAppender<OutputStreamManager>(
						appenderName, PatternLayout.createDefaultLayout(), null, false, true, manager) {
			@Override
			public void append(final LogEvent event) {
				received.countDown();
				super.append(event);
			}
		};
		appender.start();
		final ExecutorService executor = Executors.newSingleThreadExecutor();
		try {
			loggerConfig.addAppender(appender, null, null);
			context.updateLoggers();
			assertTrue(loggerConfig.getAppenders().containsKey(appenderName), "the appender is on the Errors logger config");
			context.getLogger(name).error("await-queued-events-" + UUID.randomUUID());
			assertTrue(received.await(10, TimeUnit.SECONDS), "the consumer hands the event to the appender");
			assertTrue(entered.await(10, TimeUnit.SECONDS), "the consumer is inside the blocked write");
			final Future<Boolean> written = executor.submit(() -> LogUtil.awaitQueuedEvents(300));
			written.get(5, TimeUnit.SECONDS);
		} finally {
			release.countDown();
			executor.shutdownNow();
			loggerConfig.removeAppender(appenderName);
			context.updateLoggers();
			appender.stop();
		}
	}

	/** A stream whose writes block until the test releases them, for at most 30 s so that a failing run ends. */
	private static final class BlockingStream extends OutputStream {

		private final CountDownLatch entered;
		private final CountDownLatch release;

		BlockingStream(final CountDownLatch entered, final CountDownLatch release) {
			this.entered = entered;
			this.release = release;
		}

		@Override
		public void write(final int b) {
			block();
		}

		@Override
		public void write(final byte[] b, final int off, final int len) {
			block();
		}

		private void block() {
			entered.countDown();
			try {
				release.await(30, TimeUnit.SECONDS);
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
	}
}

package com.dell.spt.base.logging;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractOutputStreamAppender;
import org.apache.logging.log4j.core.appender.OutputStreamManager;
import org.apache.logging.log4j.core.async.AsyncLoggerContext;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

/**
 * The bounded wait for the asynchronous loggers' queue that a run's end, a slice's close and the
 * trace copy use: an interrupt does not cut it short, a stuck or chattering consumer ends it at the
 * stall window, and one slow event write within that window does not.
 */
class AwaitQueuedEventsUninterruptiblyTest {

	@Test
	void anInterruptedCallerStillWaitsForTheQueueAndKeepsItsInterrupt() throws Exception {
		try (final var appender = new TestAppender(new SlowStream(300))) {
			appender.log();
			final ExecutorService executor = Executors.newSingleThreadExecutor();
			try {
				final var outcome = executor.submit(() -> {
					Thread.currentThread().interrupt();
					final long start = System.nanoTime();
					final boolean written = LogUtil.awaitQueuedEventsUninterruptibly(5_000);
					final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
					return new Outcome(written, Thread.currentThread().isInterrupted(), elapsedMillis);
				}).get(10, TimeUnit.SECONDS);
				assertTrue(outcome.written(), "the queue was written");
				assertTrue(outcome.interrupted(), "the interrupt flag is restored");
				assertTrue(outcome.elapsedMillis() >= 100, "the caller waited for the slow write: " + outcome.elapsedMillis() + " ms");
			} finally {
				executor.shutdownNow();
			}
		}
	}

	@Test
	void aStuckConsumerEndsTheWaitAtTheStallWindowNotTheBound() throws Exception {
		final var stream = new BlockingStream();
		try (final var appender = new TestAppender(stream)) {
			appender.log();
			assertTrue(stream.entered.await(10, TimeUnit.SECONDS), "the consumer is inside the blocked write");
			final long start = System.nanoTime();
			final boolean written = LogUtil.awaitQueuedEventsUninterruptibly(200, 5_000);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
			assertFalse(written);
			assertTrue(elapsedMillis >= 150 && elapsedMillis < 2_000, "ended at the stall window: " + elapsedMillis + " ms");
		} finally {
			stream.release.countDown();
		}
	}

	/** A console stream that blocks costs the caller its bound at most, and nothing is flushed after it. */
	@Test
	void aBlockedStreamDoesNotHoldTheCallerPastTheBound() throws Exception {
		final var stream = new BlockingStream();
		try (final var appender = new TestAppender(stream)) {
			appender.log();
			assertTrue(stream.entered.await(10, TimeUnit.SECONDS), "the consumer is inside the blocked write");
			final ExecutorService executor = Executors.newSingleThreadExecutor();
			try {
				final long start = System.nanoTime();
				final boolean written = executor.submit(() -> LogUtil.awaitQueuedEventsUninterruptibly(300))
								.get(5, TimeUnit.SECONDS);
				final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
				assertFalse(written);
				assertTrue(elapsedMillis < 2_000, "returned at its bound: " + elapsedMillis + " ms");
			} finally {
				executor.shutdownNow();
			}
		} finally {
			stream.release.countDown();
		}
	}

	/** A logger that keeps the queue from emptying costs the stall window, not the whole bound. */
	@Test
	void aLoggerThatKeepsLoggingEndsTheWaitAtTheStallWindow() throws Exception {
		try (final var appender = new TestAppender(new SlowStream(3))) {
			final var chatting = new AtomicBoolean(true);
			final var chatter = new Thread(() -> {
				while (chatting.get()) {
					appender.log();
					try {
						Thread.sleep(1);
					} catch (final InterruptedException e) {
						return;
					}
				}
			});
			chatter.start();
			try {
				Thread.sleep(50);
				final long start = System.nanoTime();
				final boolean written = LogUtil.awaitQueuedEventsUninterruptibly(200, 5_000);
				final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
				assertFalse(written);
				assertTrue(elapsedMillis < 2_000, "ended at the stall window: " + elapsedMillis + " ms");
			} finally {
				chatting.set(false);
				chatter.join(5_000);
			}
		}
	}

	/**
	 * One event can be a whole 16 MiB copied trace chunk, which a slow disk writes for most of a
	 * second with no progress the queue can show: the default stall window waits it out, where a
	 * window of 200 ms would give up during the write.
	 */
	@Test
	void oneSlowEventWriteWithinTheStallWindowIsWaitedFor() throws Exception {
		try (final var appender = new TestAppender(new SlowStream(800))) {
			appender.log();
			assertFalse(LogUtil.awaitQueuedEventsUninterruptibly(200, 5_000), "a 200 ms window gives up during the write");
			appender.log();
			final long start = System.nanoTime();
			assertTrue(LogUtil.awaitQueuedEventsUninterruptibly(5_000), "the default window waits for the write");
			assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < LogDrainBounds.STALL_MILLIS + 1_000);
		}
	}

	private record Outcome(boolean written, boolean interrupted, long elapsedMillis) {}

	/** An appender on the Errors logger config that writes to the given stream until closed. */
	private static final class TestAppender implements AutoCloseable {

		// The context of the engine's loggers, whose queue the wait watches: a test JVM has others
		private final LoggerContext context = ((org.apache.logging.log4j.core.Logger) Loggers.ERR).getContext();
		private final LoggerConfig loggerConfig;
		private final String name = "await-uninterruptibly-" + UUID.randomUUID();
		private final AbstractOutputStreamAppender<OutputStreamManager> appender;
		private final OutputStream stream;

		TestAppender(final OutputStream stream) {
			assertInstanceOf(AsyncLoggerContext.class, context);
			this.stream = stream;
			final var loggerName = Loggers.ERR.getName();
			loggerConfig = context.getConfiguration().getLoggerConfig(loggerName);
			assertTrue(loggerConfig.getName().equals(loggerName), "the Errors logger has its own logger config");
			final var manager = new OutputStreamManager(stream, name, PatternLayout.createDefaultLayout(), false) {};
			appender = new AbstractOutputStreamAppender<>(
							name, PatternLayout.createDefaultLayout(), null, false, true, manager) {};
			appender.start();
			loggerConfig.addAppender(appender, null, null);
			context.updateLoggers();
		}

		void log() {
			context.getLogger(Loggers.ERR.getName()).error(name);
		}

		@Override
		public void close() {
			if (stream instanceof BlockingStream blocking) {
				blocking.release.countDown();
			}
			// The next test starts on an empty queue
			LogUtil.awaitQueuedEvents(30_000);
			loggerConfig.removeAppender(name);
			context.updateLoggers();
			appender.stop();
		}
	}

	/** A stream whose every write takes the given time. */
	private static final class SlowStream extends OutputStream {

		private final long writeMillis;

		SlowStream(final long writeMillis) {
			this.writeMillis = writeMillis;
		}

		@Override
		public void write(final int b) {
			pause();
		}

		@Override
		public void write(final byte[] b, final int off, final int len) {
			pause();
		}

		private void pause() {
			try {
				Thread.sleep(writeMillis);
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/** A stream whose writes block until the test releases them, for at most 30 s so that a failing run ends. */
	private static final class BlockingStream extends OutputStream {

		final CountDownLatch entered = new CountDownLatch(1);
		final CountDownLatch release = new CountDownLatch(1);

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

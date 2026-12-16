package com.dell.spt.base.control.run;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.concurrent.JvmExit;
import com.dell.spt.base.concurrent.JvmExitTestSupport;
import com.dell.spt.base.concurrent.SingleTaskExecutorImpl;
import com.dell.spt.base.control.ApiStatus;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.logging.FullLogQueue;
import com.dell.spt.base.logging.LogDrainBounds;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import java.io.OutputStream;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongPredicate;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractOutputStreamAppender;
import org.apache.logging.log4j.core.appender.OutputStreamManager;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A run reports its end only after the queued log events, such as the copied operation traces,
 * are written: once, within the bound for its end, and not at all once the JVM has begun to exit.
 */
class StatusAwareRunLogDrainTest {

	private static final long RUN_ID = 52L;

	private final ApiStatus status = new ApiStatus();
	private final List<String> drains = new CopyOnWriteArrayList<>();

	@AfterEach
	void clearJvmExit() {
		JvmExitTestSupport.reset();
	}

	@Test
	void aRunWaitsForTheQueueBeforeItReportsCompleted() {
		status.setRunning("step", RUN_ID);

		new RunServlet.StatusAwareRun(mock(Run.class), status, recordingDrain(true)).run();

		assertEquals(List.of("RUNNING " + LogDrainBounds.RUN_END_MILLIS + " interrupted=false"), drains);
		assertEquals(ApiStatus.State.COMPLETED, status.state());
	}

	/** With the engine's own wait, an event still being written holds the COMPLETED status back. */
	@Test
	void aQueuedEventIsWrittenBeforeTheRunReportsCompleted() throws Exception {
		status.setRunning("step", RUN_ID);
		final var written = new AtomicBoolean();
		final var context = ((org.apache.logging.log4j.core.Logger) Loggers.ERR).getContext();
		final String name = "run-end-drain-" + UUID.randomUUID();
		final var appender = slowAppender(name, 300, written);
		final var loggerConfig = context.getConfiguration().getLoggerConfig(Loggers.ERR.getName());
		final Run delegate = mock(Run.class);
		doAnswer(invocation -> {
			context.getLogger(Loggers.ERR.getName()).error(name);
			return null;
		}).when(delegate).run();
		try {
			loggerConfig.addAppender(appender, null, null);
			context.updateLoggers();

			new RunServlet.StatusAwareRun(delegate, status).run();

			assertEquals(ApiStatus.State.COMPLETED, status.state());
			assertTrue(written.get(), "the event was written before COMPLETED");
		} finally {
			LogUtil.awaitQueuedEvents(10_000);
			removeAppender(context, loggerConfig.getName(), name, appender);
		}
	}

	@Test
	void aTerminalFailureWaitsOnceBeforeItReportsFailed() {
		status.setRunning("step", RUN_ID);
		final Run delegate = mock(Run.class);
		doThrow(new IntegrityTerminalException(IntegrityTerminalException.Category.PUBLICATION, "step", "rename failed", null))
						.when(delegate).run();
		final var run = new RunServlet.StatusAwareRun(delegate, status, recordingDrain(false));

		assertThrows(IntegrityTerminalException.class, run::run);

		assertEquals(List.of("RUNNING " + LogDrainBounds.RUN_END_MILLIS + " interrupted=false"), drains);
		assertEquals(ApiStatus.State.FAILED, status.state());
	}

	/** A wait that fails does not keep a terminal failure from being reported. */
	@Test
	void aTerminalFailureIsReportedEvenWhenItsWaitFails() {
		status.setRunning("step", RUN_ID);
		final Run delegate = mock(Run.class);
		doThrow(new IntegrityTerminalException(IntegrityTerminalException.Category.PUBLICATION, "step", "rename failed", null))
						.when(delegate).run();
		final var run = new RunServlet.StatusAwareRun(delegate, status, maxWaitMillis -> {
			throw new IllegalStateException("the wait failed");
		});

		assertThrows(RuntimeException.class, run::run);

		assertEquals(ApiStatus.State.FAILED, status.state());
	}

	@Test
	void aStoppedRunWaitsForTheShorterBoundOnItsInterruptedThread() throws Exception {
		status.setRunning("step", RUN_ID);
		final Run delegate = mock(Run.class);
		when(delegate.runId()).thenReturn(RUN_ID);
		final var started = new CountDownLatch(1);
		doAnswer(invocation -> {
			started.countDown();
			try {
				new CountDownLatch(1).await();
			} catch (final InterruptedException stopped) {
				// The stop's interrupt: as a scenario does, it ends and leaves the flag set
				Thread.currentThread().interrupt();
			}
			return null;
		}).when(delegate).run();
		final var executor = new SingleTaskExecutorImpl();
		try {
			final var run = new RunServlet.StatusAwareRun(delegate, status, recordingDrain(true));
			executor.execute(run);
			assertTrue(started.await(5, TimeUnit.SECONDS));

			assertTrue(run.stopAndAwait(executor, 5, TimeUnit.SECONDS));
		} finally {
			executor.close();
		}

		assertEquals(List.of("RUNNING " + LogDrainBounds.RUN_STOPPED_MILLIS + " interrupted=true"), drains);
		assertEquals(ApiStatus.State.STOPPED, status.state());
	}

	@Test
	void aRunEndingAtJvmExitDoesNotWait() {
		status.setRunning("step", RUN_ID);
		JvmExit.markBegun();

		new RunServlet.StatusAwareRun(mock(Run.class), status, recordingDrain(true)).run();

		assertEquals(List.of(), drains);
		assertEquals(ApiStatus.State.STOPPED, status.state());
	}

	/**
	 * A queue that is full behind a stuck consumer: the wait runs out, and the end is reported within
	 * the wait's bound, with no warning logged into the full queue, where the log call would block.
	 */
	@Test
	void aFullQueueBehindAStuckConsumerDoesNotHoldTheEndPastTheWait() throws Exception {
		status.setRunning("step", RUN_ID);
		final var run = new RunServlet.StatusAwareRun(
						mock(Run.class), status, maxWaitMillis -> LogUtil.awaitQueuedEventsUninterruptibly(Math.min(maxWaitMillis, 300)));
		final ExecutorService executor = Executors.newSingleThreadExecutor();
		try (final var queue = new FullLogQueue()) {
			final long start = System.nanoTime();
			final var ended = executor.submit(run);
			ended.get(5, TimeUnit.SECONDS);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

			assertEquals(ApiStatus.State.COMPLETED, status.state());
			assertTrue(elapsedMillis < 2_000, "the end waited for the wait only: " + elapsedMillis + " ms");
			assertEquals(0, queue.freeSlots(), "the queue stayed full");
		} finally {
			executor.shutdownNow();
		}
	}

	/** Records the status when it is called, its bound and whether the thread was interrupted. */
	private LongPredicate recordingDrain(final boolean written) {
		return maxWaitMillis -> {
			drains.add(status.state() + " " + maxWaitMillis + " interrupted=" + Thread.currentThread().isInterrupted());
			return written;
		};
	}

	private static AbstractOutputStreamAppender<OutputStreamManager> slowAppender(
					final String name, final long writeMillis, final AtomicBoolean written) {
		final OutputStream stream = new OutputStream() {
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
				written.set(true);
			}
		};
		final var manager = new OutputStreamManager(stream, name, PatternLayout.createDefaultLayout(), false) {};
		final var appender = new AbstractOutputStreamAppender<OutputStreamManager>(
						name, PatternLayout.createDefaultLayout(), null, false, true, manager) {};
		appender.start();
		return appender;
	}

	private static void removeAppender(
					final LoggerContext context,
					final String loggerName,
					final String name,
					final AbstractOutputStreamAppender<OutputStreamManager> appender) {
		context.getConfiguration().getLoggerConfig(loggerName).removeAppender(name);
		context.updateLoggers();
		appender.stop();
	}
}

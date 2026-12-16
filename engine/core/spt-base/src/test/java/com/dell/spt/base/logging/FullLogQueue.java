package com.dell.spt.base.logging;

import java.io.OutputStream;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractOutputStreamAppender;
import org.apache.logging.log4j.core.appender.OutputStreamManager;
import org.apache.logging.log4j.core.async.AsyncLoggerContext;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.jmx.RingBufferAdminMBean;
import org.apache.logging.log4j.core.layout.PatternLayout;

/**
 * Fills the engine's asynchronous log queue behind a consumer blocked in a write, as a console
 * stream nobody reads or a stalled disk leaves it: every slot taken, so that a log call blocks until
 * the queue is released. {@link #close()} releases the consumer, waits for the queue to empty and
 * removes the blocking appender, so that later tests start on an empty queue.
 */
public final class FullLogQueue implements AutoCloseable {

	private final LoggerContext context = ((org.apache.logging.log4j.core.Logger) Loggers.ERR).getContext();
	private final String name = "full-log-queue-" + UUID.randomUUID();
	private final CountDownLatch entered = new CountDownLatch(1);
	private final CountDownLatch release = new CountDownLatch(1);
	private final LoggerConfig loggerConfig;
	private final AbstractOutputStreamAppender<OutputStreamManager> appender;
	private final RingBufferAdminMBean ringBuffer;
	private final Thread filler;

	public FullLogQueue() throws InterruptedException {
		if (!(context instanceof AsyncLoggerContext asyncContext)) {
			throw new IllegalStateException("the engine's loggers are not asynchronous: " + context);
		}
		ringBuffer = asyncContext.createRingBufferAdmin();
		final OutputStream stream = new OutputStream() {
			@Override
			public void write(final int b) {
				block();
			}

			@Override
			public void write(final byte[] b, final int off, final int len) {
				block();
			}
		};
		final var manager = new OutputStreamManager(stream, name, PatternLayout.createDefaultLayout(), false) {};
		appender = new AbstractOutputStreamAppender<>(name, PatternLayout.createDefaultLayout(), null, false, true, manager) {};
		appender.start();
		loggerConfig = context.getConfiguration().getLoggerConfig(Loggers.ERR.getName());
		loggerConfig.addAppender(appender, null, null);
		context.updateLoggers();
		final var logger = context.getLogger(Loggers.ERR.getName());
		// A log call into the full queue blocks: the filler, not the test, makes the last ones.
		filler = Thread.ofPlatform().daemon().name(name).start(() -> {
			while (release.getCount() > 0 && ringBuffer.getRemainingCapacity() > 0) {
				logger.error(name);
			}
		});
		if (!entered.await(10, TimeUnit.SECONDS)) {
			close();
			throw new IllegalStateException("the consumer did not reach the blocking appender");
		}
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while (ringBuffer.getRemainingCapacity() > 0) {
			if (System.nanoTime() - deadline >= 0) {
				close();
				throw new IllegalStateException("the queue did not fill: " + ringBuffer.getRemainingCapacity() + " slots free");
			}
			Thread.sleep(1);
		}
	}

	/** The free slots of the queue: 0 while it is held full. */
	public long freeSlots() {
		return ringBuffer.getRemainingCapacity();
	}

	private void block() {
		entered.countDown();
		try {
			// Bounded, so that a test that fails to close it does not hold the suite
			release.await(60, TimeUnit.SECONDS);
		} catch (final InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	@Override
	public void close() throws InterruptedException {
		release.countDown();
		filler.join(TimeUnit.SECONDS.toMillis(10));
		LogUtil.awaitQueuedEvents(30_000);
		loggerConfig.removeAppender(name);
		context.updateLoggers();
		appender.stop();
	}
}

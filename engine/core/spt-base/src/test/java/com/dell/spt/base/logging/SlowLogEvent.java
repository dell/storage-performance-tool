package com.dell.spt.base.logging;

import java.io.OutputStream;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractOutputStreamAppender;
import org.apache.logging.log4j.core.appender.OutputStreamManager;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.layout.PatternLayout;

/**
 * One event queued to the engine's asynchronous loggers whose write takes the given time, as a
 * last trace or integrity row on a slow disk: {@link #written()} tells whether the consumer has
 * finished writing it. {@link #close()} waits for the queue to empty and removes the appender.
 */
public final class SlowLogEvent implements AutoCloseable {

	private final LoggerContext context = ((org.apache.logging.log4j.core.Logger) Loggers.ERR).getContext();
	private final String name = "slow-log-event-" + UUID.randomUUID();
	private final AtomicBoolean written = new AtomicBoolean();
	private final LoggerConfig loggerConfig;
	private final AbstractOutputStreamAppender<OutputStreamManager> appender;

	public SlowLogEvent(final long writeMillis) {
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
		appender = new AbstractOutputStreamAppender<>(name, PatternLayout.createDefaultLayout(), null, false, true, manager) {};
		appender.start();
		loggerConfig = context.getConfiguration().getLoggerConfig(Loggers.ERR.getName());
		loggerConfig.addAppender(appender, null, null);
		context.updateLoggers();
	}

	/** Queues the event. */
	public void log() {
		context.getLogger(Loggers.ERR.getName()).error(name);
	}

	public boolean written() {
		return written.get();
	}

	@Override
	public void close() {
		LogUtil.awaitQueuedEvents(30_000);
		loggerConfig.removeAppender(name);
		context.updateLoggers();
		appender.stop();
	}
}

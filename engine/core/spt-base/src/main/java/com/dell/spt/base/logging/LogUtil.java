package com.dell.spt.base.logging;

import static com.dell.spt.base.Constants.KEY_HOME_DIR;
import static com.dell.spt.base.Constants.KEY_STEP_ID;
import static com.dell.spt.base.Constants.LOCALE_DEFAULT;
import static com.dell.spt.base.Exceptions.throwUncheckedIfInterrupted;
import static com.dell.spt.base.env.DateUtil.TZ_UTC;

import com.dell.spt.base.concurrent.DaemonBase;
import com.dell.spt.base.concurrent.JvmExit;
import java.util.Calendar;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractOutputStreamAppender;
import org.apache.logging.log4j.core.async.AsyncLoggerContext;
import org.apache.logging.log4j.core.util.datetime.DatePrinter;
import org.apache.logging.log4j.core.util.datetime.FastDateFormat;

/** Created by kurila on 06.05.14. */
public interface LogUtil {

	DatePrinter FMT_DT = FastDateFormat.getInstance("yyyyMMdd.HHmmss.SSS", TZ_UTC, LOCALE_DEFAULT);

	// console colors
	String RED = "\u001B[31m",
					GREEN = "\u001B[32m",
					YELLOW = "\u001B[33",
					BLUE = "\u001B[34m",
					CYAN = "\u001B[36m",
					WHITE = "\u001B[37;1m",
					RESET = "\u001B[0m",
					//
					NOOP_COLOR = "\u001B[38;5;101m",
					CREATE_COLOR = "\u001B[38;5;67m",
					READ_COLOR = "\u001B[38;5;65m",
					UPDATE_COLOR = "\u001B[38;5;104m",
					DELETE_COLOR = "\u001B[38;5;137m",
					LIST_COLOR = "\u001B[38;5;138m";

	static String getDateTimeStamp() {
		return FMT_DT.format(Calendar.getInstance(TZ_UTC, LOCALE_DEFAULT).getTime());
	}

	static void init(final String homeDir, final String initialStepId) {
		ThreadContext.put(KEY_HOME_DIR, homeDir);
		ThreadContext.put(KEY_STEP_ID, initialStepId);
		try {
			Runtime.getRuntime()
							.addShutdownHook(
											new Thread("logCtxShutDownHook") {
												@Override
												public final void run() {
													// Before the running step closes: the scenario goes on when it does
													JvmExit.markBegun();
													shutdown();
												}
											});
		} catch (final Exception e) {
			throw new AssertionError(e);
		}
	}

	public static void flushAll() {
		final var logCtx = ((LoggerContext) LogManager.getContext());
		for (final var logger : logCtx.getLoggers()) {
			for (final var appender : logger.getAppenders().values()) {
				if (appender instanceof AbstractOutputStreamAppender) {
					((AbstractOutputStreamAppender) appender).getManager().flush();
				}
			}
		}
	}

	/**
	 * Waits until the asynchronous loggers have written every event queued before the call, for at
	 * most {@code timeoutMillis}. A caller that logs an event and then publishes a state from which a
	 * reader fetches the log file calls it in between.
	 *
	 * @return whether the queue was seen empty in time; {@code true} at once for a synchronous
	 *     logger context
	 */
	static boolean awaitQueuedEvents(final long timeoutMillis) {
		if (!(Loggers.ERR instanceof org.apache.logging.log4j.core.Logger coreLogger)
						|| !(coreLogger.getContext() instanceof AsyncLoggerContext asyncContext)) {
			return true;
		}
		boolean written = false;
		try {
			final var ringBuffer = asyncContext.createRingBufferAdmin();
			final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
			// The consumer gives a slot back only after it has written the event in it; another thread
			// that keeps logging can keep the queue from emptying, which the deadline bounds
			while (true) {
				if (ringBuffer.getRemainingCapacity() == ringBuffer.getBufferSize()) {
					written = true;
					break;
				}
				if (System.nanoTime() - deadline >= 0) {
					break;
				}
				Thread.sleep(1);
			}
		} catch (final InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (final RuntimeException e) {
			// A context that is stopping has no queue to wait for
		}
		return written;
	}

	/**
	 * Waits for the asynchronous loggers to write every queued event, for at most {@code maxWaitMillis},
	 * and gives up once they make no progress for {@link LogDrainBounds#STALL_MILLIS}. An interrupt,
	 * pending or arriving, does not end the wait; the thread's interrupt flag is restored before it
	 * returns. Nothing is flushed: a file appender writes through, and flushing a blocked console
	 * stream could hang past the bound.
	 *
	 * @return whether the queue was seen empty; {@code true} at once for a synchronous logger context
	 */
	static boolean awaitQueuedEventsUninterruptibly(final long maxWaitMillis) {
		return awaitQueuedEventsUninterruptibly(LogDrainBounds.STALL_MILLIS, maxWaitMillis);
	}

	/**
	 * As {@link #awaitQueuedEventsUninterruptibly(long)}, giving up after {@code stallMillis} with no
	 * progress. Progress is a new high of the queue's free capacity: a logger that keeps logging holds
	 * the queue near empty without emptying it, and costs the stall window, not the whole bound.
	 */
	static boolean awaitQueuedEventsUninterruptibly(final long stallMillis, final long maxWaitMillis) {
		if (!(Loggers.ERR instanceof org.apache.logging.log4j.core.Logger coreLogger)
						|| !(coreLogger.getContext() instanceof AsyncLoggerContext asyncContext)) {
			return true;
		}
		boolean interrupted = Thread.interrupted();
		boolean written = false;
		try {
			final var ringBuffer = asyncContext.createRingBufferAdmin();
			final long bufferSize = ringBuffer.getBufferSize();
			final long start = System.nanoTime();
			final long deadline = start + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, maxWaitMillis));
			final long stallNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(0L, stallMillis));
			long lastProgress = start;
			long highestFree = ringBuffer.getRemainingCapacity();
			while (true) {
				final long free = ringBuffer.getRemainingCapacity();
				if (free == bufferSize) {
					written = true;
					break;
				}
				final long now = System.nanoTime();
				if (free > highestFree) {
					highestFree = free;
					lastProgress = now;
				}
				if (now - deadline >= 0 || now - lastProgress >= stallNanos) {
					break;
				}
				try {
					Thread.sleep(1);
				} catch (final InterruptedException e) {
					interrupted = true;
				}
			}
		} catch (final RuntimeException e) {
			// A context that is stopping has no queue to wait for
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
		return written;
	}

	/**
	 * Whether the asynchronous loggers' queue has at least {@link LogDrainBounds#QUEUE_HEADROOM_SLOTS}
	 * free slots, so that a log call returns at once. It does not wait. A caller whose wait for the
	 * queue ran out checks it before it logs so: with a full queue and a stuck consumer, the log call
	 * would block past every bound. {@code true} for a synchronous or stopped logger context.
	 */
	static boolean hasQueueHeadroom() {
		if (!(Loggers.ERR instanceof org.apache.logging.log4j.core.Logger coreLogger)
						|| !(coreLogger.getContext() instanceof AsyncLoggerContext asyncContext)) {
			return true;
		}
		try {
			final var ringBuffer = asyncContext.createRingBufferAdmin();
			// A stopped context reports a size of 0: it queues nothing
			return ringBuffer.getBufferSize() == 0
							|| ringBuffer.getRemainingCapacity() >= LogDrainBounds.QUEUE_HEADROOM_SLOTS;
		} catch (final RuntimeException e) {
			// A context that is stopping has no queue to block on
			return true;
		}
	}

	/**
	 * Closes the engine's daemons, then stops the Log4j contexts so the queued log events are written,
	 * waiting for at most the configured {@code shutdownTimeout} in all. This thread writes nothing to
	 * stdout or stderr, which a reader that stopped reading could block past that wait.
	 */
	static void shutdown() {
		Throwable closeFailure = null;
		try {
			DaemonBase.closeAll();
		} catch (final Throwable cause) {
			throwUncheckedIfInterrupted(cause);
			closeFailure = cause;
		} finally {
			// The engine's loggers are asynchronous, and their thread is a daemon: an event still queued
			// when the JVM halts is lost
			final var contexts = LogContextShutdown.engineContexts();
			LogContextShutdown.quietStatusLogger();
			final var failure = closeFailure;
			LogContextShutdown.stopAll(
							contexts,
							LogContextShutdown.timeoutMillis(contexts),
							() -> {
								if (failure != null) {
									failure.printStackTrace(System.err);
								}
							});
		}
	}

	static String getFailureRatioAnsiColorCode(final long succ, final long fail) {
		if (fail == 0) {
			return "\u001B[38;2;0;200;0m";
		}
		final double total = succ + fail;
		if (fail >= succ) {
			final int red = (int) (200 + 55d * fail / total);
			return "\u001B[38;2;" + red + ";0;0m";
		}
		final int red = (int) (400 * Math.sqrt(fail / total));
		final int green = (int) (200d * succ / total);
		return "\u001B[38;2;" + red + ";" + green + ";0m";
	}

	ThreadLocal<StringBuilder> THR_LOC_MSG_BUILDER = ThreadLocal.withInitial(StringBuilder::new);

	static void exception(
					final Level level, final Throwable e, final String msgPattern, final Object... args) {
		if (Loggers.ERR.isTraceEnabled()) {
			trace(Loggers.ERR, level, e, msgPattern, args);
		} else {
			final var msgBuilder = THR_LOC_MSG_BUILDER.get();
			msgBuilder.setLength(0);
			msgBuilder.append(msgPattern).append("\n\tCAUSE: ").append(e);
			for (var cause = e.getCause(); cause != null; cause = cause.getCause()) {
				msgBuilder.append("\n\tCAUSE: ").append(cause.toString());
			}
			final var msg = Loggers.ERR.getMessageFactory().newMessage(msgBuilder.toString(), args);
			Loggers.ERR.log(level, msg);
		}
	}

	static void trace(
					final Logger logger,
					final Level level,
					final Throwable e,
					final String msgPattern,
					final Object... args) {
		logger.log(level, logger.getMessageFactory().newMessage(msgPattern + ": " + e, args), e);
	}
}

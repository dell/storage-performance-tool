package com.dell.spt.base.logging;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;

/**
 * Captures the messages of one logger for a test. SPT's loggers are asynchronous and deliver through
 * their own thread, so {@link #drain()} logs a unique WARN line and waits until it arrives: every line
 * the test thread logged before it has arrived too, because the ring buffer delivers in order. Lines
 * logged on another thread need their own happens-before edge first.
 */
public final class FencedLogCapture extends AbstractAppender {

	private static final AtomicLong SEQ = new AtomicLong();
	private static final long DRAIN_TIMEOUT_MILLIS = 10_000;
	private static final long DETACH_DRAIN_TIMEOUT_MILLIS = 2_000;

	private final Logger logger;
	private final List<String> messages = Collections.synchronizedList(new ArrayList<>());
	private final ConcurrentHashMap<String, CountDownLatch> fences = new ConcurrentHashMap<>();

	private FencedLogCapture(final String name, final Logger logger) {
		super(name + "-" + SEQ.incrementAndGet(), null, null, true, Property.EMPTY_ARRAY);
		this.logger = logger;
	}

	/**
	 * Attaches a capture to {@code logger} (which must pass WARN) and drains it, so that lines queued
	 * before the attach stay out of it.
	 */
	public static FencedLogCapture attach(final String name, final org.apache.logging.log4j.Logger logger) {
		final var capture = new FencedLogCapture(name, (Logger) logger);
		capture.start();
		capture.logger.addAppender(capture);
		try {
			capture.drain();
			capture.messages.clear();
		} catch (final Throwable t) {
			capture.detach();
			throw t;
		}
		return capture;
	}

	/** Waits until every line logged on this thread before the call has reached the capture. */
	public void drain() {
		drain(DRAIN_TIMEOUT_MILLIS, true);
	}

	/** The captured messages so far; call {@link #drain()} first to include every earlier line. */
	public List<String> messages() {
		synchronized (messages) {
			return List.copyOf(messages);
		}
	}

	/** Drains briefly, then removes and stops the capture, even when the drain fails. */
	public void detach() {
		try {
			drain(DETACH_DRAIN_TIMEOUT_MILLIS, false);
		} finally {
			logger.removeAppender(this);
			stop();
		}
	}

	@Override
	public void append(final LogEvent event) {
		final var message = event.getMessage().getFormattedMessage();
		final var latch = fences.remove(message);
		if (latch != null) {
			latch.countDown();
			return;
		}
		messages.add(message);
	}

	private void drain(final long timeoutMillis, final boolean failOnTimeout) {
		final var token = getName() + "-fence-" + SEQ.incrementAndGet();
		final var latch = new CountDownLatch(1);
		fences.put(token, latch);
		logger.warn(token);
		try {
			final boolean arrived = latch.await(timeoutMillis, TimeUnit.MILLISECONDS);
			if (!arrived && failOnTimeout) {
				throw new AssertionError("Async log fence was not delivered within " + timeoutMillis + " ms");
			}
		} catch (final InterruptedException e) {
			Thread.currentThread().interrupt();
			if (failOnTimeout) {
				throw new AssertionError("Interrupted while draining async logger", e);
			}
		} finally {
			fences.remove(token);
		}
	}
}

package com.dell.spt.base.logging;

/**
 * How long the engine waits for its asynchronous loggers to write their queued events before it
 * hands a step's or a run's files on: before a slice close returns, before the entry collects a
 * worker's files, between two copied trace chunks, and before a run reports its end. Each wait
 * also ends once the queue makes no progress for {@link #STALL_MILLIS}. The remote waits stay well
 * under the image's 10 s {@code sun.rmi.transport.tcp.responseTimeout}.
 */
public final class LogDrainBounds {

	/**
	 * A wait ends when the consumer has written no queued event for this long, as with a stream that
	 * blocks or a logger that keeps logging. One event can be a 16 MiB copied trace chunk, about 0.8 s
	 * of writing at 20 MB/s and more than 2 s when writeback stalls, so the window outlasts such a
	 * write.
	 */
	public static final long STALL_MILLIS = 5_000L;

	/** A slice's close, on the entry and on each worker, inside the entry's close call. */
	public static final long SLICE_CLOSE_MILLIS = 2_000L;

	/** One {@code drainLogs} call on a worker: the worker clamps a longer request to this. */
	public static final long WORKER_CALL_MILLIS = 2_000L;

	/** The least time between two {@code drainLogs} calls to one worker. */
	public static final long WORKER_POLL_PAUSE_MILLIS = 50L;

	/** The entry's polls of every worker's {@code drainLogs} at a step's close, all workers together. */
	public static final long WORKER_BUDGET_MILLIS = 10_000L;

	/** After each copied worker trace chunk on the entry, until one wait times out. */
	public static final long TRACE_CHUNK_MILLIS = 10_000L;

	/** Before the entry collects an async-logged integrity or multipart CSV. */
	public static final long ARTIFACT_AGGREGATION_MILLIS = 10_000L;

	/** Before a run reports {@code COMPLETED} or {@code FAILED}. */
	public static final long RUN_END_MILLIS = 10_000L;

	/** Before a run reports {@code STOPPED}. */
	public static final long RUN_STOPPED_MILLIS = 2_000L;

	/**
	 * The free slots the asynchronous loggers' queue must have for a wait's caller to log what the
	 * wait found: a log call into a full queue blocks until the consumer frees a slot, which a stuck
	 * consumer never does.
	 */
	public static final int QUEUE_HEADROOM_SLOTS = 64;

	private LogDrainBounds() {}
}

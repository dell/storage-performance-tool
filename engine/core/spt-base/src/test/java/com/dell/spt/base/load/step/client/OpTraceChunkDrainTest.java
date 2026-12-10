package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.concurrent.JvmExit;
import com.dell.spt.base.concurrent.JvmExitTestSupport;
import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.load.step.service.file.FileManagerService;
import com.dell.spt.base.logging.LogDrainBounds;
import com.dell.spt.base.logging.Loggers;
import java.io.EOFException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/**
 * The entry copies a worker's trace one chunk at a time through its asynchronous logger, and waits
 * for each chunk to be written before it reads the next, so that the trace is whole when the copy
 * returns. A wait that times out is paid once for the whole step, not once per chunk or per worker.
 */
class OpTraceChunkDrainTest {

	private static final int CHUNKS = 3;

	@Test
	void eachChunkIsWrittenBeforeTheNextIsReadAndBeforeTheWorkerFileIsDeleted() throws Exception {
		final String stepId = "chunk-drain-" + UUID.randomUUID();
		final List<String> events = new CopyOnWriteArrayList<>();
		final FileManagerService worker = worker(stepId, "w1", events);
		final var aggregator = new OpTraceLogFileAggregator(stepId, List.of(FileManager.INSTANCE, worker), maxMillis -> {
			events.add("drain " + maxMillis);
			return true;
		});

		aggregator.close();

		final String drain = "drain " + LogDrainBounds.TRACE_CHUNK_MILLIS;
		assertEquals(
						List.of("w1 read 0", drain, "w1 read 1", drain, "w1 read 2", drain, "w1 read 3", "w1 delete"),
						events);
	}

	@Test
	void aWaitThatTimesOutIsPaidOnceForEveryChunkOfEveryWorker() throws Exception {
		final String stepId = "chunk-drain-timeout-" + UUID.randomUUID();
		final List<String> events = new CopyOnWriteArrayList<>();
		final FileManagerService first = worker(stepId, "w1", events);
		final FileManagerService second = worker(stepId, "w2", events);
		final var aggregator = new OpTraceLogFileAggregator(stepId, List.of(FileManager.INSTANCE, first, second), maxMillis -> {
			events.add("drain " + maxMillis);
			return false;
		});

		aggregator.close();

		assertEquals(
						List.of(
										"w1 read 0", "drain " + LogDrainBounds.TRACE_CHUNK_MILLIS, "w1 read 1", "w1 read 2", "w1 read 3",
										"w1 delete", "w2 read 0", "w2 read 1", "w2 read 2", "w2 read 3", "w2 delete"),
						events);
	}

	/**
	 * A stop interrupts the close during the first chunk's wait: the close returns, and the copy goes
	 * on to the end of the file and deletes it, as before, but starts no wait for a later chunk.
	 */
	@Test
	void aStopDuringTheCopyStartsNoLaterChunkWait() throws Exception {
		final String stepId = "chunk-drain-stop-" + UUID.randomUUID();
		final List<String> events = new CopyOnWriteArrayList<>();
		final var firstWait = new CountDownLatch(1);
		final var releaseFirstWait = new CountDownLatch(1);
		final FileManagerService worker = worker(stepId, "w1", events);
		final var aggregator = new OpTraceLogFileAggregator(stepId, List.of(FileManager.INSTANCE, worker), maxMillis -> {
			events.add("drain " + maxMillis);
			firstWait.countDown();
			// As the engine's wait, it does not end at an interrupt, and keeps it
			boolean interrupted = false;
			while (true) {
				try {
					releaseFirstWait.await(10, TimeUnit.SECONDS);
					break;
				} catch (final InterruptedException e) {
					interrupted = true;
				}
			}
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
			return true;
		});
		final var closeEnded = new CountDownLatch(1);
		final Thread closing = new Thread(() -> {
			try {
				aggregator.close();
			} catch (final Throwable stopped) {
				// The stop's interrupt ends the close
			} finally {
				closeEnded.countDown();
			}
		});
		closing.start();
		assertTrue(firstWait.await(10, TimeUnit.SECONDS), "the first chunk's wait began");

		closing.interrupt();
		assertTrue(closeEnded.await(10, TimeUnit.SECONDS), "the stop ended the close");
		events.add("stopped");
		releaseFirstWait.countDown();

		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while (!events.contains("w1 delete") && System.nanoTime() < deadline) {
			Thread.sleep(5);
		}
		final String drain = "drain " + LogDrainBounds.TRACE_CHUNK_MILLIS;
		assertEquals(
						List.of("w1 read 0", drain, "stopped", "w1 read 1", "w1 read 2", "w1 read 3", "w1 delete"),
						events);
	}

	/** A wait of another aggregator of the same close that timed out spares this copy its waits. */
	@Test
	void aTimeoutEarlierInTheCloseIsNotPaidAgain() throws Exception {
		final String stepId = "chunk-drain-shared-" + UUID.randomUUID();
		final List<String> events = new CopyOnWriteArrayList<>();
		final FileManagerService worker = worker(stepId, "w1", events);
		final var aggregator = new OpTraceLogFileAggregator(stepId, List.of(FileManager.INSTANCE, worker), maxMillis -> {
			events.add("drain " + maxMillis);
			return true;
		}, new AtomicBoolean(true));

		aggregator.close();

		assertEquals(List.of("w1 read 0", "w1 read 1", "w1 read 2", "w1 read 3", "w1 delete"), events);
	}

	/** Once the JVM has begun to exit, the shutdown hook writes the queue: the copy does not wait. */
	@Test
	void aCopyAtJvmExitDoesNotWait() throws Exception {
		final String stepId = "chunk-drain-exit-" + UUID.randomUUID();
		final List<String> events = new CopyOnWriteArrayList<>();
		final FileManagerService worker = worker(stepId, "w1", events);
		final var aggregator = new OpTraceLogFileAggregator(stepId, List.of(FileManager.INSTANCE, worker), maxMillis -> {
			events.add("drain " + maxMillis);
			return true;
		});
		JvmExit.markBegun();
		try {
			aggregator.close();
		} finally {
			JvmExitTestSupport.reset();
		}

		assertEquals(List.of("w1 read 0", "w1 read 1", "w1 read 2", "w1 read 3", "w1 delete"), events);
	}

	/** A worker whose trace file is {@value #CHUNKS} one-byte chunks; it records each read by chunk and its delete. */
	private static FileManagerService worker(final String stepId, final String name, final List<String> events)
					throws Exception {
		final String file = "/" + name + "/" + stepId + "/op.trace.csv";
		final FileManagerService worker = mock(FileManagerService.class);
		when(worker.logFileName(Loggers.OP_TRACES.getName(), stepId)).thenReturn(file);
		doAnswer(invocation -> {
			final long offset = invocation.getArgument(1);
			events.add(name + " read " + offset);
			if (offset >= CHUNKS) {
				throw new EOFException();
			}
			return "\n".getBytes(StandardCharsets.UTF_8);
		}).when(worker).readFromFile(eq(file), anyLong());
		doAnswer(invocation -> {
			events.add(name + " delete");
			return null;
		}).when(worker).deleteFile(file);
		return worker;
	}
}

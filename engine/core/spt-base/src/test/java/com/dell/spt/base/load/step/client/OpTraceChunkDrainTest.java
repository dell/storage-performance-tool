package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.load.step.service.file.FileManagerService;
import com.dell.spt.base.logging.LogDrainBounds;
import com.dell.spt.base.logging.Loggers;
import java.io.EOFException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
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

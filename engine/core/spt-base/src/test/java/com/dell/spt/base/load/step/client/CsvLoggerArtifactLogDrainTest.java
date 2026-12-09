package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.concurrent.JvmExit;
import com.dell.spt.base.concurrent.JvmExitTestSupport;
import com.dell.spt.base.load.lifecycle.OperationLifecycleArtifact;
import com.dell.spt.base.load.lifecycle.OperationLifecycleCounters;
import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.logging.FullLogQueue;
import com.dell.spt.base.logging.LogDrainBounds;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongPredicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Before the entry collects a logger-backed CSV that the slices write through the asynchronous
 * loggers, it waits for the entry's queued rows: once per step close for a consumer that is stuck,
 * not at all for a file the slices write at once, and not at JVM exit.
 */
class CsvLoggerArtifactLogDrainTest {

	private static final String LOGGER = "OperationLifecycle";
	private static final String ARTIFACT = OperationLifecycleArtifact.FILE_NAME;
	private static final String HEADER = OperationLifecycleArtifact.HEADER;

	private final String stepId = "artifact-drain-" + UUID.randomUUID();
	private final List<String> drains = new CopyOnWriteArrayList<>();

	@TempDir
	Path tempDir;

	@AfterEach
	void clearJvmExit() {
		JvmExitTestSupport.reset();
	}

	@Test
	void anAsynchronouslyLoggedArtifactIsCollectedAfterTheWait() throws Exception {
		final Path dir = Files.createDirectory(tempDir.resolve("async"));

		aggregator(dir, true, new AtomicBoolean(), recordingDrain(dir, true)).close();

		assertEquals(List.of("drain " + LogDrainBounds.ARTIFACT_AGGREGATION_MILLIS + " before collection"), drains);
		assertTrue(Files.exists(CsvLoggerArtifactAggregator.nodeSourcePath(dir.resolve(ARTIFACT), 0)), "the artifact was collected");
	}

	@Test
	void anArtifactWrittenAtOnceIsCollectedWithoutWaiting() throws Exception {
		final Path dir = Files.createDirectory(tempDir.resolve("sync"));

		aggregator(dir, false, new AtomicBoolean(), recordingDrain(dir, true)).close();

		assertEquals(List.of(), drains);
		assertTrue(Files.exists(CsvLoggerArtifactAggregator.nodeSourcePath(dir.resolve(ARTIFACT), 0)), "the artifact was collected");
	}

	/** A wait that times out in one aggregator of a close spares the others theirs. */
	@Test
	void aTimedOutWaitIsPaidOncePerStepClose() throws Exception {
		final Path first = Files.createDirectory(tempDir.resolve("first"));
		final Path second = Files.createDirectory(tempDir.resolve("second"));
		final var timedOut = new AtomicBoolean();

		aggregator(first, true, timedOut, recordingDrain(first, false)).close();
		aggregator(second, true, timedOut, recordingDrain(second, false)).close();

		assertEquals(List.of("drain " + LogDrainBounds.ARTIFACT_AGGREGATION_MILLIS + " before collection"), drains);
		assertTrue(timedOut.get());
		assertTrue(Files.exists(CsvLoggerArtifactAggregator.nodeSourcePath(second.resolve(ARTIFACT), 0)), "the second artifact was collected");
	}

	@Test
	void anArtifactCollectedAtJvmExitIsNotWaitedFor() throws Exception {
		final Path dir = Files.createDirectory(tempDir.resolve("exit"));
		JvmExit.markBegun();

		aggregator(dir, true, new AtomicBoolean(), recordingDrain(dir, true)).close();

		assertEquals(List.of(), drains);
	}

	/**
	 * A stuck log writer behind a full queue does not hold the collection: what the waits found is not
	 * logged while the queue has no room.
	 */
	@Test
	void aFullQueueBehindAStuckConsumerDoesNotHoldTheCollection() throws Exception {
		final Path first = Files.createDirectory(tempDir.resolve("full-first"));
		final Path second = Files.createDirectory(tempDir.resolve("full-second"));
		final var timedOut = new AtomicBoolean();
		final ExecutorService closer = Executors.newSingleThreadExecutor();
		// Built before the queue is full and the clock starts: the first mock of a JVM takes a while
		final var firstAggregator = aggregator(first, true, timedOut, recordingDrain(first, false));
		final var secondAggregator = aggregator(second, true, timedOut, recordingDrain(second, false));
		try (var full = new FullLogQueue()) {
			final long start = System.nanoTime();
			closer.submit(() -> {
				firstAggregator.close();
				secondAggregator.close();
				return null;
			}).get(5, TimeUnit.SECONDS);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

			assertTrue(elapsedMillis < 2_000, "the collection was not held: " + elapsedMillis + " ms");
			assertEquals(0, full.freeSlots(), "the queue stayed full");
			assertTrue(Files.exists(CsvLoggerArtifactAggregator.nodeSourcePath(second.resolve(ARTIFACT), 0)));
		} finally {
			closer.shutdownNow();
		}
	}

	/** Records each wait's bound, and whether the entry's file was still uncollected when it began. */
	private LongPredicate recordingDrain(final Path dir, final boolean written) {
		return maxWaitMillis -> {
			final boolean uncollected = Files.exists(dir.resolve(ARTIFACT))
							&& !Files.exists(CsvLoggerArtifactAggregator.nodeSourcePath(dir.resolve(ARTIFACT), 0));
			drains.add("drain " + maxWaitMillis + (uncollected ? " before collection" : " after collection"));
			return written;
		};
	}

	/** An aggregator of one slice, the entry's, whose file in {@code dir} holds one row. */
	private CsvLoggerArtifactAggregator aggregator(
					final Path dir, final boolean loggedAsynchronously, final AtomicBoolean timedOut, final LongPredicate drain)
					throws IOException {
		final Path canonical = dir.resolve(ARTIFACT);
		final var counters = new OperationLifecycleCounters(true, 1, 1, 0, 1, 0, 0, 0, 0, 0);
		Files.writeString(canonical, HEADER + "\n" + OperationLifecycleArtifact.row(1, stepId, "w0", List.of(counters), true) + "\n");
		final FileManager entry = mock(FileManager.class);
		when(entry.logFileName(LOGGER, stepId)).thenReturn(canonical.toString());
		return new CsvLoggerArtifactAggregator(
						stepId, List.of(entry), LOGGER, ARTIFACT, HEADER, loggedAsynchronously, timedOut, drain);
	}
}

package com.dell.spt.base.load.step.file;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.logging.FullLogQueue;
import com.dell.spt.base.logging.LogDrainBounds;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** A worker's {@code drainLogs} answers within its own bound, however long the entry asks it to wait. */
class FileManagerImplDrainLogsTest {

	@Test
	void aLongerRequestIsClampedToTheBoundOfOneCall() throws Exception {
		try (final var queue = new FullLogQueue()) {
			final long start = System.nanoTime();
			final boolean written = FileManager.INSTANCE.drainLogs(60_000);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

			assertFalse(written);
			assertTrue(
							elapsedMillis >= LogDrainBounds.WORKER_CALL_MILLIS - 200
											&& elapsedMillis < LogDrainBounds.WORKER_CALL_MILLIS + 1_500,
							"the call ended at its own bound: " + elapsedMillis + " ms");
		}
	}

	@Test
	void anEmptyQueueIsReportedWrittenAtOnce() throws Exception {
		final long start = System.nanoTime();
		assertTrue(FileManager.INSTANCE.drainLogs(60_000));
		assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 1_000);
	}
}

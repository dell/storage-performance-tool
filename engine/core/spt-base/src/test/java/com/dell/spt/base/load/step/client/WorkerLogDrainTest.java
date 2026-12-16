package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.load.step.service.file.FileManagerService;
import com.dell.spt.base.logging.FullLogQueue;
import com.dell.spt.base.logging.LogDrainBounds;
import com.dell.spt.base.logging.Loggers;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.rmi.Remote;
import java.rmi.RemoteException;
import java.rmi.server.RemoteObject;
import java.rmi.server.RemoteObjectInvocationHandler;
import java.rmi.server.UnicastRemoteObject;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * At a step's close the entry polls each worker's {@code drainLogs} before it collects and deletes
 * the worker's files: until each reports its queue written, within one budget for all workers, and
 * past a worker too old to know the call.
 */
class WorkerLogDrainTest {

	private static final Class<?>[] FILE_MANAGER_SERVICE_INTERFACES = List.of(FileManagerService.class).toArray(Class<?>[]::new);

	@Test
	void eachWorkerIsPolledUntilItsQueueIsWrittenAndNoOtherIsCalled() throws Exception {
		final FileManager entry = mock(FileManager.class);
		final FileManagerService slow = mock(FileManagerService.class);
		when(slow.drainLogs(anyLong())).thenReturn(false, false, true);
		final FileManagerService lost = mock(FileManagerService.class);
		final FileManagerService ready = mock(FileManagerService.class);
		when(ready.drainLogs(anyLong())).thenReturn(true);
		final FileManager notAWorker = mock(FileManager.class);

		final List<String> warnings = warningsWhile(stepId -> LoadStepClientBase.drainWorkerLogs(
						stepId, List.of(entry, slow, lost, ready, notAWorker), index -> index == 2,
						ConcurrentHashMap.newKeySet(), LogDrainBounds.WORKER_BUDGET_MILLIS));

		final var asked = ArgumentCaptor.forClass(Long.class);
		verify(slow, times(3)).drainLogs(asked.capture());
		asked.getAllValues().forEach(millis -> assertTrue(
						millis > 0 && millis <= LogDrainBounds.WORKER_CALL_MILLIS, "one call waits at most 2 s: " + millis));
		verify(ready).drainLogs(anyLong());
		verifyNoInteractions(entry, lost, notAWorker);
		assertEquals(List.of(), warnings);
	}

	@Test
	void theBudgetForAllWorkersEndsThePollWithAWarningNamingEachEngineByIndex() throws Exception {
		final FileManagerService stuck = mock(FileManagerService.class);
		when(stuck.drainLogs(anyLong())).thenAnswer(invocation -> {
			final long maxWaitMillis = invocation.getArgument(0);
			Thread.sleep(Math.min(50, maxWaitMillis));
			return false;
		});
		final FileManagerService next = mock(FileManagerService.class);
		final long budgetMillis = 300;

		final long start = System.nanoTime();
		final List<String> warnings = warningsWhile(stepId -> LoadStepClientBase.drainWorkerLogs(
						stepId, List.of(mock(FileManager.class), stuck, next), index -> false,
						ConcurrentHashMap.newKeySet(), budgetMillis));
		final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

		assertTrue(elapsedMillis < 5_000, "the poll ended at its budget: " + elapsedMillis + " ms");
		verify(next, atLeastOnce()).drainLogs(anyLong());
		assertEquals(2, warnings.size(), warnings.toString());
		assertTrue(warnings.get(0).contains(": engine 1 had not reported its queued log events written"), warnings.toString());
		assertTrue(warnings.get(1).contains(": engine 2 had not reported its queued log events written"), warnings.toString());
	}

	/** A worker whose call never returns holds the close to the budget, and its late answer adds nothing. */
	@Test
	void aFrozenWorkerHoldsTheCloseOnlyToTheBudget() throws Exception {
		final var release = new CountDownLatch(1);
		final var answered = new CountDownLatch(1);
		final FileManagerService frozen = mock(FileManagerService.class);
		when(frozen.drainLogs(anyLong())).thenAnswer(invocation -> {
			try {
				release.await(30, TimeUnit.SECONDS);
				return false;
			} finally {
				answered.countDown();
			}
		});
		final FileManagerService ready = mock(FileManagerService.class);
		when(ready.drainLogs(anyLong())).thenReturn(true);
		final long[] elapsedMillis = new long[1];

		final List<String> warnings = warningsWhile(stepId -> {
			final long start = System.nanoTime();
			LoadStepClientBase.drainWorkerLogs(
							stepId, List.of(mock(FileManager.class), frozen, ready), index -> false,
							ConcurrentHashMap.newKeySet(), 300);
			elapsedMillis[0] = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
			release.countDown();
			assertTrue(answered.await(5, TimeUnit.SECONDS));
			Thread.sleep(200);
		});

		assertTrue(elapsedMillis[0] < 2_000, "the close was held to the budget: " + elapsedMillis[0] + " ms");
		verify(ready).drainLogs(anyLong());
		verify(frozen, times(1)).drainLogs(anyLong());
		assertEquals(1, warnings.size(), warnings.toString());
		assertTrue(warnings.getFirst().contains(": engine 1 had not reported its queued log events written"), warnings.toString());
	}

	/** A failure whose causes loop is walked a bounded depth, not forever. */
	@Test
	void aFailureWithALoopOfCausesIsNotAnOlderWorker() {
		final var first = new IOException("first");
		final var second = new IOException("second", first);
		first.initCause(second);

		assertTimeoutPreemptively(Duration.ofSeconds(2), () -> assertFalse(LoadStepClientBase.lacksLogDrain(first)));
	}

	/** A stuck log writer behind a full queue does not hold the close past the budget: the warning is not logged. */
	@Test
	void aFullQueueBehindAStuckConsumerDoesNotHoldTheCloseAfterTheBudget() throws Exception {
		final FileManagerService stuck = mock(FileManagerService.class);
		when(stuck.drainLogs(anyLong())).thenReturn(false);
		final List<FileManager> fileMgrs = List.of(mock(FileManager.class), stuck);
		final ExecutorService closer = Executors.newSingleThreadExecutor();
		try (var full = new FullLogQueue()) {
			final long start = System.nanoTime();
			closer.submit(() -> LoadStepClientBase.drainWorkerLogs(
							"worker-log-drain-" + UUID.randomUUID(), fileMgrs, index -> false, ConcurrentHashMap.newKeySet(), 300))
							.get(5, TimeUnit.SECONDS);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

			assertTrue(elapsedMillis < 2_000, "the close was held: " + elapsedMillis + " ms");
			assertEquals(0, full.freeSlots(), "the queue stayed full");
		} finally {
			closer.shutdownNow();
		}
	}

	/** A worker that answers at once without waiting is called at most once per pause. */
	@Test
	void aWorkerThatAnswersAtOnceIsNotCalledInATightLoop() throws Exception {
		final var calls = new AtomicInteger();
		// Counts without recording each call, so a tight loop fails the assertion rather than the heap
		final FileManagerService eager = mock(FileManagerService.class, withSettings().stubOnly());
		when(eager.drainLogs(anyLong())).thenAnswer(invocation -> {
			calls.incrementAndGet();
			return false;
		});
		final long budgetMillis = 500;

		warningsWhile(stepId -> LoadStepClientBase.drainWorkerLogs(
						stepId, List.of(mock(FileManager.class), eager), index -> false, ConcurrentHashMap.newKeySet(),
						budgetMillis));

		assertTrue(calls.get() >= 1, "calls: " + calls.get());
		assertTrue(calls.get() <= budgetMillis / LogDrainBounds.WORKER_POLL_PAUSE_MILLIS + 2, "calls: " + calls.get());
	}

	/** A close on an interrupted thread still polls the workers, and leaves the interrupt set. */
	@Test
	void anInterruptedCallerKeepsItsInterrupt() throws Exception {
		final FileManagerService slow = mock(FileManagerService.class);
		when(slow.drainLogs(anyLong())).thenAnswer(invocation -> {
			Thread.sleep(100);
			return true;
		});
		final boolean[] interruptedAfter = new boolean[1];

		final List<String> warnings = warningsWhile(stepId -> {
			Thread.currentThread().interrupt();
			try {
				LoadStepClientBase.drainWorkerLogs(
								stepId, List.of(mock(FileManager.class), slow), index -> false, ConcurrentHashMap.newKeySet(),
								LogDrainBounds.WORKER_BUDGET_MILLIS);
			} finally {
				interruptedAfter[0] = Thread.interrupted();
			}
		});

		assertTrue(interruptedAfter[0], "the caller's interrupt is kept");
		verify(slow).drainLogs(anyLong());
		assertEquals(List.of(), warnings);
	}

	/** A retried close does not call again a worker it found too old. */
	@Test
	void aWorkerFoundTooOldIsNotCalledAgainOnARetriedClose() throws Exception {
		final FileManagerService older = mock(FileManagerService.class);
		final FileManagerService current = mock(FileManagerService.class);
		when(current.drainLogs(anyLong())).thenReturn(true);
		final Set<Integer> warnedOlder = ConcurrentHashMap.newKeySet();
		warnedOlder.add(1);

		final List<String> warnings = warningsWhile(stepId -> LoadStepClientBase.drainWorkerLogs(
						stepId, List.of(mock(FileManager.class), older, current), index -> false, warnedOlder,
						LogDrainBounds.WORKER_BUDGET_MILLIS));

		verifyNoInteractions(older);
		verify(current).drainLogs(anyLong());
		assertEquals(List.of(), warnings);
	}

	/**
	 * A worker of an older version, over real RMI: its stub on the entry has the method, the worker
	 * does not. The step goes on, with one warning per step that names the engine by its index.
	 */
	@Test
	void anOlderWorkerOverRmiIsWarnedOfOnceAndTheOthersAreStillPolled() throws Exception {
		final var older = new OlderFileManager();
		final Remote exported = UnicastRemoteObject.exportObject(older, 0);
		try {
			final var handler = new RemoteObjectInvocationHandler(((RemoteObject) Proxy.getInvocationHandler(exported)).getRef());
			final var stub = (FileManagerService) Proxy.newProxyInstance(
							getClass().getClassLoader(), FILE_MANAGER_SERVICE_INTERFACES, handler);
			assertEquals(7L, stub.fileSize("any"), "the stub reaches the older worker");
			final IOException unknownMethod = assertThrows(IOException.class, () -> stub.drainLogs(1));
			assertTrue(LoadStepClientBase.lacksLogDrain(unknownMethod), String.valueOf(unknownMethod));
			final FileManagerService current = mock(FileManagerService.class);
			when(current.drainLogs(anyLong())).thenReturn(true);
			final Set<Integer> warnedOlder = ConcurrentHashMap.newKeySet();

			final List<String> warnings = warningsWhile(stepId -> {
				// A close that runs again, as a retried one does, warns no more
				for (var close = 0; close < 2; close++) {
					LoadStepClientBase.drainWorkerLogs(
									stepId, List.of(mock(FileManager.class), stub, current), index -> false, warnedOlder,
									LogDrainBounds.WORKER_BUDGET_MILLIS);
				}
			});

			verify(current, times(2)).drainLogs(anyLong());
			assertEquals(1, warnings.size(), warnings.toString());
			assertTrue(warnings.getFirst().startsWith("WARN "), warnings.toString());
			assertTrue(warnings.getFirst().contains(": engine 1 runs an older version"), warnings.toString());
		} finally {
			UnicastRemoteObject.unexportObject(older, true);
		}
	}

	@Test
	void anotherFailureOfTheCallIsWarnedOfAndThePollGoesOn() throws Exception {
		final FileManagerService failing = mock(FileManagerService.class);
		when(failing.drainLogs(anyLong())).thenThrow(new RemoteException("connection reset"));
		final FileManagerService current = mock(FileManagerService.class);
		when(current.drainLogs(anyLong())).thenReturn(true);

		final List<String> warnings = warningsWhile(stepId -> LoadStepClientBase.drainWorkerLogs(
						stepId, List.of(mock(FileManager.class), failing, current), index -> false,
						ConcurrentHashMap.newKeySet(), LogDrainBounds.WORKER_BUDGET_MILLIS));

		verify(failing, times(1)).drainLogs(anyLong());
		verify(current).drainLogs(anyLong());
		assertEquals(1, warnings.size(), warnings.toString());
		assertTrue(warnings.getFirst().contains(": failed to wait for engine 1 to write its queued log events"), warnings.toString());
	}

	/** The file manager remote interface as an engine before {@code drainLogs} exported it, in part. */
	interface OlderFileManagerRemote extends Remote {
		long fileSize(String fileName) throws IOException;
	}

	static final class OlderFileManager implements OlderFileManagerRemote {
		@Override
		public long fileSize(final String fileName) {
			return 7L;
		}
	}

	@FunctionalInterface
	private interface StepAction {
		void run(String stepId) throws Exception;
	}

	/** The WARN and ERROR lines of the Errors logger about a fresh step id while {@code action} ran. */
	private static List<String> warningsWhile(final StepAction action) throws Exception {
		final String stepId = "worker-log-drain-" + UUID.randomUUID();
		final var errors = (Logger) Loggers.ERR;
		final var capture = new Capture(stepId);
		capture.start();
		errors.addAppender(capture);
		try {
			action.run(stepId);
			final String end = stepId + ": end of log";
			Loggers.ERR.error(end);
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
			while (!capture.lines.contains("ERROR " + end)) {
				assertTrue(System.nanoTime() < deadline, "the log did not reach its end: " + capture.lines);
				Thread.sleep(10);
			}
			return capture.lines.stream().filter(line -> !line.equals("ERROR " + end)).toList();
		} finally {
			errors.removeAppender(capture);
			capture.stop();
		}
	}

	private static final class Capture extends AbstractAppender {

		private final String token;
		private final List<String> lines = new CopyOnWriteArrayList<>();

		Capture(final String token) {
			super("workerLogDrainTestCapture-" + token, null, null, true, Property.EMPTY_ARRAY);
			this.token = token;
		}

		@Override
		public void append(final LogEvent event) {
			if (event.getLevel().isMoreSpecificThan(Level.WARN) && event.getMessage().getFormattedMessage().contains(token)) {
				lines.add(event.getLevel() + " " + event.getMessage().getFormattedMessage());
			}
		}
	}
}

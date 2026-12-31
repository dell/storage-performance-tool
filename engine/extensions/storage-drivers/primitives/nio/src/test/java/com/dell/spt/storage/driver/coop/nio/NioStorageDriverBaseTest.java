package com.dell.spt.storage.driver.coop.nio;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.concurrent.Task;
import com.dell.spt.base.concurrent.TaskBase;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.load.lifecycle.OperationLifecycleState;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.storage.driver.coop.CoopStorageDriverBase;
import com.dell.spt.storage.driver.coop.nio.mock.NioStorageDriverMock;
import com.github.akurilov.commons.collection.CircularBuffer;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.impl.BasicConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for NioStorageDriverBase's Condition-based worker signaling.
 * Uses NioStorageDriverMock as the concrete implementation to exercise
 * the submit → signal → worker wake → invokeNio → complete pipeline.
 */
public class NioStorageDriverBaseTest {

	/** How long a test waits for something that must happen, however loaded the host. */
	private static final long LIVENESS_SECONDS = 10;

	private Config storageConfig;
	private DataInput dataInput;
	private OpResultCollector results;

	@BeforeEach
	void setUp() throws Exception {
		storageConfig = buildStorageConfig();
		dataInput = DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("4KB"), 4, false);
		results = new OpResultCollector();
	}

	@AfterEach
	void tearDown() throws Exception {
		if (dataInput != null)
			dataInput.close();
	}

	private NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> newDriver() throws Exception {
		return newDriver(storageConfig);
	}

	private NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> newDriver(Config config) throws Exception {
		var drv = new NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>>(
						"test-nio", dataInput, config, false, 16);
		drv.operationResultOutput(results);
		return drv;
	}

	private BlockingInvokeDriver newBlockingDriver(Config config) throws Exception {
		var drv = new BlockingInvokeDriver("test-nio-blocking", dataInput, config, false, 16);
		drv.operationResultOutput(results);
		return drv;
	}

	private RetainedActiveDriver newRetainedActiveDriver(final Config config) throws Exception {
		final var drv = new RetainedActiveDriver("test-nio-active", dataInput, config, false, 16);
		drv.operationResultOutput(results);
		return drv;
	}

	private ThrowOnceInvokeDriver newThrowOnceInvokeDriver(final Config config) throws Exception {
		final var drv = new ThrowOnceInvokeDriver("test-nio-throw", dataInput, config, false, 16);
		drv.operationResultOutput(results);
		return drv;
	}

	private AlwaysThrowInvokeDriver newAlwaysThrowInvokeDriver(final Config config) throws Exception {
		final var drv = new AlwaysThrowInvokeDriver("test-nio-always-throw", dataInput, config, false, 16);
		drv.operationResultOutput(results);
		return drv;
	}

	private static DataOperationImpl<DataItemImpl> newCreateOp(String name, long size) {
		return new DataOperationImpl<>(0, OpType.CREATE, new DataItemImpl(name, 0, size), null, "/tmp/test", null, null, 0);
	}

	/**
	 * Basic end-to-end: submit a single op, verify it completes through the
	 * Condition-signaled worker path.
	 */
	@Test
	void testSingleOpCompletes() throws Exception {
		try (var drv = newDriver()) {
			drv.start();
			assertTrue(drv.put(newCreateOp("item1", 1024)));
			var result = results.await(2000);
			assertNotNull(result, "Op should complete within timeout");
			assertEquals(Operation.Status.SUCC, result.status());
			drv.stop();
		}
	}

	/**
	 * Submit a batch of ops and verify all complete. Tests that the signal/wake
	 * cycle handles sustained throughput correctly.
	 */
	@Test
	void testBatchOpsAllComplete() throws Exception {
		final int count = 50;
		try (var drv = newDriver()) {
			drv.start();
			for (int i = 0; i < count; i++) {
				var op = newCreateOp("batch-" + i, 512);
				int retries = 0;
				while (!drv.put(op) && retries++ < 200) {
					Thread.sleep(1);
				}
				assertTrue(retries < 200, "Failed to submit op " + i + " after retries");
			}
			for (int i = 0; i < count; i++) {
				var result = results.await(5000);
				assertNotNull(result, "Op " + i + " should complete within timeout");
				assertEquals(Operation.Status.SUCC, result.status());
			}
			drv.stop();
		}
	}

	/**
	 * Start the driver, let workers settle into Condition.await(), then submit an op.
	 * Verifies the signal wakes idle workers promptly — the key behavior of the
	 * Condition-based design replacing the old Thread.sleep(1) polling.
	 */
	@Test
	void testIdleWorkerWakesPromptly() throws Exception {
		try (var drv = newDriver()) {
			drv.start();
			// Let workers settle into Condition.await()
			Thread.sleep(100);

			long submitTime = System.nanoTime();
			assertTrue(drv.put(newCreateOp("wake-test", 256)));
			var result = results.await(500);
			long elapsedMs = (System.nanoTime() - submitTime) / 1_000_000;

			assertNotNull(result, "Op should complete after idle period");
			assertEquals(Operation.Status.SUCC, result.status());
			// With Condition signaling, total latency (dispatch poll + signal + worker process)
			// should be well under 100ms. The dispatch task polls at 1ms intervals, so expect
			// ~1-5ms typical latency.
			assertTrue(elapsedMs < 100, "Op should complete within 100ms but took " + elapsedMs + "ms");
			drv.stop();
		}
	}

	/**
	 * Start the driver with workers idle, then stop. Verifies that the interrupt
	 * from stop() correctly wakes workers from Condition.await() without hanging.
	 */
	@Test
	void testGracefulShutdownFromIdle() throws Exception {
		try (var drv = newDriver()) {
			drv.start();
			// Workers are idle in await
			Thread.sleep(50);
			// Stop should wake workers via interrupt and exit cleanly
			drv.stop();
		}
		// If we get here without hanging, the test passed
	}

	@Test
	void testDriverRestartsAfterBoundedStopWithoutRetainingQueuedWork() throws Exception {
		try (var drv = newDriver()) {
			drv.start();
			assertTrue(drv.put(newCreateOp("before-restart", 256)));
			assertNotNull(results.await(2_000));

			final long stopStarted = System.nanoTime();
			drv.stop();
			final long stopMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStarted);
			assertTrue(stopMillis < 2_000, "stop should remain bounded but took " + stopMillis + " ms");
			assertEquals(0, drv.operationLifecycle().snapshot().generatorBuffered());
			assertEquals(0, drv.operationLifecycle().snapshot().driverQueued());
			assertEquals(0, drv.operationLifecycle().snapshot().inFlight());

			drv.start();
			assertTrue(drv.put(newCreateOp("after-restart", 256)));
			assertNotNull(results.await(2_000), "workers and dispatcher should restart cleanly");
			assertEquals(0, drv.activeOpCount());
			drv.stop();
		}
	}

	@Test
	void aDriverThatAsksForAWorkerPerPermitGetsOneWhenDriverThreadsIsUnset() throws Exception {
		final int permits = Runtime.getRuntime().availableProcessors() * 4 + 3;
		try (var drv = new PermitWorkerDriver("test-nio-permits", dataInput, buildStorageConfig(permits, 0), false, 16)) {
			assertEquals(permits, drv.workerCount(), "one worker per concurrency permit");
			assertTrue(drv.workerPerPermit());
		}
	}

	@Test
	void driverThreadsStillDecidesTheWorkerCountForADriverThatAsksForAWorkerPerPermit() throws Exception {
		try (var drv = new PermitWorkerDriver("test-nio-permits-set", dataInput, buildStorageConfig(40, 5), false, 16)) {
			assertEquals(5, drv.workerCount());
			assertFalse(drv.workerPerPermit(), "fewer workers than permits is not a worker per permit");
		}
	}

	@Test
	void theDefaultWorkerCountIsStillCappedAtTheHardwareThreads() throws Exception {
		final int hardwareThreads = Runtime.getRuntime().availableProcessors();
		try (var drv = newDriver(buildStorageConfig(hardwareThreads * 4 + 3, 0))) {
			assertEquals(hardwareThreads, drv.ioWorkerCount());
			assertFalse(drv.ioWorkerPerPermit());
		}
	}

	/**
	 * With a worker per permit, as many operations as there are permits run at once, although each
	 * blocks its worker for the whole operation. With a worker per hardware thread the rest would
	 * wait in the workers' buffers.
	 */
	@Test
	void everyPermitIsInFlightAtOnceWhenEachHasAWorker() throws Exception {
		final int permits = Runtime.getRuntime().availableProcessors() + 2;
		final var drv = new BlockingPermitWorkerDriver("test-nio-permits-blocking", dataInput, buildStorageConfig(permits, 0), false, 16);
		drv.operationResultOutput(results);
		try {
			drv.start();
			for (var i = 0; i < permits; i++) {
				assertTrue(drv.put(newCreateOp("permit-" + i, 256)));
			}
			assertTrue(drv.awaitWorkerThreadCountAtLeast(permits, 5_000),
							"only " + drv.workerThreadIds.size() + " of " + permits + " operations were in flight at once");
			assertEquals(permits, drv.activeOpCount());
		} finally {
			drv.releaseInvokes();
			for (var i = 0; i < permits; i++) {
				assertNotNull(results.await(5_000));
			}
			drv.close();
		}
	}

	@Test
	void repeatedRestartCyclesTerminateEveryWorkerAndBoundOutstandingState() throws Exception {
		final var config = buildStorageConfig(8, 2);
		try (var drv = newDriver(config)) {
			for (var cycle = 0; cycle < 5; cycle++) {
				drv.start();
				for (var i = 0; i < 8; i++) {
					assertTrue(drv.put(newCreateOp("cycle-" + cycle + "-" + i, 256)));
				}
				for (var i = 0; i < 8; i++) {
					assertNotNull(results.await(2_000));
				}
				drv.stop();
				assertWorkerTasksTerminated(drv);
				assertEquals(0, drv.activeOpCount());
				assertEquals(0, drv.operationLifecycle().snapshot().generatorBuffered());
				assertEquals(0, drv.operationLifecycle().snapshot().driverQueued());
				assertEquals(0, drv.operationLifecycle().snapshot().inFlight());
			}
		}
	}

	@Test
	@Timeout(30)
	void anInterruptedCloseOfAStartedDriverCompletesAndEndsEveryWorker() throws Exception {
		assertInterruptedCloseCompletes(false);
	}

	@Test
	@Timeout(30)
	void anInterruptedCloseOfAStoppedDriverCompletesAndEndsEveryWorker() throws Exception {
		assertInterruptedCloseCompletes(true);
	}

	/**
	 * Closes a driver on an interrupted thread: the close runs to the end without throwing, the
	 * interrupt is still set afterwards and every I/O worker's thread has ended.
	 */
	private void assertInterruptedCloseCompletes(final boolean stopFirst) throws Exception {
		final var drv = newDriver(buildStorageConfig(4, 2));
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("interrupted-close", 256)));
			assertNotNull(results.await(2_000));
			final var workerThreads = workerThreadsOf(drv);
			assertEquals(2, workerThreads.size());
			if (stopFirst) {
				drv.stop();
			}

			Thread.currentThread().interrupt();
			final var closeFailure = thrownBy(drv::close);
			final var stillInterrupted = Thread.interrupted();

			assertNull(closeFailure, () -> "close on an interrupted thread threw " + closeFailure);
			assertTrue(stillInterrupted, "close must keep the caller's interrupt");
			assertTrue(drv.isClosed());
			assertWorkerTaskRegistryCleared(drv);
			for (final var thread : workerThreads) {
				thread.join(2_000);
				assertFalse(thread.isAlive(), "I/O worker " + thread + " still runs after the close");
			}
		} finally {
			Thread.interrupted();
			drv.close();
		}
	}

	@Test
	@Timeout(30)
	void aStopOnAnInterruptedThreadKeepsItsBoundForAWorkerThatIgnoresTheStop() throws Exception {
		final var drv = new StuckInvokeDriver("test-nio-stuck", dataInput, buildStorageConfig(1, 1), false, 16);
		drv.operationResultOutput(results);
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("stuck", 256)));
			assertTrue(drv.invokeEntered.await(2, TimeUnit.SECONDS));

			Thread.currentThread().interrupt();
			final long startedAt = System.nanoTime();
			final var stopFailure = thrownBy(drv::stop);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
			final var stillInterrupted = Thread.interrupted();

			// A worker that outlives the stop wait is warned about and left behind; the stop goes on.
			assertNull(stopFailure, () -> "the stop threw " + stopFailure);
			assertTrue(drv.isStopped());
			assertTrue(stillInterrupted, "the stop must keep the caller's interrupt");
			assertTrue(elapsedMillis >= 900, "the interrupt must not skip the wait, which took " + elapsedMillis + " ms");
			assertTrue(elapsedMillis < 2500, "the wait keeps its one-second bound but took " + elapsedMillis + " ms");
		} finally {
			Thread.interrupted();
			drv.releaseInvoke.countDown();
			drv.close();
		}
	}

	@Test
	@Timeout(30)
	void aStopThatOutlivesAWorkerWarnsOnceWaitsOnceAndStillCloses() throws Exception {
		final var appender = new CapturingAppender();
		appender.start();
		final var logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(Loggers.ERR.getName());
		logger.addAppender(appender);
		final var drv = new StuckInvokeDriver("test-nio-stuck-warn", dataInput, buildStorageConfig(2, 2), false, 16);
		drv.operationResultOutput(results);
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("stuck-warn", 256)));
			assertTrue(drv.invokeEntered.await(2, TimeUnit.SECONDS));
			final var workerThreads = workerThreadsOf(drv);
			// As the step's bounded drain does before it stops the driver: the late operation is
			// settled unresolved, and an unresolved operation cannot become terminal later.
			assertEquals(1, drv.operationLifecycle().resolveOutstandingAsUnresolved());

			final long startedAt = System.nanoTime();
			final var shutdownFailure = thrownBy(drv::shutdown);
			final var stopFailure = thrownBy(drv::stop);
			final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

			assertNull(shutdownFailure, () -> "the shutdown threw " + shutdownFailure);
			assertNull(stopFailure, () -> "the stop threw " + stopFailure);
			assertTrue(drv.isStopped());
			assertTrue(elapsedMillis >= 900, "the shutdown must wait for the worker, which took " + elapsedMillis + " ms");
			// The stop after the shutdown does not wait a second time.
			assertTrue(elapsedMillis < 1800, "the shutdown and stop must wait once but took " + elapsedMillis + " ms");
			final var warnings = appender.awaitLateWorkerWarnings(1, 2_000);
			assertEquals(1, warnings.size(), () -> "one warning per driver, got " + warnings);
			assertEquals(Level.WARN, warnings.get(0).getLevel());
			assertTrue(warnings.get(0).getMessage().getFormattedMessage().contains("1 of 2 I/O workers"),
							warnings.get(0).getMessage().getFormattedMessage());

			final var closeFailure = thrownBy(drv::close);
			assertNull(closeFailure, () -> "the close threw " + closeFailure);
			assertTrue(drv.isClosed());
			appender.flush(logger);
			assertEquals(1, appender.lateWorkerWarnings().size(), "the close logs no second late-worker warning");

			// The worker released after the close ends quietly.
			final int eventsBeforeRelease = appender.events.size();
			drv.releaseInvoke.countDown();
			for (final var thread : workerThreads) {
				thread.join(TimeUnit.SECONDS.toMillis(LIVENESS_SECONDS));
				assertFalse(thread.isAlive(), "I/O worker " + thread + " still runs after its release");
			}
			appender.flush(logger);
			final List<LogEvent> later;
			synchronized (appender.events) {
				later = List.copyOf(appender.events.subList(eventsBeforeRelease, appender.events.size()));
			}
			assertEquals(1, drv.operationLifecycle().snapshot().unresolved());
			assertEquals(0, drv.operationLifecycle().snapshot().terminal());
			assertTrue(later.stream().noneMatch(event -> event.getLevel().isMoreSpecificThan(Level.WARN)
							&& !event.getMessage().getFormattedMessage().startsWith("capture-flush-")),
							() -> "the released worker logged " + later);
		} finally {
			drv.releaseInvoke.countDown();
			drv.close();
			logger.removeAppender(appender);
			appender.stop();
		}
	}

	@Test
	@Timeout(30)
	void aRestartAfterAStopThatLeftAWorkerRunningRefusesCleanly() throws Exception {
		final var drv = new StuckInvokeDriver("test-nio-stuck-restart", dataInput, buildStorageConfig(1, 1), false, 16);
		drv.operationResultOutput(results);
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("stuck-restart", 256)));
			assertTrue(drv.invokeEntered.await(2, TimeUnit.SECONDS));
			final var workerThreads = workerThreadsOf(drv);
			drv.stop();
			assertTrue(drv.isStopped());

			for (var attempt = 0; attempt < 2; attempt++) {
				final var startFailure = thrownBy(drv::start);
				assertInstanceOf(IllegalStateException.class, startFailure, () -> "the restart threw " + startFailure);
				assertTrue(startFailure.getMessage().contains("cannot restart"), startFailure.getMessage());
				assertTrue(drv.isStopped(), "a refused restart leaves the driver stopped");
			}

			// Once the late worker has ended, the driver restarts and serves operations again.
			drv.releaseInvoke.countDown();
			for (final var thread : workerThreads) {
				thread.join(TimeUnit.SECONDS.toMillis(LIVENESS_SECONDS));
				assertFalse(thread.isAlive(), "I/O worker " + thread + " still runs after its release");
			}
			drv.start();
			assertTrue(drv.isStarted());
			assertTrue(drv.put(newCreateOp("after-restart", 256)));
			Operation<DataItemImpl> done;
			do {
				done = results.await(TimeUnit.SECONDS.toMillis(LIVENESS_SECONDS));
				assertNotNull(done, "the restarted driver completes an operation");
			} while (!done.item().name().endsWith("after-restart"));
			assertEquals(Operation.Status.SUCC, done.status());
			drv.stop();
		} finally {
			drv.releaseInvoke.countDown();
			drv.close();
		}
	}

	@Test
	@Timeout(30)
	void aStopWhoseWorkersEndInTimeLogsNoLateWorkerWarning() throws Exception {
		final var appender = new CapturingAppender();
		appender.start();
		final var logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(Loggers.ERR.getName());
		logger.addAppender(appender);
		try (var drv = newDriver(buildStorageConfig(4, 2))) {
			drv.start();
			assertTrue(drv.put(newCreateOp("clean-stop", 256)));
			assertNotNull(results.await(2_000));
			drv.stop();
			assertTrue(drv.isStopped());
			drv.start();
			drv.stop();
			appender.flush(logger);
		} finally {
			logger.removeAppender(appender);
			appender.stop();
		}
		assertEquals(List.of(), appender.lateWorkerWarnings());
	}

	/** What {@code call} threw, or null; it does not touch the interrupt flag. */
	private static Throwable thrownBy(final org.junit.jupiter.api.function.Executable call) {
		try {
			call.execute();
			return null;
		} catch (final Throwable t) {
			return t;
		}
	}

	/** The thread of every I/O worker, once each has started. */
	@SuppressWarnings("unchecked")
	private static List<Thread> workerThreadsOf(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var workersField = NioStorageDriverBase.class.getDeclaredField("ioWorkers");
		workersField.setAccessible(true);
		final var threadField = TaskBase.class.getDeclaredField("taskThread");
		threadField.setAccessible(true);
		final var threads = new ArrayList<Thread>();
		for (final var worker : List.copyOf((List<Task>) workersField.get(driver))) {
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
			var thread = (Thread) threadField.get(worker);
			while (thread == null && System.nanoTime() < deadline) {
				Thread.sleep(1);
				thread = (Thread) threadField.get(worker);
			}
			assertNotNull(thread, "I/O worker " + worker + " started");
			threads.add(thread);
		}
		return threads;
	}

	@Test
	void outputFailureDuringAdmissionClosureReleasesPermitOnceAndPreservesRestartBound() throws Exception {
		final var outputEntered = new CountDownLatch(1);
		final var releaseOutput = new CountDownLatch(1);
		final var drv = newDriver(buildStorageConfig(1, 1));
		drv.operationResultOutput(new Output<>() {
			@Override
			public boolean put(final Operation<DataItemImpl> val) {
				outputEntered.countDown();
				while (releaseOutput.getCount() > 0) {
					try {
						releaseOutput.await();
					} catch (final InterruptedException ignored) {
						// Keep output blocked until admission has closed.
					}
				}
				throw new IllegalStateException("output failed");
			}

			@Override
			public int put(
							final List<Operation<DataItemImpl>> vals, final int from, final int to) {
				return 0;
			}

			@Override
			public int put(final List<Operation<DataItemImpl>> vals) {
				return 0;
			}

			@Override
			public Input<Operation<DataItemImpl>> getInput() {
				return null;
			}

			@Override
			public void close() {}
		});
		final var failed = newCreateOp("output-failure", 256);
		try {
			drv.start();
			assertTrue(drv.put(failed));
			assertTrue(outputEntered.await(2, TimeUnit.SECONDS));

			drv.closeAdmission();
			releaseOutput.countDown();
			awaitLifecycle(
							drv,
							() -> failed.lifecycle().state() == OperationLifecycleState.UNRESOLVED,
							"output failure should retain a lifecycle outcome");
			awaitNioReservationsCleared(drv);
			assertEquals(0, drv.activeOpCount(), "one accepted operation must release exactly one permit");

			drv.stop();
			drv.operationResultOutput(results);
			drv.start();
			assertTrue(drv.put(newCreateOp("after-output-failure", 256)));
			assertNotNull(results.await(2_000));
			assertEquals(0, drv.activeOpCount());
		} finally {
			releaseOutput.countDown();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void invokeFailureSettlesCurrentOperationAndPreservesTrailingBatchAndRestartCapacity() throws Exception {
		final var drv = newThrowOnceInvokeDriver(buildStorageConfig(3, 1));
		final var failed = newCreateOp("invoke-failure", 256);
		final var trailingOne = newCreateOp("trailing-one", 256);
		final var trailingTwo = newCreateOp("trailing-two", 256);
		try {
			drv.start();
			assertEquals(3, drv.put(List.of(failed, trailingOne, trailingTwo)));

			final var completed = new ArrayList<Operation<DataItemImpl>>(3);
			completed.add(results.await(2_000));
			completed.add(results.await(2_000));
			completed.add(results.await(2_000));
			assertTrue(completed.stream().allMatch(java.util.Objects::nonNull),
							"the failing invocation and every trailing local operation must retain an owner");
			assertEquals(1, completed.stream()
							.filter(op -> op.status() == Operation.Status.FAIL_UNKNOWN)
							.count());
			assertEquals(2, completed.stream()
							.filter(op -> op.status() == Operation.Status.SUCC)
							.count());
			awaitNioReservationsCleared(drv);
			assertEquals(0, drv.activeOpCount(), "the accepted batch must release exactly three permits");
			assertEquals(0, drv.operationLifecycle().snapshot().inFlight());
			assertEquals(3, drv.operationLifecycle().snapshot().terminal());

			drv.stop();
			drv.start();
			assertTrue(drv.put(newCreateOp("after-invoke-failure", 256)));
			assertNotNull(results.await(2_000), "the restarted driver must retain full admission capacity");
			assertEquals(0, drv.activeOpCount());
		} finally {
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void repeatedInvokeFailuresRetainOutcomesAndUseOneShotHighSeverityGuard() throws Exception {
		final var drv = newAlwaysThrowInvokeDriver(buildStorageConfig(3, 1));
		try {
			drv.start();
			assertEquals(3, drv.put(List.of(
							newCreateOp("repeated-invoke-failure-1", 256),
							newCreateOp("repeated-invoke-failure-2", 256),
							newCreateOp("repeated-invoke-failure-3", 256))));
			for (var i = 0; i < 3; i++) {
				assertEquals(Operation.Status.FAIL_UNKNOWN, results.await(2_000).status());
			}
			final var logGuardField = NioStorageDriverBase.class.getDeclaredField("operationFailureReported");
			logGuardField.setAccessible(true);
			assertTrue(((AtomicBoolean) logGuardField.get(drv)).get());
			awaitLifecycle(
							drv,
							() -> drv.operationLifecycle().snapshot().terminal() == 3,
							"result publication should finish all lifecycle terminal transitions");
			assertEquals(0, drv.activeOpCount());
			assertEquals(3, drv.operationLifecycle().snapshot().terminal());
		} finally {
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void unexpectedWorkerFailureWithOpenAdmissionRecoversExactUnprocessedSuffix() throws Exception {
		assertUnexpectedWorkerFailureRecovery(false, false);
	}

	@Test
	void unexpectedWorkerFailureAfterAdmissionClosureDoesNotDoubleResolveProcessedPrefix() throws Exception {
		assertUnexpectedWorkerFailureRecovery(true, false);
	}

	@Test
	void unexpectedWorkerFailureAfterDispatchResolvesFaultAndRecoversTrailingSuffix() throws Exception {
		assertUnexpectedWorkerFailureRecovery(false, true);
	}

	@Test
	void openAdmissionRecoveryWakesCapacityBlockedDispatcher() throws Exception {
		final var drv = newDriver(buildStorageConfig(1, 1));
		final var failureEntered = new CountDownLatch(1);
		final var releaseFailure = new CountDownLatch(1);
		final var fault = newWorkerFailureOperation(
						newCreateOp("capacity-signal-fault", 256), failureEntered, releaseFailure, false);
		final var trailingOne = newCreateOp("capacity-signal-trailing-one", 256);
		final var trailingTwo = newCreateOp("capacity-signal-trailing-two", 256);
		try {
			drv.start();
			assertEquals(3, drv.put(List.of(fault, trailingOne, trailingTwo)));
			assertTrue(failureEntered.await(2, TimeUnit.SECONDS));
			awaitDispatchCapacityWaiter(drv);

			releaseFailure.countDown();
			final var resumedFirst = results.await(2_000);
			assertNotNull(resumedFirst,
							"returning the failed permit should wake already-queued work without another put; lifecycle="
											+ drv.operationLifecycle().snapshot() + ", active=" + drv.activeOpCount());
			assertEquals(trailingOne.item().name(), resumedFirst.item().name());
			final var resumedSecond = results.await(2_000);
			assertNotNull(resumedSecond);
			assertEquals(trailingTwo.item().name(), resumedSecond.item().name());
			awaitLifecycle(
							drv,
							() -> drv.operationLifecycle().snapshot().inFlight() == 0,
							"the resumed upstream suffix should reconcile");
			final var lifecycle = drv.operationLifecycle().snapshot();
			assertEquals(3, drv.scheduledOpCount());
			assertEquals(2, drv.completedOpCount());
			assertEquals(2, lifecycle.dispatched());
			assertEquals(2, lifecycle.terminal());
			assertEquals(1, lifecycle.unattempted());
			assertSame(fault, lifecycle.unattemptedOperations().get(0));
			assertEquals(0, lifecycle.driverQueued());
			assertEquals(0, drv.activeOpCount());
		} finally {
			releaseFailure.countDown();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void theWorkerWakesTheDispatcherForThePermitOfAResultTheOutputRejects() throws Exception {
		theWorkerWakesTheDispatcherForThePermitOfALostResult(() -> false);
	}

	@Test
	void theWorkerWakesTheDispatcherForThePermitOfAResultTheOutputFailsOn() throws Exception {
		theWorkerWakesTheDispatcherForThePermitOfALostResult(() -> {
			throw new IllegalStateException("output failed");
		});
	}

	/** The permit is free although the result was lost, and no other completion may follow to wake the dispatcher. */
	private void theWorkerWakesTheDispatcherForThePermitOfALostResult(final BooleanSupplier output) throws Exception {
		final var drv = newBlockingDriver(buildStorageConfig(1, 1));
		drv.operationResultOutput(new OpResultCollector() {
			@Override
			public boolean put(final Operation<DataItemImpl> val) {
				return output.getAsBoolean();
			}
		});
		final var lost = newCreateOp("lost-result", 256);
		try {
			drv.start();
			assertTrue(drv.put(lost));
			assertTrue(drv.awaitInvokeEntered(2_000), "the operation holds the only permit");
			final var wakeUp = stopDispatcherAndClearItsWakeUp(drv);

			drv.releaseInvokes();
			awaitLifecycle(drv, wakeUp::get, "the worker wakes the dispatcher for the permit it freed");
			assertEquals(0, drv.activeOpCount(), "the permit is free before the wake-up");
			assertEquals(OperationLifecycleState.UNRESOLVED, lost.lifecycle().state());
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	/**
	 * While admission is open the worker refuses an operation that ended while it waited, such as a
	 * part of an upload that has failed meanwhile. That frees its permit without a completion.
	 */
	@Test
	void theWorkerWakesTheDispatcherForThePermitOfAnOperationItRefuses() throws Exception {
		final var drv = newDriver(buildStorageConfig(1, 1));
		final var workerHasIt = new CountDownLatch(1);
		final var ended = new CountDownLatch(1);
		final var refused = pausedAtItsFirstStatusRead(newCreateOp("refused", 256), workerHasIt, ended);
		try {
			drv.start();
			assertTrue(drv.put(refused));
			assertTrue(workerHasIt.await(2, TimeUnit.SECONDS), "the worker has the operation and its permit");
			assertTrue(drv.operationLifecycle().unattempted(refused));
			final var wakeUp = stopDispatcherAndClearItsWakeUp(drv);

			ended.countDown();
			awaitLifecycle(drv, wakeUp::get, "the worker wakes the dispatcher for the permit it freed");
			assertEquals(0, drv.activeOpCount(), "the permit is free before the wake-up");
			assertEquals(0, drv.operationLifecycle().snapshot().dispatched(), "the refused operation was not sent");
		} finally {
			ended.countDown();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	/**
	 * Stops only the dispatch task, the one reader of its wake-up flag, and returns the flag cleared:
	 * the next wake-up sets it and it stays set, so a test sees it whatever the timing.
	 */
	private static AtomicBoolean stopDispatcherAndClearItsWakeUp(final CoopStorageDriverBase<?, ?> driver)
					throws Exception {
		final var taskField = CoopStorageDriverBase.class.getDeclaredField("opDispatchTask");
		taskField.setAccessible(true);
		final var task = (TaskBase) taskField.get(driver);
		task.stop();
		assertTrue(task.awaitStop(5, TimeUnit.SECONDS), "the dispatch task stops");
		final var signaledField = task.getClass().getDeclaredField("signaled");
		signaledField.setAccessible(true);
		final var signaled = (AtomicBoolean) signaledField.get(task);
		signaled.set(false);
		return signaled;
	}

	/** The worker reads an operation's status before it dispatches it: that read waits for {@code proceed}. */
	@SuppressWarnings("unchecked")
	private static Operation<DataItemImpl> pausedAtItsFirstStatusRead(
					final Operation<DataItemImpl> delegate, final CountDownLatch reached, final CountDownLatch proceed) {
		final var firstRead = new AtomicBoolean(true);
		return (Operation<DataItemImpl>) Proxy.newProxyInstance(
						Operation.class.getClassLoader(),
						new Class<?>[]{Operation.class
						},
						(proxy, method, args) -> {
							if ("status".equals(method.getName()) && (args == null || args.length == 0)
											&& firstRead.compareAndSet(true, false)) {
								reached.countDown();
								proceed.await();
							}
							try {
								return method.invoke(delegate, args);
							} catch (final InvocationTargetException e) {
								throw e.getCause();
							}
						});
	}

	@Test
	void repeatedWorkerFailuresClaimHighSeverityLoggingOnlyOnce() throws Exception {
		final var appender = new CapturingAppender();
		appender.start();
		final var logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(Loggers.ERR.getName());
		final var previousLevel = logger.getLevel();
		logger.addAppender(appender);
		logger.setLevel(Level.DEBUG);
		try (var drv = newDriver(buildStorageConfig(1, 1))) {
			drv.start();
			for (var i = 0; i < 2; i++) {
				final var failureEntered = new CountDownLatch(1);
				final var releaseFailure = new CountDownLatch(0);
				final var fault = newWorkerFailureOperation(
								newCreateOp("repeated-worker-failure-" + i, 256),
								failureEntered, releaseFailure, false);
				assertTrue(drv.put(fault));
				assertTrue(failureEntered.await(2, TimeUnit.SECONDS));
				final long expectedRecovered = i + 1L;
				awaitLifecycle(
								drv,
								() -> drv.operationLifecycle().snapshot().unattempted() == expectedRecovered,
								"each failed worker batch should recover its operation");
			}
			final var failureEvents = appender.awaitNioFailureEvents(4, 2_000);
			assertEquals(4, failureEvents.size());
			assertEquals(1, failureEvents.stream().filter(event -> event.getLevel() == Level.ERROR).count(),
							"only the first recurring I/O failure should emit at ERROR");
			assertEquals(3, failureEvents.stream().filter(event -> event.getLevel() == Level.DEBUG).count(),
							"later per-operation and worker failures should emit at DEBUG");
			assertEquals(0, drv.activeOpCount());
		} finally {
			logger.removeAppender(appender);
			logger.setLevel(previousLevel);
			appender.stop();
		}
	}

	/**
	 * Submit ops, then stop while some may still be in flight.
	 * Verifies no hang during shutdown with active work.
	 */
	@Test
	void testShutdownDuringProcessing() throws Exception {
		try (var drv = newDriver()) {
			drv.start();
			// Submit a burst of ops
			for (int i = 0; i < 20; i++) {
				drv.put(newCreateOp("inflight-" + i, 1024));
			}
			// Stop immediately while ops may still be processing
			drv.stop();
		}
		// If we get here without hanging, the test passed
	}

	/**
	 * Regression test for the permit leak in submit(List, int, int).
	 *
	 * With concurrency=1, drainPermits() returns at most 1 permit, but the
	 * distribution loop is bounded by (to - j) and opBuffCapacity — not by
	 * the number of permits acquired. This causes all ops in the batch to
	 * enter worker buffers with only 1 permit consumed. Each completion then
	 * releases a permit, inflating availablePermits far past concurrencyLimit.
	 *
	 * After all ops complete, activeOpCount() should be 0. With the bug it
	 * goes deeply negative (e.g. -99 for 100 ops with concurrency=1).
	 */
	@Test
	void testPermitIntegrityAfterBatchCompletion() throws Exception {
		final int opCount = 100;
		final var lowConcurrencyConfig = buildStorageConfig(1);
		try (var drv = newDriver(lowConcurrencyConfig)) {
			drv.start();
			for (int i = 0; i < opCount; i++) {
				var op = newCreateOp("permit-leak-" + i, 256);
				int retries = 0;
				while (!drv.put(op) && retries++ < 500) {
					Thread.sleep(1);
				}
				assertTrue(retries < 500, "Failed to submit op " + i + " after retries");
			}
			// Wait for all ops to complete
			for (int i = 0; i < opCount; i++) {
				var result = results.await(5000);
				assertNotNull(result, "Op " + i + " should complete within timeout");
			}
			// Allow worker threads to finish releasing permits
			Thread.sleep(100);

			int activeOps = drv.activeOpCount();
			assertTrue(activeOps >= 0,
							"activeOpCount() should never be negative after all ops complete, but was " + activeOps
											+ " (permit leak: semaphore has more permits than concurrencyLimit)");
			assertEquals(0, activeOps,
							"activeOpCount() should be exactly 0 when all ops have completed");
			assertTrue(drv.isIdle(), "Driver should be idle after all ops complete");
		}
	}

	/**
	 * Verifies that activeOpCount() never goes negative during processing.
	 *
	 * A monitoring thread samples activeOpCount() while ops are in flight.
	 * With the permit leak, the semaphore overflows as fast-completing ops
	 * release permits that were never acquired, causing negative readings
	 * even mid-run.
	 */
	@Test
	void testActiveOpCountNeverNegativeDuringProcessing() throws Exception {
		final int opCount = 200;
		final var lowConcurrencyConfig = buildStorageConfig(1);
		try (var drv = newDriver(lowConcurrencyConfig)) {
			drv.start();

			final var minObserved = new AtomicInteger(Integer.MAX_VALUE);
			final var monitoring = new AtomicInteger(1);

			// Monitor thread samples activeOpCount at high frequency
			Thread monitor = new Thread(() -> {
				while (monitoring.get() != 0) {
					int active = drv.activeOpCount();
					minObserved.accumulateAndGet(active, Math::min);
					Thread.yield();
				}
			});
			monitor.setDaemon(true);
			monitor.start();

			for (int i = 0; i < opCount; i++) {
				var op = newCreateOp("monitor-" + i, 256);
				int retries = 0;
				while (!drv.put(op) && retries++ < 500) {
					Thread.sleep(1);
				}
				assertTrue(retries < 500, "Failed to submit op " + i);
			}
			// Wait for all ops to complete
			for (int i = 0; i < opCount; i++) {
				var result = results.await(5000);
				assertNotNull(result, "Op " + i + " should complete");
			}
			Thread.sleep(100);

			monitoring.set(0);
			monitor.join(1000);

			int min = minObserved.get();
			assertTrue(min >= 0,
							"activeOpCount() was observed as " + min
											+ " during processing — permits leaked past concurrencyLimit");
		}
	}

	@Test
	void testBatchSubmitProgressWhenWorkerIsExecutingBlockingInvoke() throws Exception {
		final var config = buildStorageConfig(2, 1);
		final var drv = newBlockingDriver(config);
		try {
			drv.start();
			assertTrue(submitWithin(drv, newCreateOp("blocking-0", 256), LIVENESS_SECONDS),
							"the first operation was never accepted");
			assertTrue(drv.awaitInvokeEntered(TimeUnit.SECONDS.toMillis(LIVENESS_SECONDS)),
							"First blocking invoke should start");
			// The worker is in its request and does not hold its buffer lock, so this submit has
			// no reason to refuse.
			final int submitted = drv.submit(List.of(newCreateOp("blocking-1", 256)), 0, 1);
			assertEquals(1, submitted,
							"Batch submit should make progress while another op is in blocking invoke");
			drv.releaseInvokes();
			assertNotNull(results.await(TimeUnit.SECONDS.toMillis(LIVENESS_SECONDS)));
			assertNotNull(results.await(TimeUnit.SECONDS.toMillis(LIVENESS_SECONDS)));
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void closeAdmissionRecoversWorkerQueuedWorkButDrainsActualDispatch() throws Exception {
		final var config = buildStorageConfig(2, 1);
		final var drv = newBlockingDriver(config);
		final var dispatched = newCreateOp("dispatched", 256);
		final var queued = newCreateOp("worker-queued", 256);
		try {
			drv.start();
			assertTrue(drv.put(dispatched));
			assertTrue(drv.awaitInvokeEntered(2_000), "first operation should reach actual invocation");
			assertTrue(drv.put(queued));
			awaitLifecycle(
							drv,
							() -> drv.operationLifecycle().snapshot().dispatched() == 1
											&& drv.operationLifecycle().snapshot().driverQueued() == 1,
							"one operation should be dispatched and one retained in the worker queue");

			drv.closeAdmission();
			final var recovered = drv.recoverQueuedOperations();

			assertEquals(List.of(queued), recovered);
			assertEquals(OperationLifecycleState.UNATTEMPTED, queued.lifecycle().state());
			assertEquals(OperationLifecycleState.DISPATCHED, dispatched.lifecycle().state());
			assertEquals(1, drv.operationLifecycle().snapshot().inFlight());

			drv.releaseInvokes();
			assertNotNull(results.await(2_000), "already-dispatched operation should finish during drain");
			awaitLifecycle(
							drv,
							() -> drv.operationLifecycle().snapshot().inFlight() == 0,
							"dispatched operation should become terminal");
			assertEquals(OperationLifecycleState.TERMINAL, dispatched.lifecycle().state());
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	/**
	 * An operation waits in the worker's buffer behind a blocking one. The stop closes admission and
	 * the worker then settles it as unattempted itself, so queue recovery never returns it. The
	 * tracker's unattempted observer still sees it, once; the dispatched one it never sees.
	 */
	@Test
	void anOperationTheWorkerSettlesAfterTheStopReachesTheUnattemptedObserverOnce() throws Exception {
		final var drv = newBlockingDriver(buildStorageConfig(2, 1));
		final var lifecycle = drv.operationLifecycle();
		final List<Operation<DataItemImpl>> observed = new CopyOnWriteArrayList<>();
		lifecycle.unattemptedObserver(observed::add);
		final var dispatched = newCreateOp("dispatched", 256);
		final var queued = newCreateOp("worker-queued", 256);
		try {
			drv.start();
			assertTrue(drv.put(dispatched));
			assertTrue(drv.awaitInvokeEntered(2_000), "the worker is inside a blocking invocation");
			assertTrue(drv.put(queued));
			awaitOperationsInWorkerBuffers(drv, 1);

			drv.closeAdmission();
			drv.releaseInvokes();
			// The observer runs after the transition is recorded, so wait for it as well as for the state.
			awaitLifecycle(drv,
							() -> queued.lifecycle().state() == OperationLifecycleState.UNATTEMPTED && !observed.isEmpty(),
							"the worker settles the queued operation after the stop");

			assertTrue(drv.recoverQueuedOperations().isEmpty(), "recovery never sees the settled operation");
			awaitLifecycle(drv, () -> lifecycle.snapshot().inFlight() == 0, "the dispatched operation ends");
			assertEquals(OperationLifecycleState.TERMINAL, dispatched.lifecycle().state());
			assertEquals(List.of(queued), observed);
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	/**
	 * A part of a dispatched upload waits in the worker's buffer behind a blocking operation. The stop
	 * closes admission and the worker then refuses the part before queue recovery runs, so recovery never
	 * sees it. The upload can no longer complete, so the refusal settles it unresolved at once.
	 */
	@Test
	@SuppressWarnings("unchecked")
	void aPartTheWorkerRefusesAfterTheStopLeavesItsUploadUnresolved() throws Exception {
		final var drv = newBlockingDriver(buildStorageConfig(2, 1));
		final var lifecycle = drv.operationLifecycle();
		final var item = new DataItemImpl("upload", 0, 2048);
		item.dataInput(dataInput);
		final var upload = new CompositeDataOperationImpl<DataItemImpl>(0, OpType.CREATE, item, null, "/tmp/test", null, null, 0, 1024);
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("blocking", 256)));
			assertTrue(drv.awaitInvokeEntered(2_000), "the worker is inside a blocking invocation");
			assertTrue(lifecycle.driverQueued(upload));
			assertTrue(lifecycle.dispatched(upload), "the upload's initiation was dispatched");
			final var part = (Operation<DataItemImpl>) upload.subOperations().get(0);
			assertTrue(lifecycle.driverQueued(part));
			assertTrue(drv.submit(part), "the part waits in the worker's buffer");

			drv.closeAdmission();
			drv.releaseInvokes();
			awaitLifecycle(drv, () -> part.lifecycle().state() == OperationLifecycleState.UNATTEMPTED,
							"the worker refuses the part after the stop");

			assertEquals(OperationLifecycleState.UNRESOLVED, upload.lifecycle().state(), () -> lifecycle.snapshot().toString());
			assertTrue(drv.recoverQueuedOperations().isEmpty(), "recovery never sees the refused part");
			awaitLifecycle(drv, () -> lifecycle.snapshot().inFlight() == 0, "the blocking operation ends");
			assertEquals(1, lifecycle.snapshot().unresolved(), () -> lifecycle.snapshot().toString());
			assertFalse(lifecycle.hasOutstandingOperations(), () -> lifecycle.snapshot().toString());
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	/**
	 * While admission is open, a part the worker refuses because its circulation went stale is
	 * marked unattempted, as before the stop's settlement existed; its upload, still dispatched, is
	 * left alone.
	 */
	@Test
	@SuppressWarnings("unchecked")
	void aPartTheWorkerRefusesWhileAdmissionIsOpenLeavesItsUploadDispatched() throws Exception {
		final var drv = newBlockingDriver(buildStorageConfig(2, 1));
		final var lifecycle = drv.operationLifecycle();
		final var item = new DataItemImpl("upload", 0, 2048);
		item.dataInput(dataInput);
		final var upload = new CompositeDataOperationImpl<DataItemImpl>(0, OpType.CREATE, item, null, "/tmp/test", null, null, 0, 1024);
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("blocking", 256)));
			assertTrue(drv.awaitInvokeEntered(2_000), "the worker is inside a blocking invocation");
			assertTrue(lifecycle.driverQueued(upload));
			assertTrue(lifecycle.dispatched(upload), "the upload's initiation was dispatched");
			final var part = (Operation<DataItemImpl>) upload.subOperations().get(0);
			assertTrue(lifecycle.driverQueued(part));
			assertTrue(drv.submit(part), "the part waits in the worker's buffer");

			lifecycle.enforceDispatchDeadline(System.nanoTime());
			drv.releaseInvokes();
			awaitLifecycle(drv, () -> part.lifecycle().state() == OperationLifecycleState.UNATTEMPTED,
							"the worker refuses the part while admission is open");

			assertEquals(OperationLifecycleState.DISPATCHED, upload.lifecycle().state(),
							() -> "the upload is left alone: " + lifecycle.snapshot());
			awaitLifecycle(drv, () -> lifecycle.snapshot().inFlight() == 1, "the blocking operation ends");
			assertEquals(0, lifecycle.snapshot().unresolved(), () -> lifecycle.snapshot().toString());
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void closeAdmissionRetainsActiveNioWorkForTheBoundedDrain() throws Exception {
		final var drv = newRetainedActiveDriver(buildStorageConfig(1, 1));
		final var dispatched = newCreateOp("retained-active", 256);
		try {
			drv.start();
			assertTrue(drv.put(dispatched));
			assertTrue(drv.awaitInvocation(2_000));
			awaitLifecycle(
							drv,
							() -> dispatched.lifecycle().state() == OperationLifecycleState.DISPATCHED,
							"operation should cross the actual dispatch boundary");

			drv.closeAdmission();
			assertTrue(drv.recoverQueuedOperations().isEmpty());
			assertNull(results.await(100), "active work must not be terminalized by admission closure");
			assertEquals(OperationLifecycleState.DISPATCHED, dispatched.lifecycle().state());
			assertEquals(1, drv.operationLifecycle().snapshot().inFlight());

			drv.allowCompletion();
			assertNotNull(results.await(2_000));
			awaitLifecycle(
							drv,
							() -> dispatched.lifecycle().state() == OperationLifecycleState.TERMINAL,
							"active work should remain runnable during the drain");
		} finally {
			drv.allowCompletion();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	@Test
	void testBatchSubmitDistributesAcrossMultipleWorkers() throws Exception {
		final int workerCount = 4;
		final int opCount = 8;
		final var config = buildStorageConfig(8, workerCount);
		final var drv = newBlockingDriver(config);
		try {
			drv.start();
			final List<Operation<DataItemImpl>> ops = new ArrayList<>(opCount);
			for (int i = 0; i < opCount; i++) {
				ops.add(newCreateOp("fair-" + i, 256));
			}
			final int submitted = drv.submit(ops, 0, opCount);
			assertEquals(opCount, submitted);
			assertTrue(drv.awaitWorkerThreadCountAtLeast(2, 2_000),
							"Batch submit should distribute work so at least two workers execute invokeNio");
			drv.releaseInvokes();
			for (int i = 0; i < opCount; i++) {
				assertNotNull(results.await(5_000), "Op " + i + " should complete");
			}
		} finally {
			drv.releaseInvokes();
			if (drv.isStarted()) {
				drv.stop();
			}
			drv.close();
		}
	}

	// --- Test infrastructure ---

	/** Minimal storage config matching the driver constructor hierarchy. */
	/**
	 * A worker that has finished an operation gives up its reservation before it releases the
	 * permit, so the operation that takes the permit is handed to an idle worker. Before, the worker
	 * counted as busy until it had published the result, and the operation could be queued behind a
	 * worker blocked in a request, where it waited for that request although its permit was free.
	 *
	 * <p>The fast operations are held in their requests until every one of them has a worker, so
	 * none is handed to a worker that the test already holds in the output. The round robin then
	 * starts at the blocked worker, so a placement that does not skip it always lands on it.
	 */
	@Test
	void anOperationThatTakesAReleasedPermitNeverWaitsBehindAWorkerBlockedInARequest() throws Exception {
		replacementsRunWhileAWorkerIsBlocked(1);
	}

	@Test
	void aBatchThatTakesReleasedPermitsNeverWaitsBehindAWorkerBlockedInARequest() throws Exception {
		replacementsRunWhileAWorkerIsBlocked(3);
	}

	private void replacementsRunWhileAWorkerIsBlocked(final int replacements) throws Exception {
		final var stuckEntered = new CountDownLatch(1);
		final var unstick = new CountDownLatch(1);
		final var fastEntered = new CountDownLatch(replacements);
		final var finishFast = new CountDownLatch(1);
		final var publishing = new CountDownLatch(replacements);
		final var publish = new CountDownLatch(1);
		final var replaced = new CountDownLatch(replacements);
		final var drv = new PermitWorkerDriver(
						"test-nio-replacement", dataInput, buildStorageConfig(replacements + 1, 0), false, 16) {
			@Override
			protected void invokeNio(final Operation<DataItemImpl> op) {
				if (op.item().name().equals("stuck") && !awaitUnlessInterrupted(stuckEntered, unstick)) {
					op.status(Operation.Status.INTERRUPTED);
					return;
				}
				// A fast operation that finished before the next one is placed would leave its worker
				// held in the output, idle to the driver: the next one could be handed to it and
				// never reach the output.
				if (op.item().name().startsWith("fast-") && !awaitUnlessInterrupted(fastEntered, finishFast)) {
					op.status(Operation.Status.INTERRUPTED);
					return;
				}
				if (op.item().name().startsWith("replacement-")) {
					replaced.countDown();
				}
				super.invokeNio(op);
			}
		};
		drv.operationResultOutput(new OpResultCollector() {
			@Override
			public boolean put(final Operation<DataItemImpl> op) {
				// A published result names its item with the path.
				if (op.item().name().contains("/fast-")) {
					publishing.countDown();
					awaitUnlessInterrupted(null, publish);
				}
				return super.put(op);
			}

			@Override
			public int put(final List<Operation<DataItemImpl>> ops, final int from, final int to) {
				var n = 0;
				for (var i = from; i < to && put(ops.get(i)); i++) {
					n++;
				}
				return n;
			}
		});
		try {
			drv.start();
			assertTrue(drv.put(newCreateOp("stuck", 256)));
			assertTrue(stuckEntered.await(LIVENESS_SECONDS, TimeUnit.SECONDS),
							"the first operation never reached its worker");
			final var stuckWorker = theOnlyReservedWorker(drv);
			for (var i = 0; i < replacements; i++) {
				assertTrue(drv.put(newCreateOp("fast-" + i, 256)));
			}
			assertTrue(fastEntered.await(LIVENESS_SECONDS, TimeUnit.SECONDS),
							"the fast operations never reached their workers");
			finishFast.countDown();
			assertTrue(publishing.await(LIVENESS_SECONDS, TimeUnit.SECONDS),
							"the fast operations never reached the output");
			// Their permits are free while their workers are still publishing, and one worker is
			// blocked in its request.
			startRoundRobinAt(drv, stuckWorker);
			final var batch = new ArrayList<Operation<DataItemImpl>>();
			for (var i = 0; i < replacements; i++) {
				batch.add(newCreateOp("replacement-" + i, 256));
			}
			if (replacements == 1) {
				assertTrue(drv.put(batch.get(0)));
			} else {
				assertEquals(replacements, drv.put(batch, 0, replacements));
			}
			// Every worker is still blocked, so the replacements wait in the buffers they were handed
			// to. Released before that, a worker that finished publishing would show idle again.
			awaitOperationsInWorkerBuffers(drv, replacements);
			publish.countDown();
			// The blocked worker is released only below, so a replacement handed to it never runs.
			assertTrue(replaced.await(LIVENESS_SECONDS, TimeUnit.SECONDS),
							"a replacement waited behind the worker blocked in its request");
		} finally {
			finishFast.countDown();
			publish.countDown();
			unstick.countDown();
			drv.close();
		}
	}

	/** The worker that holds a reservation; fails unless exactly one does. */
	private static int theOnlyReservedWorker(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("opBuffReserved");
		field.setAccessible(true);
		final var reserved = (int[]) field.get(driver);
		var worker = -1;
		for (var i = 0; i < reserved.length; i++) {
			if (reserved[i] > 0) {
				assertEquals(-1, worker, "more than one worker holds a reservation");
				worker = i;
			}
		}
		assertTrue(worker >= 0, "no worker holds a reservation");
		return worker;
	}

	/** Waits until the workers' buffers hold {@code count} operations in all. */
	private static void awaitOperationsInWorkerBuffers(final NioStorageDriverBase<?, ?> driver, final int count)
					throws Exception {
		final var buffsField = NioStorageDriverBase.class.getDeclaredField("opBuffs");
		buffsField.setAccessible(true);
		final var locksField = NioStorageDriverBase.class.getDeclaredField("opBuffLocks");
		locksField.setAccessible(true);
		final var buffs = (CircularBuffer<?>[]) buffsField.get(driver);
		final var locks = (Lock[]) locksField.get(driver);
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIVENESS_SECONDS);
		var buffered = 0;
		while (true) {
			buffered = 0;
			var allRead = true;
			for (var i = 0; i < buffs.length; i++) {
				// Bounded, so a driver that holds a buffer's lock fails the wait instead of hanging it.
				if (!locks[i].tryLock(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
					allRead = false;
					break;
				}
				try {
					buffered += buffs[i].size();
				} finally {
					locks[i].unlock();
				}
			}
			if (!allRead) {
				fail("a worker's buffer lock stayed held for " + LIVENESS_SECONDS + " s");
			}
			if (buffered >= count || System.nanoTime() - deadline >= 0) {
				break;
			}
			Thread.sleep(1);
		}
		assertEquals(count, buffered, "operations in the workers' buffers");
	}

	/** Makes the next submission start its round robin at the given worker. */
	private static void startRoundRobinAt(final NioStorageDriverBase<?, ?> driver, final int worker) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("rrc");
		field.setAccessible(true);
		((AtomicLong) field.get(driver)).set(worker);
	}

	/**
	 * Submits {@code op} until the driver accepts it. A worker that does not serve its own permit
	 * holds its buffer lock each time it looks for work, and a submit that finds every worker's
	 * lock taken refuses the operation; the dispatch task retries such a refusal, and so does this.
	 */
	private static boolean submitWithin(
					final NioStorageDriverBase<DataItemImpl, Operation<DataItemImpl>> driver,
					final Operation<DataItemImpl> op, final long timeoutSeconds) throws InterruptedException {
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
		while (!driver.submit(op)) {
			if (System.nanoTime() - deadline >= 0) {
				return false;
			}
			Thread.sleep(1);
		}
		return true;
	}

	/** Counts the first latch down, if given, then waits for the second; false when interrupted. */
	private static boolean awaitUnlessInterrupted(final CountDownLatch entered, final CountDownLatch release) {
		if (entered != null) {
			entered.countDown();
		}
		try {
			release.await();
			return true;
		} catch (final InterruptedException e) {
			Thread.currentThread().interrupt();
			return false;
		}
	}

	private static Config buildStorageConfig() {
		return buildStorageConfig(4);
	}

	private static Config buildStorageConfig(int concurrency) {
		return buildStorageConfig(concurrency, 2);
	}

	private static Config buildStorageConfig(int concurrency, int driverThreads) {
		Map<String, Object> schema = new HashMap<>();
		schema.put("namespace", String.class);

		Map<String, Object> auth = new HashMap<>();
		auth.put("uid", String.class);
		auth.put("secret", String.class);
		auth.put("token", String.class);
		schema.put("auth", auth);

		Map<String, Object> limitQueue = new HashMap<>();
		limitQueue.put("input", Integer.class);
		Map<String, Object> limit = new HashMap<>();
		limit.put("concurrency", Integer.class);
		limit.put("queue", limitQueue);
		Map<String, Object> driver = new HashMap<>();
		driver.put("type", String.class);
		driver.put("threads", Integer.class);
		driver.put("limit", limit);
		schema.put("driver", driver);

		Map<String, Object> integrityInput = new HashMap<>();
		integrityInput.put("provenance", String.class);
		integrityInput.put("expectedProducerId", String.class);
		Map<String, Object> integrity = new HashMap<>();
		integrity.put("mode", String.class);
		integrity.put("algorithm", String.class);
		integrity.put("input", integrityInput);
		schema.put("integrity", integrity);

		Map<String, Object> netNode = new HashMap<>();
		netNode.put("slice", Boolean.class);
		Map<String, Object> net = new HashMap<>();
		net.put("node", netNode);
		schema.put("net", net);

		Map<String, Object> values = new HashMap<>();
		values.put("namespace", "");

		Map<String, Object> authVals = new HashMap<>();
		authVals.put("uid", "");
		authVals.put("secret", "");
		authVals.put("token", "");
		values.put("auth", authVals);

		Map<String, Object> limitQueueVals = new HashMap<>();
		limitQueueVals.put("input", 64);
		Map<String, Object> limitVals = new HashMap<>();
		limitVals.put("concurrency", concurrency);
		limitVals.put("queue", limitQueueVals);
		Map<String, Object> driverVals = new HashMap<>();
		driverVals.put("type", "dummy-mock");
		driverVals.put("threads", driverThreads);
		driverVals.put("limit", limitVals);
		values.put("driver", driverVals);

		Map<String, Object> integrityInputVals = new HashMap<>();
		integrityInputVals.put("provenance", "none");
		integrityInputVals.put("expectedProducerId", "");
		Map<String, Object> integrityVals = new HashMap<>();
		integrityVals.put("mode", "none");
		integrityVals.put("algorithm", "sha256");
		integrityVals.put("input", integrityInputVals);
		values.put("integrity", integrityVals);

		Map<String, Object> netNodeVals = new HashMap<>();
		netNodeVals.put("slice", false);
		Map<String, Object> netVals = new HashMap<>();
		netVals.put("node", netNodeVals);
		values.put("net", netVals);

		return new BasicConfig("-", schema, values);
	}

	private static void awaitLifecycle(
					final NioStorageDriverBase<?, ?> driver,
					final java.util.function.BooleanSupplier condition,
					final String message) throws InterruptedException {
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
			Thread.sleep(1);
		}
		assertTrue(condition.getAsBoolean(), message + "; lifecycle=" + driver.operationLifecycle().snapshot());
	}

	private static void awaitNioReservationsCleared(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("opBuffReserved");
		field.setAccessible(true);
		final var reserved = (int[]) field.get(driver);
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		while (java.util.Arrays.stream(reserved).anyMatch(value -> value != 0)
						&& System.nanoTime() < deadline) {
			Thread.sleep(1);
		}
		assertTrue(java.util.Arrays.stream(reserved).allMatch(value -> value == 0),
						"NIO worker reservations should be cleared");
	}

	private static void awaitDispatchCapacityWaiter(final CoopStorageDriverBase<?, ?> driver) throws Exception {
		// The dispatch task parks its own thread (blocker = the task) while it waits for capacity.
		final var taskField = CoopStorageDriverBase.class.getDeclaredField("opDispatchTask");
		taskField.setAccessible(true);
		final var task = taskField.get(driver);
		final var threadField = task.getClass().getDeclaredField("dispatchThread");
		threadField.setAccessible(true);
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		var parked = false;
		do {
			final var thread = (Thread) threadField.get(task);
			parked = thread != null
							&& thread.getState() == Thread.State.WAITING
							&& java.util.concurrent.locks.LockSupport.getBlocker(thread) == task;
			if (!parked) {
				Thread.sleep(1);
			}
		} while (!parked && System.nanoTime() < deadline);
		assertTrue(parked, "dispatch task should be waiting for the failed batch to return capacity");
	}

	private void assertUnexpectedWorkerFailureRecovery(
					final boolean closeAdmissionBeforeFailure, final boolean failAfterDispatch) throws Exception {
		final var drv = newBlockingDriver(buildStorageConfig(5, 1));
		final var gate = newCreateOp("worker-failure-gate", 256);
		final var processedPrefix = newCreateOp("processed-prefix", 256);
		final var failureEntered = new CountDownLatch(1);
		final var releaseFailure = new CountDownLatch(1);
		final var fault = newWorkerFailureOperation(
						newCreateOp("fault-boundary", 256), failureEntered, releaseFailure, failAfterDispatch);
		final var recoveredOne = newCreateOp("recovered-one", 256);
		final var recoveredTwo = newCreateOp("recovered-two", 256);
		var closed = false;
		try {
			drv.start();
			assertTrue(drv.put(gate));
			assertTrue(drv.awaitInvokeEntered(2_000), "gate operation should hold the only NIO worker");
			assertEquals(4, drv.put(List.of(processedPrefix, fault, recoveredOne, recoveredTwo)));
			awaitLifecycle(
							drv,
							() -> drv.activeOpCount() == 5,
							"the complete worker-failure batch should hold permits before the gate opens");

			drv.releaseInvokes();
			assertTrue(failureEntered.await(2, TimeUnit.SECONDS),
							"failure should be injected after the processed prefix completes");
			if (closeAdmissionBeforeFailure) {
				drv.closeAdmission();
			}
			releaseFailure.countDown();

			final long expectedUnattempted = failAfterDispatch ? 2 : 3;
			final long expectedUnresolved = failAfterDispatch ? 1 : 0;
			awaitLifecycle(
							drv,
							() -> {
								final var snapshot = drv.operationLifecycle().snapshot();
								return snapshot.unattempted() == expectedUnattempted
												&& snapshot.unresolved() == expectedUnresolved;
							},
							"the exact unprocessed suffix should be recovered");
			awaitNioReservationsCleared(drv);
			final var lifecycle = drv.operationLifecycle().snapshot();
			assertEquals(failAfterDispatch ? 3 : 2, lifecycle.dispatched(),
							"dispatch count must distinguish the fault boundary");
			assertEquals(2, lifecycle.terminal(), "the processed prefix must remain terminal exactly once");
			assertEquals(expectedUnattempted, lifecycle.unattempted());
			assertEquals(expectedUnresolved, lifecycle.unresolved());
			assertEquals(0, lifecycle.driverQueued());
			assertEquals(0, lifecycle.inFlight());
			assertEquals(OperationLifecycleState.TERMINAL, gate.lifecycle().state());
			assertEquals(OperationLifecycleState.TERMINAL, processedPrefix.lifecycle().state());
			assertEquals(
							failAfterDispatch ? OperationLifecycleState.UNRESOLVED : OperationLifecycleState.UNATTEMPTED,
							fault.lifecycle().state());
			assertEquals(OperationLifecycleState.UNATTEMPTED, recoveredOne.lifecycle().state());
			assertEquals(OperationLifecycleState.UNATTEMPTED, recoveredTwo.lifecycle().state());
			assertEquals(expectedUnattempted, lifecycle.unattemptedOperations().size());
			final var recoveredOffset = failAfterDispatch ? 0 : 1;
			if (failAfterDispatch) {
				assertEquals(1, lifecycle.unresolvedOperations().size());
				assertSame(fault, lifecycle.unresolvedOperations().get(0));
			} else {
				assertSame(fault, lifecycle.unattemptedOperations().get(0));
			}
			assertSame(recoveredOne, lifecycle.unattemptedOperations().get(recoveredOffset));
			assertSame(recoveredTwo, lifecycle.unattemptedOperations().get(recoveredOffset + 1));
			assertEquals(5, drv.scheduledOpCount());
			assertEquals(2, drv.completedOpCount());
			assertEquals(0, drv.activeOpCount(), "all five acquired permits should reconcile");
			assertNioBuffersEmpty(drv);
			assertOperationFailureLogGuardClaimed(drv);
			assertNotNull(results.await(2_000), "gate operation should retain its terminal result");
			assertNotNull(results.await(2_000), "processed prefix should retain its terminal result");
			assertNull(results.await(50), "recovered suffix must not publish terminal results");

			final long stopStarted = System.nanoTime();
			drv.stop();
			assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStarted) < 2_000,
							"stop after worker failure should remain bounded");
			assertWorkerTasksTerminated(drv);

			drv.operationResultOutput(results);
			drv.start();
			assertTrue(drv.put(newCreateOp("after-worker-failure", 256)));
			assertNotNull(results.await(2_000), "the restarted driver should retain full capacity");
			assertEquals(0, drv.activeOpCount());
			drv.stop();
			assertWorkerTasksTerminated(drv);

			final long closeStarted = System.nanoTime();
			drv.close();
			closed = true;
			assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStarted) < 2_000,
							"close after worker failure should remain bounded");
			assertWorkerTaskRegistryCleared(drv);
		} finally {
			drv.releaseInvokes();
			releaseFailure.countDown();
			if (!closed) {
				if (drv.isStarted()) {
					drv.stop();
				}
				drv.close();
			}
		}
	}

	@SuppressWarnings("unchecked")
	private static Operation<DataItemImpl> newWorkerFailureOperation(
					final Operation<DataItemImpl> delegate,
					final CountDownLatch failureEntered,
					final CountDownLatch releaseFailure,
					final boolean failAfterDispatch) {
		final var failStatusRead = new AtomicBoolean(true);
		final var failRequestStart = new AtomicBoolean(true);
		final var failFailureStatusWrite = new AtomicBoolean(true);
		return (Operation<DataItemImpl>) Proxy.newProxyInstance(
						Operation.class.getClassLoader(),
						new Class<?>[]{Operation.class
						},
						(proxy, method, args) -> {
							if ("status".equals(method.getName())) {
								if ((args == null || args.length == 0) && failStatusRead.compareAndSet(true, false)) {
									if (!failAfterDispatch) {
										awaitFailureInjection(failureEntered, releaseFailure);
										throw new AssertionError("injected pre-dispatch NIO worker failure");
									}
								}
								if (args != null && args.length == 1
												&& args[0] == Operation.Status.FAIL_UNKNOWN
												&& failFailureStatusWrite.compareAndSet(true, false)) {
									throw new AssertionError("escape per-operation failure handling");
								}
							}
							if (failAfterDispatch && "startRequest".equals(method.getName())
											&& failRequestStart.compareAndSet(true, false)) {
								awaitFailureInjection(failureEntered, releaseFailure);
								throw new AssertionError("injected post-dispatch NIO worker failure");
							}
							try {
								return method.invoke(delegate, args);
							} catch (final InvocationTargetException e) {
								throw e.getCause();
							}
						});
	}

	private static void awaitFailureInjection(
					final CountDownLatch failureEntered, final CountDownLatch releaseFailure) throws InterruptedException {
		failureEntered.countDown();
		if (!releaseFailure.await(2, TimeUnit.SECONDS)) {
			throw new AssertionError("timed out waiting to inject NIO worker failure");
		}
	}

	private static void assertOperationFailureLogGuardClaimed(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("operationFailureReported");
		field.setAccessible(true);
		assertTrue(((AtomicBoolean) field.get(driver)).get(), "worker failure should claim the bounded log guard");
	}

	/** Collects completed operations for test assertions. */
	static class OpResultCollector implements Output<Operation<DataItemImpl>> {
		private final LinkedBlockingQueue<Operation<DataItemImpl>> queue = new LinkedBlockingQueue<>();

		@Override
		public boolean put(Operation<DataItemImpl> val) {
			return queue.offer(val);
		}

		@Override
		public int put(List<Operation<DataItemImpl>> vals, int from, int to) {
			int n = 0;
			for (int i = from; i < to; i++) {
				if (queue.offer(vals.get(i)))
					n++;
				else
					break;
			}
			return n;
		}

		@Override
		public int put(List<Operation<DataItemImpl>> vals) {
			return put(vals, 0, vals.size());
		}

		@Override
		public Input<Operation<DataItemImpl>> getInput() {
			return null;
		}

		@Override
		public void close() {
			queue.clear();
		}

		Operation<DataItemImpl> await(long timeoutMs) throws InterruptedException {
			return queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
		}
	}

	private static final class CapturingAppender extends AbstractAppender {
		private final List<LogEvent> events = Collections.synchronizedList(new ArrayList<>());

		private CapturingAppender() {
			super("nio-worker-failure-capture", null, null, true, Property.EMPTY_ARRAY);
		}

		@Override
		public void append(final LogEvent event) {
			events.add(event.toImmutable());
		}

		private List<LogEvent> awaitNioFailureEvents(final int expected, final long timeoutMs)
						throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
			List<LogEvent> matching;
			do {
				matching = matchingNioFailureEvents();
				if (matching.size() >= expected) {
					return matching;
				}
				Thread.sleep(1);
			} while (System.nanoTime() < deadline);
			return matchingNioFailureEvents();
		}

		/**
		 * Logs a marker on {@code logger} and waits until it arrives, so that every event logged
		 * before it has arrived too; a later check for an absent event then means something.
		 */
		private void flush(final org.apache.logging.log4j.core.Logger logger) throws InterruptedException {
			final var marker = "capture-flush-" + System.nanoTime();
			logger.warn(marker);
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIVENESS_SECONDS);
			while (System.nanoTime() < deadline) {
				synchronized (events) {
					if (events.stream().anyMatch(event -> event.getMessage().getFormattedMessage().equals(marker))) {
						return;
					}
				}
				Thread.sleep(1);
			}
			fail("the log marker did not arrive");
		}

		private List<LogEvent> awaitLateWorkerWarnings(final int expected, final long timeoutMs)
						throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
			List<LogEvent> matching;
			do {
				matching = lateWorkerWarnings();
				if (matching.size() >= expected) {
					return matching;
				}
				Thread.sleep(1);
			} while (System.nanoTime() < deadline);
			return lateWorkerWarnings();
		}

		private List<LogEvent> lateWorkerWarnings() {
			synchronized (events) {
				return events.stream()
								.filter(event -> event.getMessage().getFormattedMessage().contains("did not stop within"))
								.toList();
			}
		}

		private List<LogEvent> matchingNioFailureEvents() {
			synchronized (events) {
				return events.stream()
								.filter(event -> {
									final var message = event.getMessage().getFormattedMessage();
									return message.contains("I/O operation invocation failure")
													|| message.contains("I/O worker failure");
								})
								.toList();
			}
		}
	}

	@SuppressWarnings("unchecked")
	private static void assertWorkerTasksTerminated(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("ioWorkers");
		field.setAccessible(true);
		final var workers = (List<Task>) field.get(driver);
		assertFalse(workers.isEmpty());
		for (final var worker : workers) {
			assertTrue(worker.await(10, TimeUnit.MILLISECONDS), "worker task thread should be terminated");
		}
	}

	@SuppressWarnings("unchecked")
	private static void assertWorkerTaskRegistryCleared(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("ioWorkers");
		field.setAccessible(true);
		assertTrue(((List<Task>) field.get(driver)).isEmpty(), "closed driver should retain no worker tasks");
	}

	private static void assertNioBuffersEmpty(final NioStorageDriverBase<?, ?> driver) throws Exception {
		final var field = NioStorageDriverBase.class.getDeclaredField("opBuffs");
		field.setAccessible(true);
		final var buffers = (Object[]) field.get(driver);
		for (final var buffer : buffers) {
			assertTrue(((com.github.akurilov.commons.collection.CircularBuffer<?>) buffer).isEmpty(),
							"worker queue should be empty after suffix recovery");
		}
	}

	static class RetainedActiveDriver extends NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> {
		private final AtomicInteger invocations = new AtomicInteger();
		private final AtomicBoolean completionAllowed = new AtomicBoolean();

		RetainedActiveDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize);
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			invocations.incrementAndGet();
			if (completionAllowed.get()) {
				super.invokeNio(op);
			} else {
				op.status(Operation.Status.ACTIVE);
				Thread.yield();
			}
		}

		boolean awaitInvocation(final long timeoutMs) throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
			while (invocations.get() == 0 && System.nanoTime() < deadline) {
				Thread.sleep(1);
			}
			return invocations.get() > 0;
		}

		void allowCompletion() {
			completionAllowed.set(true);
		}
	}

	static class ThrowOnceInvokeDriver extends NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> {
		private final AtomicBoolean shouldThrow = new AtomicBoolean(true);

		ThrowOnceInvokeDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize);
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			if (shouldThrow.compareAndSet(true, false)) {
				throw new IllegalStateException("invoke failed");
			}
			super.invokeNio(op);
		}
	}

	static class AlwaysThrowInvokeDriver extends NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> {

		AlwaysThrowInvokeDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize);
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			throw new IllegalStateException("invoke always fails");
		}
	}

	/** The mock with a worker per permit, as a driver whose invokeNio blocks for the whole request asks for. */
	static class PermitWorkerDriver extends NioStorageDriverBase<DataItemImpl, Operation<DataItemImpl>> {

		PermitWorkerDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize, true);
		}

		int workerCount() {
			return ioWorkerCount();
		}

		boolean workerPerPermit() {
			return ioWorkerPerPermit();
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			finishOperation(op);
		}

		@Override
		protected String requestNewPath(final String path) {
			return path;
		}

		@Override
		protected String requestNewAuthToken(final com.dell.spt.base.storage.Credential credential) {
			return null;
		}

		@Override
		public java.util.List<DataItemImpl> list(
						final com.dell.spt.base.item.ItemFactory<DataItemImpl> itemFactory, final String path, final String prefix,
						final int idRadix, final DataItemImpl lastPrevItem, final int count) {
			return java.util.List.of();
		}

		@Override
		public void adjustIoBuffers(final long avgTransferSize, final OpType opType) {}
	}

	/** A worker per permit whose invokeNio blocks until released, to count how many run at once. */
	static final class BlockingPermitWorkerDriver extends PermitWorkerDriver {
		private final CountDownLatch releaseInvoke = new CountDownLatch(1);
		final Set<Long> workerThreadIds = ConcurrentHashMap.newKeySet();

		BlockingPermitWorkerDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize);
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			workerThreadIds.add(Thread.currentThread().threadId());
			try {
				releaseInvoke.await();
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
				op.status(Operation.Status.INTERRUPTED);
				return;
			}
			super.invokeNio(op);
		}

		boolean awaitWorkerThreadCountAtLeast(final int minCount, final long timeoutMs) throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
			while (System.nanoTime() < deadline && workerThreadIds.size() < minCount) {
				Thread.sleep(1);
			}
			return workerThreadIds.size() >= minCount;
		}

		void releaseInvokes() {
			releaseInvoke.countDown();
		}
	}

	/** Holds its first invocation, ignoring interrupts, until released: a worker that outlives a stop. */
	static final class StuckInvokeDriver extends NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> {
		private final CountDownLatch invokeEntered = new CountDownLatch(1);
		private final CountDownLatch releaseInvoke = new CountDownLatch(1);

		StuckInvokeDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize);
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			invokeEntered.countDown();
			while (releaseInvoke.getCount() > 0) {
				try {
					releaseInvoke.await();
				} catch (final InterruptedException ignored) {
					// Hold the worker past its stop, as a request that ignores interrupts does.
				}
			}
			super.invokeNio(op);
		}
	}

	static class BlockingInvokeDriver extends NioStorageDriverMock<DataItemImpl, Operation<DataItemImpl>> {
		private final CountDownLatch invokeEntered = new CountDownLatch(1);
		private final CountDownLatch releaseInvoke = new CountDownLatch(1);
		private final Set<Long> workerThreadIds = ConcurrentHashMap.newKeySet();

		BlockingInvokeDriver(
						final String testStepName,
						final DataInput dataInput,
						final Config storageConfig,
						final boolean verifyFlag,
						final int batchSize) throws Exception {
			super(testStepName, dataInput, storageConfig, verifyFlag, batchSize);
		}

		@Override
		protected void invokeNio(final Operation<DataItemImpl> op) {
			workerThreadIds.add(Thread.currentThread().threadId());
			invokeEntered.countDown();
			try {
				releaseInvoke.await();
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
				op.status(Operation.Status.INTERRUPTED);
				return;
			}
			super.invokeNio(op);
		}

		boolean awaitInvokeEntered(final long timeoutMs) throws InterruptedException {
			return invokeEntered.await(timeoutMs, TimeUnit.MILLISECONDS);
		}

		boolean awaitWorkerThreadCountAtLeast(final int minCount, final long timeoutMs) throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
			while (System.nanoTime() < deadline) {
				if (workerThreadIds.size() >= minCount) {
					return true;
				}
				Thread.sleep(1);
			}
			return workerThreadIds.size() >= minCount;
		}

		void releaseInvokes() {
			releaseInvoke.countDown();
		}
	}
}

package com.dell.spt.storage.driver.coop;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.load.lifecycle.OperationLifecycleState;
import com.dell.spt.storage.driver.coop.mock.CoopStorageDriverMock;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the completion-driven direct dispatch seam on {@link CoopStorageDriverBase}. The
 * caller of {@code pollForDirectDispatch()} models a transport completion which still holds a
 * concurrency permit and asks for the next plain operation to send on the channel it already has.
 */
@SuppressWarnings("unchecked")
class DirectDispatchSeamTest {

	/** Refuses every submit so the dispatcher never consumes queued work on its own. */
	private static class RefusingDriver
					extends CoopStorageDriverMock<DataItem, Operation<DataItem>> {
		private RefusingDriver(final Config storageConfig) throws Exception {
			super("direct-dispatch-step", dataInput(), storageConfig, false, 4);
		}

		@Override
		protected boolean supportsDirectDispatch() {
			return true;
		}

		@Override
		protected boolean submit(final Operation<DataItem> op) {
			return false;
		}

		@Override
		protected int submit(final List<Operation<DataItem>> ops, final int from, final int to) {
			return 0;
		}

		@Override
		protected int submit(final List<Operation<DataItem>> ops) {
			return 0;
		}
	}

	/** Runs no dispatch task, so work placed on the driver's queues stays there for the caller. */
	private static class UndispatchedDriver extends RefusingDriver {
		private UndispatchedDriver(final Config storageConfig) throws Exception {
			super(storageConfig);
		}

		@Override
		protected void doStart() {}
	}

	/** Steals the only permit inside its first submit so the dispatcher retains a backlog. */
	private static final class PermitStealingDriver
					extends CoopStorageDriverMock<DataItem, Operation<DataItem>> {
		private boolean stolen;

		private PermitStealingDriver(final Config storageConfig) throws Exception {
			super("direct-dispatch-backlog-step", dataInput(), storageConfig, false, 4);
		}

		@Override
		protected boolean supportsDirectDispatch() {
			return true;
		}

		@Override
		protected boolean submit(final Operation<DataItem> op) {
			if (!stolen) {
				stolen = true;
				assertTrue(concurrencyThrottle.tryAcquire());
			}
			return false;
		}

		@Override
		protected int submit(final List<Operation<DataItem>> ops, final int from, final int to) {
			return submit(ops.get(from)) ? 1 : 0;
		}

		@Override
		protected int submit(final List<Operation<DataItem>> ops) {
			return submit(ops, 0, ops.size());
		}
	}

	/** Refuses a number of {@code tryLock()} calls, as a lock another thread holds for that long does. */
	private static final class BusyLock extends ReentrantLock {
		private int refusals;

		@Override
		public boolean tryLock() {
			return refusals-- <= 0 && super.tryLock();
		}
	}

	/** An input or child queue that records reads by a thread without the admission lock. */
	private static final class ObservedQueue extends ArrayBlockingQueue<Operation<DataItem>> {
		private final transient ReentrantLock admissionLock;
		private boolean observed;
		private int unlockedReads;

		private ObservedQueue(final ReentrantLock admissionLock) {
			super(16);
			this.admissionLock = admissionLock;
		}

		private void read() {
			if (observed && !admissionLock.isHeldByCurrentThread()) {
				unlockedReads++;
			}
		}

		@Override
		public boolean isEmpty() {
			read();
			return super.isEmpty();
		}

		@Override
		public int size() {
			read();
			return super.size();
		}

		@Override
		public Operation<DataItem> peek() {
			read();
			return super.peek();
		}

		@Override
		public Operation<DataItem> poll() {
			read();
			return super.poll();
		}
	}

	private static void replaceField(
					final CoopStorageDriverBase<?, ?> driver, final String name, final Object value) throws Exception {
		final var field = CoopStorageDriverBase.class.getDeclaredField(name);
		field.setAccessible(true);
		field.set(driver, value);
	}

	private CoopStorageDriverBase<DataItem, Operation<DataItem>> driver;
	private String priorPropertyValue;

	@BeforeEach
	void enableDirectDispatch() {
		priorPropertyValue = System.setProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY, "true");
	}

	@AfterEach
	void closeDriver() throws Exception {
		if (priorPropertyValue == null) {
			System.clearProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY);
		} else {
			System.setProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY, priorPropertyValue);
		}
		if (driver != null) {
			driver.close();
		}
	}

	private static DataInput dataInput() throws Exception {
		return DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("64KB"), 4, false, 0.0, true);
	}

	private static Config storageConfig(final int concurrencyLimit) {
		final var storageConfig = mock(Config.class);
		final var driverConfig = mock(Config.class);
		final var limitConfig = mock(Config.class);
		final var authConfig = mock(Config.class);
		final var integrityConfig = mock(Config.class);
		final var integrityInputConfig = mock(Config.class);
		when(storageConfig.configVal("driver")).thenReturn(driverConfig);
		when(driverConfig.configVal("limit")).thenReturn(limitConfig);
		when(storageConfig.stringVal("namespace")).thenReturn("test-ns");
		when(storageConfig.configVal("auth")).thenReturn(authConfig);
		when(storageConfig.configVal("integrity")).thenReturn(integrityConfig);
		when(integrityConfig.stringVal("mode")).thenReturn("none");
		when(integrityConfig.stringVal("algorithm")).thenReturn("sha256");
		when(integrityConfig.configVal("input")).thenReturn(integrityInputConfig);
		when(integrityInputConfig.stringVal("provenance")).thenReturn("none");
		when(integrityInputConfig.stringVal("expectedProducerId")).thenReturn("");
		when(authConfig.stringVal("uid")).thenReturn("user");
		when(authConfig.stringVal("secret")).thenReturn("secret");
		when(authConfig.stringVal("token")).thenReturn(null);
		when(limitConfig.intVal("concurrency")).thenReturn(concurrencyLimit);
		when(driverConfig.intVal("threads")).thenReturn(0);
		when(storageConfig.intVal("driver-limit-queue-input")).thenReturn(16);
		when(storageConfig.intVal("driver-limit-multipart-objects")).thenReturn(0);
		when(storageConfig.intVal("driver-limit-multipart-parts")).thenReturn(0);
		return storageConfig;
	}

	private static Operation<DataItem> plainOp(final String name) {
		return new DataOperationImpl<>(
						0, OpType.DELETE, new DataItemImpl(name, 0, 1), null, "/bucket", null, List.of(), 0);
	}

	private static Operation<DataItem> compositeOp(final String name) throws Exception {
		final var item = new DataItemImpl(name, 0, 4096);
		item.dataInput(dataInput());
		return new CompositeDataOperationImpl<>(
						0, OpType.CREATE, item, null, "/bucket", null, null, 0, 1024);
	}

	private static void awaitCondition(
					final BooleanSupplier condition, final String failureMessage) throws InterruptedException {
		final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		while (!condition.getAsBoolean() && System.nanoTime() < deadlineNanos) {
			Thread.sleep(10);
		}
		assertTrue(condition.getAsBoolean(), failureMessage);
	}

	/** Starts a driver whose single permit is held by the caller, as a completing op would hold it. */
	private CoopStorageDriverBase<DataItem, Operation<DataItem>> startWithPermitHeld() throws Exception {
		return startWithPermitHeld(new RefusingDriver(storageConfig(1)));
	}

	private CoopStorageDriverBase<DataItem, Operation<DataItem>> startWithPermitHeld(
					final RefusingDriver started) throws Exception {
		final Output<Operation<DataItem>> resultOutput = mock(Output.class);
		when(resultOutput.put(any(Operation.class))).thenReturn(true);
		started.operationResultOutput(resultOutput);
		started.start();
		assertTrue(started.concurrencyThrottle.tryAcquire());
		driver = started;
		return started;
	}

	@Test
	void defaultAndExplicitPropertyControlCapableDrivers() throws Exception {
		for (final String property : new String[]{null, "true", "TRUE", "false", "FALSE", "", "invalid"
		}) {
			if (property == null) {
				System.clearProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY);
			} else {
				System.setProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY, property);
			}
			driver = new RefusingDriver(storageConfig(1));
			final boolean expected = property == null || Boolean.parseBoolean(property);
			assertEquals(expected, driver.directDispatchEnabled());
			// Each driver snapshots the setting once; changing a JVM property is not a live toggle.
			System.setProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY, Boolean.toString(!expected));
			assertEquals(expected, driver.directDispatchEnabled());
			driver.close();
			driver = null;
		}
	}

	@Test
	void defaultDoesNotEnableDriversWithoutTheCapability() throws Exception {
		System.clearProperty(CoopStorageDriverBase.DIRECT_DISPATCH_PROPERTY);
		driver = new CoopStorageDriverMock<DataItem, Operation<DataItem>>(
						"default-no-capability", dataInput(), storageConfig(1), false, 4);
		assertFalse(driver.directDispatchEnabled());
	}

	@Test
	void propertyAloneDoesNotEnableDirectDispatchForDriversWithoutTheCapability() throws Exception {
		final var plainMock = new CoopStorageDriverMock<DataItem, Operation<DataItem>>(
						"no-capability-step", dataInput(), storageConfig(1), false, 4);
		driver = plainMock;

		assertFalse(plainMock.directDispatchEnabled(), "NIO and extension drivers keep dispatcher scheduling");
		try (final var capable = new RefusingDriver(storageConfig(1))) {
			assertTrue(capable.directDispatchEnabled());
		}
	}

	@Test
	void pollsQueuedPlainOperationAndMarksItDispatched() throws Exception {
		final var driver = startWithPermitHeld();
		final var op = plainOp("plain");
		assertTrue(driver.put(op));
		awaitCondition(
						() -> driver.operationLifecycle().snapshot().driverQueued() == 1,
						"operation should be queued while the permit is held");

		assertSame(op, driver.pollForDirectDispatch());

		assertEquals(OperationLifecycleState.DISPATCHED, driver.operationLifecycle().stateOf(op));
		assertTrue(driver.operationLifecycle().hasExplicitDispatchBoundary(op));
		assertNull(driver.pollForDirectDispatch(), "the queue is now empty");
		driver.closeAdmission();
		assertTrue(driver.recoverQueuedOperations().isEmpty(), "a dispatched op is not recovered");
	}

	@Test
	void refusesWhenHeadIsCompositeAndLeavesItQueued() throws Exception {
		final var driver = startWithPermitHeld();
		final var composite = compositeOp("mpu");
		final var plain = plainOp("behind-composite");
		assertTrue(driver.put(composite));
		assertTrue(driver.put(plain));
		awaitCondition(
						() -> driver.operationLifecycle().snapshot().driverQueued() == 2,
						"both operations should be queued while the permit is held");

		assertNull(driver.pollForDirectDispatch(), "composite work belongs to the dispatcher");

		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(composite));
		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(plain));
		driver.closeAdmission();
		assertEquals(2, driver.recoverQueuedOperations().size());
	}

	@Test
	void refusesWhileChildOperationsArePending() throws Exception {
		// A live dispatch task may drain the child before this caller polls, and reports it as
		// backlog only at the end of that iteration; the queued child must be what refuses here
		final var driver = startWithPermitHeld(new UndispatchedDriver(storageConfig(1)));
		final var plain = plainOp("plain");
		assertTrue(driver.put(plain));
		assertEquals(1, driver.operationLifecycle().snapshot().driverQueued());
		final var child = plainOp("child");
		assertTrue(driver.operationLifecycle().driverQueued(child));
		assertTrue(driver.childOpQueue.offer(child));

		assertNull(driver.pollForDirectDispatch(), "child operations keep dispatcher priority");

		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(plain));
	}

	@Test
	void refusesAfterAdmissionCloseAndRecoveryStaysLossless() throws Exception {
		final var driver = startWithPermitHeld();
		final var op = plainOp("late");
		assertTrue(driver.put(op));
		awaitCondition(
						() -> driver.operationLifecycle().snapshot().driverQueued() == 1,
						"operation should be queued while the permit is held");

		driver.closeAdmission();

		assertNull(driver.pollForDirectDispatch(), "nothing crosses dispatch after admission closes");
		assertEquals(List.of(op), driver.recoverQueuedOperations());
		assertEquals(OperationLifecycleState.UNATTEMPTED, driver.operationLifecycle().stateOf(op));
	}

	@Test
	void returnsWithoutParkingWhileTheAdmissionLockIsHeldElsewhere() throws Exception {
		final var driver = startWithPermitHeld(new UndispatchedDriver(storageConfig(1)));
		final var op = plainOp("behind-held-lock");
		assertTrue(driver.put(op));
		final var lockField = CoopStorageDriverBase.class.getDeclaredField("dispatchLock");
		lockField.setAccessible(true);
		final var lock = (ReentrantLock) lockField.get(driver);
		final var locked = new CountDownLatch(1);
		final var release = new CountDownLatch(1);
		try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
			final var holder = executor.submit(() -> {
				lock.lock();
				try {
					locked.countDown();
					assertTrue(release.await(10, TimeUnit.SECONDS));
				} finally {
					lock.unlock();
				}
				return null;
			});
			assertTrue(locked.await(5, TimeUnit.SECONDS));
			final var polled = executor.submit(driver::pollForDirectDispatch);
			try {
				assertNull(polled.get(5, TimeUnit.SECONDS), "a completing event loop leaves the op to the dispatcher");
			} finally {
				release.countDown();
			}
			holder.get(5, TimeUnit.SECONDS);
		}
		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(op));
		assertSame(op, driver.pollForDirectDispatch(), "once the lock is free the op is taken directly");
		assertEquals(OperationLifecycleState.DISPATCHED, driver.operationLifecycle().stateOf(op));
	}

	@Test
	void retriesABusyAdmissionLockBrieflyBeforeItLeavesTheOperation() throws Exception {
		final var undispatched = new UndispatchedDriver(storageConfig(1));
		final var lock = new BusyLock();
		replaceField(undispatched, "dispatchLock", lock);
		replaceField(undispatched, "admissionLock", lock);
		final var driver = startWithPermitHeld(undispatched);
		final var op = plainOp("behind-busy-lock");
		assertTrue(driver.put(op));

		lock.refusals = CoopStorageDriverBase.DIRECT_DISPATCH_LOCK_SPINS + 1;
		assertNull(driver.pollForDirectDispatch(), "a lock that stays busy leaves the op to the dispatcher");
		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(op));

		lock.refusals = CoopStorageDriverBase.DIRECT_DISPATCH_LOCK_SPINS;
		assertSame(op, driver.pollForDirectDispatch(), "a lock that frees within the spins gives the op");
	}

	/**
	 * The queues have a lock of their own, and a completing event loop that waits for it parks. The
	 * generator and other completions use the queues mostly as holders of the admission lock, so a
	 * completion that reads them only as its holder seldom waits.
	 */
	@Test
	void readsTheQueuesOnlyUnderTheAdmissionLock() throws Exception {
		final var undispatched = new UndispatchedDriver(storageConfig(1));
		final var lock = new ReentrantLock();
		final var incoming = new ObservedQueue(lock);
		final var children = new ObservedQueue(lock);
		replaceField(undispatched, "dispatchLock", lock);
		replaceField(undispatched, "admissionLock", lock);
		replaceField(undispatched, "inOpQueue", incoming);
		replaceField(undispatched, "childOpQueue", children);
		final var driver = startWithPermitHeld(undispatched);
		final var op = plainOp("queued");
		assertTrue(driver.put(op));

		incoming.observed = true;
		children.observed = true;
		assertSame(op, driver.pollForDirectDispatch());
		assertNull(driver.pollForDirectDispatch(), "the queue is now empty");
		incoming.observed = false;
		children.observed = false;

		assertEquals(0, incoming.unlockedReads + children.unlockedReads);
	}

	@Test
	void batchPutQueuesUpToTheQueueCapacityInOrder() throws Exception {
		final var driver = startWithPermitHeld(new UndispatchedDriver(storageConfig(1)));
		final var ops = new ArrayList<Operation<DataItem>>();
		for (int i = 0; i < 20; i++) {
			ops.add(plainOp("batch-" + i));
		}

		assertEquals(16, driver.put(ops, 0, ops.size()), "the input queue holds 16");

		for (int i = 0; i < 16; i++) {
			assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(ops.get(i)));
			assertSame(ops.get(i), driver.pollForDirectDispatch(), "queued in the caller's order");
		}
		assertEquals(0, driver.put(ops, 16, 16));
	}

	@Test
	void batchPutKeepsThePreparedPrefixAndReportsAPrepareFailureNext() throws Exception {
		final var failing = plainOp("fails-to-prepare");
		final var driver = startWithPermitHeld(new UndispatchedDriver(storageConfig(1)) {
			@Override
			protected boolean prepare(final Operation<DataItem> op) {
				if (op == failing) {
					throw new IllegalStateException("prepare failed");
				}
				return super.prepare(op);
			}
		});
		final var ops = List.of(plainOp("first"), plainOp("second"), failing, plainOp("after"));

		assertEquals(2, driver.put(ops, 0, ops.size()), "the operations before the failure are queued");
		assertThrows(IllegalStateException.class, () -> driver.put(ops, 2, ops.size()),
						"the failing operation is first in the next call, which reports it");

		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(ops.get(0)));
		assertEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(ops.get(1)));
		assertNotEquals(OperationLifecycleState.DRIVER_QUEUED, driver.operationLifecycle().stateOf(ops.get(3)));
	}

	@Test
	void refusesWhileDispatcherRetainsBacklog() throws Exception {
		final var stealing = new PermitStealingDriver(storageConfig(1));
		driver = stealing;
		final Output<Operation<DataItem>> resultOutput = mock(Output.class);
		when(resultOutput.put(any(Operation.class))).thenReturn(true);
		stealing.operationResultOutput(resultOutput);
		stealing.start();
		final var buffered = plainOp("buffered");
		assertTrue(stealing.put(buffered));
		awaitCondition(() -> stealing.dispatcherBacklog() == 1, "dispatcher should retain the refused op");
		final var queued = plainOp("queued");
		assertTrue(stealing.put(queued));
		awaitCondition(
						() -> stealing.operationLifecycle().snapshot().driverQueued() == 2,
						"second operation should be queued");

		assertNull(stealing.pollForDirectDispatch(), "buffered dispatcher work gets the next permit");

		assertEquals(OperationLifecycleState.DRIVER_QUEUED, stealing.operationLifecycle().stateOf(queued));
		stealing.closeAdmission();
		assertEquals(2, stealing.recoverQueuedOperations().size(), "both identities recovered");
	}
}

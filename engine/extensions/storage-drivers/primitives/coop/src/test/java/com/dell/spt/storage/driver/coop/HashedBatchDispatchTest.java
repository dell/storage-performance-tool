package com.dell.spt.storage.driver.coop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.storage.driver.coop.mock.CoopStorageDriverMock;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * With integrity metadata a batch put hashes each object before it queues it, which for large
 * objects takes seconds or minutes per batch. The dispatch task has to hear of the queued objects
 * meanwhile: it once heard only at the end of the put, so a driver with nothing in flight sent
 * nothing until the whole batch was hashed.
 */
@Timeout(60)
class HashedBatchDispatchTest {

	private static final int BATCH = 8;

	/** How a caller hands a batch to the driver. */
	private enum BatchPut {
		RANGE {
			@Override
			int put(final CoopStorageDriverBase<DataItem, Operation<DataItem>> driver, final List<Operation<DataItem>> ops) {
				return driver.put(ops, 0, ops.size());
			}
		},
		LIST {
			@Override
			int put(final CoopStorageDriverBase<DataItem, Operation<DataItem>> driver, final List<Operation<DataItem>> ops) {
				return driver.put(ops);
			}
		};

		abstract int put(CoopStorageDriverBase<DataItem, Operation<DataItem>> driver, List<Operation<DataItem>> ops);
	}

	/** Keeps the permit of each operation it sends until the test completes the operation. */
	private static final class HoldingDriver extends CoopStorageDriverMock<DataItem, Operation<DataItem>> {
		private final BlockingQueue<Operation<DataItem>> sent = new LinkedBlockingQueue<>();
		private IntConsumer beforeHash = n -> {};
		private int hashed;

		private HoldingDriver(final int concurrency) throws Exception {
			super("hashed-batch", dataInput(), config(concurrency), false, 4);
		}

		@Override
		protected boolean prepare(final Operation<DataItem> op) {
			beforeHash.accept(hashed++);
			return super.prepare(op);
		}

		@Override
		protected boolean submit(final Operation<DataItem> op) {
			if (!concurrencyThrottle.tryAcquire()) {
				return false;
			}
			if (!beginDispatch(op)) {
				concurrencyThrottle.release();
				return false;
			}
			sent.add(op);
			return true;
		}

		private Operation<DataItem> awaitSent() {
			try {
				return sent.poll(5, TimeUnit.SECONDS);
			} catch (final InterruptedException e) {
				throw new AssertionError(e);
			}
		}

		private void complete(final Operation<DataItem> op) {
			op.startRequest();
			op.finishRequest();
			op.startResponse();
			op.finishResponse();
			op.status(Operation.Status.SUCC);
			concurrencyThrottle.release();
			handleCompleted(op);
		}
	}

	/** Its dispatch task never runs, so a wake-up stays set until the test takes it. */
	private static final class UndispatchedDriver extends CoopStorageDriverMock<DataItem, Operation<DataItem>> {
		private final AtomicBoolean signaled;
		private final List<Boolean> wakeUps = new ArrayList<>();
		private final List<Long> queuedBeforePrepare = new ArrayList<>();
		private boolean first;

		private UndispatchedDriver() throws Exception {
			super("hashed-batch-wake-ups", dataInput(), config(1), false, 4);
			final var task = CoopStorageDriverBase.class.getDeclaredField("opDispatchTask");
			task.setAccessible(true);
			final var flag = OperationDispatchTask.class.getDeclaredField("signaled");
			flag.setAccessible(true);
			signaled = (AtomicBoolean) flag.get(task.get(this));
		}

		@Override
		protected void doStart() {}

		@Override
		protected boolean prepare(final Operation<DataItem> op) {
			if (!first) {
				wakeUps.add(signaled.getAndSet(false));
			}
			first = false;
			queuedBeforePrepare.add(scheduledOpCount());
			return super.prepare(op);
		}

		/** Whether the dispatcher was woken after each object of the batch, before the next was prepared. */
		private List<Boolean> wakeUps(final BatchPut batchPut, final List<Operation<DataItem>> ops) {
			wakeUps.clear();
			signaled.set(false);
			first = true;
			assertEquals(ops.size(), batchPut.put(this, ops));
			wakeUps.add(signaled.getAndSet(false));
			return List.copyOf(wakeUps);
		}

		private boolean takePermit() {
			return concurrencyThrottle.tryAcquire();
		}
	}

	private HoldingDriver driver;

	@BeforeAll
	static void loadLoggers() {
		assertNotNull(Loggers.MSG);
	}

	@AfterEach
	void closeDriver() throws Exception {
		if (driver != null) {
			driver.sent.forEach(driver::complete);
			driver.close();
		}
	}

	@SuppressWarnings("unchecked")
	private HoldingDriver start(final int concurrency) throws Exception {
		driver = new HoldingDriver(concurrency);
		final Output<Operation<DataItem>> results = mock(Output.class);
		when(results.put(any(Operation.class))).thenReturn(true);
		driver.operationResultOutput(results);
		driver.start();
		return driver;
	}

	@Test
	void anIdleDriverSendsEachObjectBeforeTheNextIsHashedInARangePut() throws Exception {
		anIdleDriverSendsEachObjectBeforeTheNextIsHashed(BatchPut.RANGE);
	}

	@Test
	void anIdleDriverSendsEachObjectBeforeTheNextIsHashedInAListPut() throws Exception {
		anIdleDriverSendsEachObjectBeforeTheNextIsHashed(BatchPut.LIST);
	}

	private void anIdleDriverSendsEachObjectBeforeTheNextIsHashed(final BatchPut batchPut) throws Exception {
		final var driver = start(BATCH);
		final var ops = ops(OpType.CREATE);
		final var sent = new ArrayList<Operation<DataItem>>();
		driver.beforeHash = n -> {
			if (n > 0) {
				final var op = driver.awaitSent();
				assertNotNull(op, "object " + (n - 1) + " is sent while object " + n + " waits to be hashed");
				sent.add(op);
			}
			assertEquals(n, driver.scheduledOpCount(), "every object queued so far is counted");
		};
		assertEquals(BATCH, batchPut.put(driver, ops));
		sent.add(driver.awaitSent());
		assertEquals(ops, sent);
		assertEquals(BATCH, driver.scheduledOpCount());
		sent.forEach(driver::complete);
	}

	/** Storage faster than the hashing drains the driver in the middle of a batch, too. */
	@Test
	void aDriverDrainedDuringABatchSendsTheNextHashedObjectInARangePut() throws Exception {
		aDriverDrainedDuringABatchSendsTheNextHashedObject(BatchPut.RANGE);
	}

	@Test
	void aDriverDrainedDuringABatchSendsTheNextHashedObjectInAListPut() throws Exception {
		aDriverDrainedDuringABatchSendsTheNextHashedObject(BatchPut.LIST);
	}

	private void aDriverDrainedDuringABatchSendsTheNextHashedObject(final BatchPut batchPut) throws Exception {
		final var driver = start(1);
		final var completed = new AtomicInteger();
		driver.beforeHash = n -> {
			if (n > 0) {
				final var op = driver.awaitSent();
				assertNotNull(op, "object " + (n - 1) + " is sent once hashed");
				driver.complete(op);
				completed.incrementAndGet();
				assertTrue(driver.isIdle(), "nothing is in flight while object " + n + " is hashed");
			}
		};
		assertEquals(BATCH, batchPut.put(driver, ops(OpType.CREATE)));
		assertEquals(BATCH - 1, completed.get());
		driver.complete(driver.awaitSent());
	}

	@Test
	void aHashedObjectWakesTheDispatcherOnlyWhileAPermitIsFreeInARangePut() throws Exception {
		aHashedObjectWakesTheDispatcherOnlyWhileAPermitIsFree(BatchPut.RANGE);
	}

	@Test
	void aHashedObjectWakesTheDispatcherOnlyWhileAPermitIsFreeInAListPut() throws Exception {
		aHashedObjectWakesTheDispatcherOnlyWhileAPermitIsFree(BatchPut.LIST);
	}

	/** With every permit in use the next completion takes the queued object; a wake-up would only cost two switches. */
	private static void aHashedObjectWakesTheDispatcherOnlyWhileAPermitIsFree(final BatchPut batchPut) throws Exception {
		try (var driver = new UndispatchedDriver()) {
			driver.start();
			assertEquals(Collections.nCopies(BATCH, true), driver.wakeUps(batchPut, ops(OpType.CREATE)));
			assertTrue(driver.takePermit());
			final var withoutPermit = new ArrayList<>(Collections.nCopies(BATCH - 1, false));
			withoutPermit.add(true);
			assertEquals(withoutPermit, driver.wakeUps(batchPut, ops(OpType.CREATE)), "the end of a batch always wakes it");
		}
	}

	/**
	 * Only a create is hashed before it is queued; a read batch costs one wake-up, as without integrity
	 * metadata. It is one read longer than a ranged put queues under one lock, to see the end of a run.
	 */
	@Test
	void aBatchOfReadsWakesTheDispatcherOnceAtItsEndInARangePut() throws Exception {
		aBatchOfReadsWakesTheDispatcherOnceAtItsEnd(BatchPut.RANGE);
	}

	@Test
	void aBatchOfReadsWakesTheDispatcherOnceAtItsEndInAListPut() throws Exception {
		aBatchOfReadsWakesTheDispatcherOnceAtItsEnd(BatchPut.LIST);
	}

	private static void aBatchOfReadsWakesTheDispatcherOnceAtItsEnd(final BatchPut batchPut) throws Exception {
		try (var driver = new UndispatchedDriver()) {
			driver.start();
			final var reads = ops(OpType.READ, CoopStorageDriverBase.OPS_QUEUED_PER_LOCK + 1);
			final var onlyAtTheEnd = new ArrayList<>(Collections.nCopies(reads.size() - 1, false));
			onlyAtTheEnd.add(true);
			assertEquals(onlyAtTheEnd, driver.wakeUps(batchPut, reads));
		}
	}

	/** Reads share one hold of the admission lock, as without integrity metadata; a hashed object does not wait for the next. */
	@Test
	void aRangePutQueuesReadsInOneRunAndHashedObjectsOneAtATime() throws Exception {
		try (var driver = new UndispatchedDriver()) {
			driver.start();
			assertEquals(BATCH, driver.put(ops(OpType.READ), 0, BATCH));
			assertEquals(Collections.nCopies(BATCH, 0L), driver.queuedBeforePrepare);
			driver.queuedBeforePrepare.clear();
			assertEquals(BATCH, driver.put(ops(OpType.CREATE), 0, BATCH));
			final var oneAtATime = new ArrayList<Long>();
			for (long queued = BATCH; queued < 2 * BATCH; queued++) {
				oneAtATime.add(queued);
			}
			assertEquals(oneAtATime, driver.queuedBeforePrepare);
		}
	}

	private static DataInput dataInput() throws Exception {
		return DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("64KB"), 4, false, 0.0, true);
	}

	private static List<Operation<DataItem>> ops(final OpType type) {
		return ops(type, BATCH);
	}

	private static List<Operation<DataItem>> ops(final OpType type, final int count) {
		final var ops = new ArrayList<Operation<DataItem>>();
		for (var i = 0; i < count; i++) {
			ops.add(new DataOperationImpl<>(
							0, type, new DataItemImpl("obj-" + i, 0, 1), null, "/bucket", null, List.of(), 0));
		}
		return ops;
	}

	private static Config config(final int concurrency) {
		final var storage = mock(Config.class);
		final var driver = mock(Config.class);
		final var limit = mock(Config.class);
		final var auth = mock(Config.class);
		final var integrity = mock(Config.class);
		final var input = mock(Config.class);
		when(storage.configVal("driver")).thenReturn(driver);
		when(driver.configVal("limit")).thenReturn(limit);
		when(storage.stringVal("namespace")).thenReturn("test-ns");
		when(storage.stringVal("driver-type")).thenReturn("s3");
		when(storage.configVal("auth")).thenReturn(auth);
		when(storage.configVal("integrity")).thenReturn(integrity);
		when(integrity.stringVal("mode")).thenReturn("metadata");
		when(integrity.stringVal("algorithm")).thenReturn("sha256");
		when(integrity.configVal("input")).thenReturn(input);
		when(input.stringVal("provenance")).thenReturn("external");
		when(input.stringVal("expectedProducerId")).thenReturn("");
		when(auth.stringVal("uid")).thenReturn("user");
		when(auth.stringVal("secret")).thenReturn("secret");
		when(storage.intVal("driver-limit-queue-input")).thenReturn(4 * CoopStorageDriverBase.OPS_QUEUED_PER_LOCK);
		when(limit.intVal("concurrency")).thenReturn(concurrency);
		return storage;
	}
}

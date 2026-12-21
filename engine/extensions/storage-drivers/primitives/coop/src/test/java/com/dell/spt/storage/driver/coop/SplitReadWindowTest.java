package com.dell.spt.storage.driver.coop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.CompositeOperation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.partial.data.PartialDataOperationImpl;
import com.dell.spt.base.load.lifecycle.OperationLifecycleState;
import com.dell.spt.storage.driver.coop.mock.CoopStorageDriverMock;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A split read is admitted by the multipart window, as an upload is: it takes an object permit
 * before its initial pass, queues one part window of ranges, and queues its next range as each one
 * ends. It gives its permit back once it has queued its last range and one more of its ranges has
 * ended, not when its last range ends, so the next read's ranges are queued while its own last
 * ranges are in flight. Unless the test says otherwise, the driver is not started: the test crosses
 * dispatch and completes requests itself, in a set order.
 */
@SuppressWarnings("unchecked")
@Timeout(60)
final class SplitReadWindowTest {

	private static final int CONCURRENCY = 4;
	private static final long RANGE_SIZE = 1024;

	private final List<Operation<Item>> results = new ArrayList<>();
	private DataInput dataInput;
	private CoopStorageDriverMock<Item, Operation<Item>> driver;

	@BeforeEach
	void setUp() throws Exception {
		dataInput = DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("64KB"), 4, false, 0.0, true);
	}

	@AfterEach
	void closeDriver() throws Exception {
		if (driver != null) {
			driver.close();
		}
	}

	private static Config config(final int queueLimit) {
		final var cfg = CompositeReadFailureDriverTest.cfg();
		when(cfg.intVal("driver-limit-queue-input")).thenReturn(queueLimit);
		return cfg;
	}

	private void use(final CoopStorageDriverMock<Item, Operation<Item>> newDriver) {
		driver = newDriver;
		final Output<Operation<Item>> out = mock(Output.class);
		when(out.put(any(Operation.class))).thenAnswer(invocation -> {
			synchronized (results) {
				return results.add(invocation.getArgument(0));
			}
		});
		driver.operationResultOutput(out);
	}

	private void useDriver() throws Exception {
		use(new CoopStorageDriverMock<>("split-read-window", dataInput, config(64), false, 1));
	}

	private static Operation<Item> op(final Operation<?> op) {
		return (Operation<Item>) op;
	}

	private CompositeDataOperationImpl<DataItem> composite(final OpType type, final String name, final int ranges) {
		final var item = new DataItemImpl(name, 0, ranges * RANGE_SIZE);
		item.dataInput(dataInput);
		return new CompositeDataOperationImpl<>(0, type, item, null, "/bucket", null, null, 0, RANGE_SIZE);
	}

	private boolean admit(final CompositeDataOperationImpl<DataItem> composite) {
		return base().tryAcquireMpuObjectPermit(op(composite));
	}

	private CoopStorageDriverBase<Item, Operation<Item>> base() {
		return driver;
	}

	private int freePermits() {
		return driver.mpuObjectThrottle.availablePermits();
	}

	/** The composite's initial pass, which sends no request for a read, ends with {@code status}. */
	private List<PartialDataOperationImpl<DataItem>> initialPass(
					final CompositeDataOperationImpl<DataItem> composite, final Operation.Status status) {
		assertTrue(driver.operationLifecycle().driverQueued(op(composite)));
		final var ranges = (List<PartialDataOperationImpl<DataItem>>) (List<?>) composite.subOperations();
		composite.reset();
		assertTrue(driver.claimDispatchOwnership(op(composite)));
		composite.startRequest();
		composite.finishRequest();
		composite.startResponse();
		composite.status(status);
		assertTrue(driver.handleCompleted(op(composite)));
		return ranges;
	}

	/** {@code op} crosses dispatch from the head of the driver's child queue. */
	private void dispatch(final Operation<?> op) throws InterruptedException {
		assertSame(op, driver.childOpQueue.poll(5, TimeUnit.SECONDS));
		assertTrue(driver.claimDispatchOwnership(op(op)), () -> op + " crossed dispatch");
	}

	private void dispatchQueued(final List<PartialDataOperationImpl<DataItem>> ranges, final int from, final int to)
					throws InterruptedException {
		for (var i = from; i < to; i++) {
			dispatch(ranges.get(i));
		}
	}

	private void complete(
					final CompositeDataOperationImpl<DataItem> composite,
					final PartialDataOperationImpl<DataItem> range,
					final Operation.Status status) {
		range.status(status);
		composite.markSubTaskCompleted();
		assertTrue(driver.handleCompleted(op(range)));
	}

	@Test
	void aSplitReadTakesAnObjectPermitAndQueuesOnePartWindow() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "first", 8);
		final var next = composite(OpType.READ, "next", 8);

		assertTrue(admit(read));
		assertEquals(0, freePermits(), "8-range reads at 4 threads: one read in progress");
		assertFalse(admit(next), "the next read waits for the window");

		initialPass(read, Operation.Status.SUCC);

		assertEquals(CONCURRENCY, driver.childOpQueue.size(), () -> "one part window is queued: " + driver.childOpQueue);
	}

	@Test
	void theReadGivesItsPermitBackAtTheFirstEndedRangeAfterItsLastRangeIsQueued() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "early", 8);
		assertTrue(admit(read));
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 4);

		for (var i = 0; i < 4; i++) {
			complete(read, ranges.get(i), Operation.Status.SUCC);
			assertEquals(1, driver.childOpQueue.size(), "each ended range queues the next");
			dispatch(ranges.get(4 + i));
		}
		assertEquals(0, freePermits(), "every range is queued, and none has ended since");

		complete(read, ranges.get(4), Operation.Status.SUCC);

		assertEquals(1, freePermits(), "the read's last ranges are in flight; the next read may start");
		final var next = composite(OpType.READ, "next", 8);
		assertTrue(admit(next));

		for (var i = 5; i < 8; i++) {
			complete(read, ranges.get(i), Operation.Status.SUCC);
		}
		dispatch(read);
		read.status(Operation.Status.SUCC);
		assertTrue(driver.handleCompleted(op(read)));

		assertEquals(OperationLifecycleState.TERMINAL, driver.operationLifecycle().stateOf(op(read)));
		assertEquals(0, freePermits(), "the read gave its permit back once; the next read holds it");
	}

	@Test
	void aReadNoLargerThanItsWindowGivesItsPermitBackAtItsFirstEndedRange() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "small", 3);
		assertTrue(admit(read));
		assertEquals(1, freePermits(), "3-range reads at 4 threads: two reads in progress");
		final var ranges = initialPass(read, Operation.Status.SUCC);
		assertEquals(3, driver.childOpQueue.size());
		dispatchQueued(ranges, 0, 3);

		complete(read, ranges.get(0), Operation.Status.SUCC);

		assertEquals(2, freePermits());
	}

	@Test
	void aRangeOutOfRetriesAlsoGivesThePermitBack() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "failing", 3);
		assertTrue(admit(read));
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 3);
		for (var retry = 0; retry < CoopStorageDriverBase.MAX_PART_RETRIES; retry++) {
			complete(read, ranges.get(0), Operation.Status.FAIL_IO);
			assertEquals(1, freePermits(), "a range that is retried is queued again and keeps the permit");
			dispatch(ranges.get(0));
		}

		complete(read, ranges.get(0), Operation.Status.FAIL_IO);

		assertEquals(2, freePermits());
	}

	@Test
	void aFailedInitialPassGivesThePermitBack() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "refused", 8);
		assertTrue(admit(read));

		initialPass(read, Operation.Status.FAIL_IO);

		assertEquals(1, freePermits());
		assertTrue(driver.childOpQueue.isEmpty(), () -> "queued: " + driver.childOpQueue);
	}

	@Test
	void aReadThatTookNoPermitGivesNoneBack() throws Exception {
		useDriver();
		final var holder = composite(OpType.READ, "holder", 8);
		assertTrue(admit(holder));
		final var read = composite(OpType.READ, "unadmitted", 8);
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 4);

		for (var i = 0; i < 8; i++) {
			complete(read, ranges.get(i), Operation.Status.SUCC);
			if (i < 4) {
				dispatch(ranges.get(4 + i));
			}
		}

		assertEquals(0, freePermits(), "only the holder's permit is taken, and it is not given back");
	}

	@Test
	void theStopGivesBackThePermitOfAReadItLeavesUnresolvedOnce() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "stopped", 8);
		assertTrue(admit(read));
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 2);
		driver.closeAdmission();

		assertEquals(List.of(ranges.get(2), ranges.get(3)), driver.recoverQueuedOperations());

		assertEquals(OperationLifecycleState.UNRESOLVED, driver.operationLifecycle().stateOf(op(read)));
		assertEquals(1, freePermits());
		complete(read, ranges.get(0), Operation.Status.SUCC);
		complete(read, ranges.get(1), Operation.Status.SUCC);
		assertEquals(1, freePermits(), "the permit came back once");
	}

	@Test
	void anUploadKeepsItsPermitUntilItEnds() throws Exception {
		useDriver();
		final var upload = composite(OpType.CREATE, "upload", 8);
		assertTrue(admit(upload));
		upload.put("uploadId", "upload-1");
		final var parts = initialPass(upload, Operation.Status.SUCC);
		dispatchQueued(parts, 0, 4);
		for (var i = 0; i < 4; i++) {
			complete(upload, parts.get(i), Operation.Status.SUCC);
			dispatch(parts.get(4 + i));
		}
		for (var i = 4; i < 8; i++) {
			complete(upload, parts.get(i), Operation.Status.SUCC);
		}
		assertEquals(0, freePermits(), "every part has ended, and the completion is still to be sent");

		dispatch(upload);
		upload.status(Operation.Status.SUCC);
		assertTrue(driver.handleCompleted(op(upload)));

		assertEquals(1, freePermits());
	}

	@Test
	void aReadFinalizationIsNotAdmittedAgain() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "final", 3);
		read.subOperations();
		for (var i = 0; i < 3; i++) {
			read.markSubTaskCompleted();
		}

		assertFalse(base().isMpuInit(op(read)), "a read whose ranges have ended is at its finalization");
	}

	/**
	 * The stall of split-read-child-queue-size 01: a small input queue, which also sizes the child
	 * queue, and a dispatch batch that takes many split reads at once. Each read used to queue all its
	 * ranges at once, overflowing the child queue into deferred enqueues that could time out. With the
	 * window, every read ends, the child queue stays within about one part window, and no enqueue is
	 * deferred.
	 */
	@Test
	void manySplitReadsThroughASmallQueueAllEndWithinTheWindow() throws Exception {
		final var reads = 24;
		final var rangesPerRead = 32;
		final var queueLimit = 16;
		final var maxQueued = new AtomicInteger();
		final var deferredEnqueues = new AtomicInteger();
		final var ended = new CountDownLatch(reads);
		final var windowed = new CoopStorageDriverMock<Item, Operation<Item>>(
						"split-read-window-e2e", dataInput, config(queueLimit), false, queueLimit) {
			@Override
			protected boolean submit(final Operation<Item> op) {
				maxQueued.accumulateAndGet(childOpQueue.size(), Math::max);
				return super.submit(op);
			}

			@Override
			protected void executeChildEnqueue(final Runnable task) {
				deferredEnqueues.incrementAndGet();
				super.executeChildEnqueue(task);
			}

			/** Ends a read on its last range's thread, as the {@code s3} and {@code s3-aws} drivers do. */
			@Override
			protected boolean finishCompositeRead(final Operation<Item> read) {
				final String rangeFailure = ((CompositeOperation<?>) read).get("mpuFailure");
				read.status(rangeFailure == null ? Operation.Status.SUCC : Operation.Status.valueOf(rangeFailure));
				read.finishResponse();
				handleCompleted(read);
				return true;
			}
		};
		driver = windowed;
		final List<Operation.Status> endStatuses = new ArrayList<>();
		final Output<Operation<Item>> out = mock(Output.class);
		when(out.put(any(Operation.class))).thenAnswer(invocation -> {
			final Operation<?> result = invocation.getArgument(0);
			if (result instanceof CompositeOperation<?> composite && composite.allSubOperationsDone()) {
				synchronized (endStatuses) {
					endStatuses.add(result.status());
				}
				ended.countDown();
			}
			return true;
		});
		driver.operationResultOutput(out);
		driver.start();

		for (var i = 0; i < reads; i++) {
			final var read = op(composite(OpType.READ, "read-" + i, rangesPerRead));
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
			while (!driver.put(read)) {
				assertTrue(System.nanoTime() < deadline, "the input queue drains");
				Thread.onSpinWait();
			}
		}

		assertTrue(ended.await(30, TimeUnit.SECONDS), () -> ended.getCount() + " reads did not end; "
						+ deferredEnqueues.get() + " enqueues deferred, " + driver.operationLifecycle().snapshot());
		synchronized (endStatuses) {
			assertEquals(List.of(Operation.Status.SUCC), endStatuses.stream().distinct().toList(), endStatuses::toString);
		}
		assertEquals(0, deferredEnqueues.get(), "no range waited for room in the child queue");
		assertTrue(maxQueued.get() <= 2 * CONCURRENCY, () -> "child queue reached " + maxQueued.get());
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (freePermits() != 1 && System.nanoTime() < deadline) {
			TimeUnit.MILLISECONDS.sleep(10);
		}
		assertEquals(1, freePermits(), "every permit came back");
	}
}

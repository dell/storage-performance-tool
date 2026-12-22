package com.dell.spt.storage.driver.coop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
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
 * A split read is admitted by a window before its initial pass. Each read's part window is its
 * range count, at most {@code --threads}; it queues that many ranges at once and its next range as
 * each one ends. With no multipart object limit, a read holds as many range slots as its window, and
 * reads are admitted while fewer than {@code --threads} slots are held. A read gives its place back
 * once it has queued its last range and one more of its ranges has ended, not when its last range
 * ends, so the next read's ranges are queued while its own last ranges are in flight. Unless the test
 * says otherwise, the driver is not started: the test crosses dispatch and completes requests itself,
 * in a set order.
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

	/** The range slots admitted split reads hold. */
	private int heldSlots() {
		return base().readRangeSlots.get();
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

	/** A read no larger than its window, admitted and passed: its first ended range frees its place. */
	private void runUntilPlaceFreed(final CompositeDataOperationImpl<DataItem> read) throws InterruptedException {
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, ranges.size());
		complete(read, ranges.get(0), Operation.Status.SUCC);
	}

	@Test
	void aSplitReadHoldsOneSlotPerRangeOfItsWindowAndQueuesItsWindow() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "first", 8);
		final var next = composite(OpType.READ, "next", 8);

		assertTrue(admit(read));
		assertEquals(CONCURRENCY, heldSlots(), "an 8-range read at 4 threads has a window of 4");
		assertFalse(admit(next), "the next read waits for a free slot");

		initialPass(read, Operation.Status.SUCC);

		assertEquals(CONCURRENCY, driver.childOpQueue.size(), () -> "one part window is queued: " + driver.childOpQueue);
	}

	@Test
	void theReadGivesItsPlaceBackAtTheFirstEndedRangeAfterItsLastRangeIsQueued() throws Exception {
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
		assertEquals(CONCURRENCY, heldSlots(), "every range is queued, and none has ended since");

		complete(read, ranges.get(4), Operation.Status.SUCC);

		assertEquals(0, heldSlots(), "the read's last ranges are in flight; the next read may start");
		final var next = composite(OpType.READ, "next", 8);
		assertTrue(admit(next));

		for (var i = 5; i < 8; i++) {
			complete(read, ranges.get(i), Operation.Status.SUCC);
		}
		dispatch(read);
		read.status(Operation.Status.SUCC);
		assertTrue(driver.handleCompleted(op(read)));

		assertEquals(OperationLifecycleState.TERMINAL, driver.operationLifecycle().stateOf(op(read)));
		assertEquals(CONCURRENCY, heldSlots(), "the read gave its place back once; the next read holds its slots");
	}

	@Test
	void aReadNoLargerThanItsWindowGivesItsPlaceBackAtItsFirstEndedRange() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "small", 3);
		assertTrue(admit(read));
		assertEquals(3, heldSlots());
		final var ranges = initialPass(read, Operation.Status.SUCC);
		assertEquals(3, driver.childOpQueue.size());
		dispatchQueued(ranges, 0, 3);

		complete(read, ranges.get(0), Operation.Status.SUCC);

		assertEquals(0, heldSlots());
	}

	@Test
	void readsAreAdmittedWhileFewerSlotsThanThreadsAreHeld() throws Exception {
		useDriver();
		final var first = composite(OpType.READ, "first", 3);
		final var second = composite(OpType.READ, "second", 3);

		assertTrue(admit(first));
		assertTrue(admit(second), "3 of 4 slots held: the next read is admitted, with its whole window");
		assertEquals(6, heldSlots());
		assertFalse(admit(composite(OpType.READ, "third", 3)));
	}

	/** Split-read-window review, Finding 2: the first read sized the window of every read after it. */
	@Test
	void aLargeReadDoesNotSizeTheWindowOfTheSmallReadsAfterIt() throws Exception {
		useDriver();
		final var large = composite(OpType.READ, "large", 4);
		assertTrue(admit(large));
		runUntilPlaceFreed(large);

		final var small1 = composite(OpType.READ, "small-1", 2);
		final var small2 = composite(OpType.READ, "small-2", 2);
		assertTrue(admit(small1));
		assertTrue(admit(small2), "two 2-range reads fill the 4 threads");
		assertFalse(admit(composite(OpType.READ, "small-3", 2)));
		initialPass(small1, Operation.Status.SUCC);
		initialPass(small2, Operation.Status.SUCC);
		assertEquals(4, driver.childOpQueue.size(), () -> "both small reads' ranges are queued: " + driver.childOpQueue);
	}

	@Test
	void aSmallReadDoesNotShrinkTheWindowOfALargeReadAfterIt() throws Exception {
		useDriver();
		assertTrue(admit(composite(OpType.READ, "small", 1)));
		final var large = composite(OpType.READ, "large", 8);
		assertTrue(admit(large));

		initialPass(large, Operation.Status.SUCC);

		assertEquals(CONCURRENCY, driver.childOpQueue.size(), "the large read queues its own window of 4");
	}

	@Test
	void aConfiguredObjectLimitAdmitsReadsByObject() throws Exception {
		final var cfg = config(64);
		when(cfg.intVal("driver-limit-multipart-objects")).thenReturn(2);
		use(new CoopStorageDriverMock<>("split-read-window", dataInput, cfg, false, 1));
		final var read = composite(OpType.READ, "first", 8);

		assertTrue(admit(read));
		assertTrue(admit(composite(OpType.READ, "second", 8)));
		assertFalse(admit(composite(OpType.READ, "third", 8)), "two objects at a time");
		assertEquals(0, heldSlots(), "no range slots with an object limit");
		final var ranges = initialPass(read, Operation.Status.SUCC);
		assertEquals(2, driver.childOpQueue.size(), "4 threads over 2 objects: a window of 2");
		dispatchQueued(ranges, 0, 2);
		for (var i = 0; i < 6; i++) {
			complete(read, ranges.get(i), Operation.Status.SUCC);
			dispatch(ranges.get(2 + i));
		}
		assertEquals(0, driver.mpuObjectThrottle.availablePermits());

		complete(read, ranges.get(6), Operation.Status.SUCC);

		assertEquals(1, driver.mpuObjectThrottle.availablePermits(), "the read gave its object permit back");
	}

	@Test
	void unlimitedConcurrencySetsNoReadWindow() throws Exception {
		final var cfg = config(64);
		when(cfg.configVal("driver").configVal("limit").intVal("concurrency")).thenReturn(0);
		use(new CoopStorageDriverMock<>("split-read-window", dataInput, cfg, false, 1));
		final var read = composite(OpType.READ, "unbounded", 8);

		assertTrue(admit(read));
		for (var i = 0; i < 8; i++) {
			assertTrue(admit(composite(OpType.READ, "more-" + i, 8)));
		}
		initialPass(read, Operation.Status.SUCC);

		assertEquals(0, heldSlots());
		assertEquals(8, driver.childOpQueue.size(), "every range is queued at once, as before the window");
	}

	/** Split-read-window re-review (Fable), Nit 5: past the dispatch deadline the read cannot go on. */
	@Test
	void aReadRefusedItsClaimPastTheDispatchDeadlineGivesThePlaceBack() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "late", 8);
		assertTrue(admit(read));
		assertTrue(driver.operationLifecycle().driverQueued(op(read)));
		read.reset();
		assertTrue(driver.claimDispatchOwnership(op(read)));
		driver.operationLifecycle().enforceDispatchDeadline(System.nanoTime() - 1);

		read.status(Operation.Status.SUCC);
		driver.handleCompleted(op(read));

		assertTrue(driver.childOpQueue.isEmpty(), () -> "queued: " + driver.childOpQueue);
		assertEquals(0, heldSlots());
	}

	/** Split-read-window re-review, Finding 1: a read left waiting held all its ranges in the deferred queue. */
	@Test
	void aReadLeftWaitingBuildsNoRanges() throws Exception {
		useDriver();
		assertTrue(admit(composite(OpType.READ, "holder", 8)));
		final CompositeOperation<Item> waiting = mock(CompositeOperation.class);
		when(waiting.type()).thenReturn(OpType.READ);

		assertFalse(base().tryAcquireMpuObjectPermit(op(waiting)));

		verify(waiting, never()).subOperations();
	}

	@Test
	void aReadLeftWaitingForAnObjectPermitBuildsNoRanges() throws Exception {
		final var cfg = config(64);
		when(cfg.intVal("driver-limit-multipart-objects")).thenReturn(1);
		use(new CoopStorageDriverMock<>("split-read-window", dataInput, cfg, false, 1));
		assertTrue(admit(composite(OpType.READ, "holder", 8)));
		final CompositeOperation<Item> waiting = mock(CompositeOperation.class);
		when(waiting.type()).thenReturn(OpType.READ);

		assertFalse(base().tryAcquireMpuObjectPermit(op(waiting)));

		verify(waiting, never()).subOperations();
	}

	/** Re-review round 2 (Neon Low 1, Fable Nit 1): a read whose ranges fail to build kept its object permit. */
	@Test
	void aReadWhoseRangesFailToBuildTakesNoObjectPermit() throws Exception {
		final var cfg = config(64);
		when(cfg.intVal("driver-limit-multipart-objects")).thenReturn(1);
		use(new CoopStorageDriverMock<>("split-read-window", dataInput, cfg, false, 1));
		final CompositeOperation<Item> failing = mock(CompositeOperation.class);
		when(failing.type()).thenReturn(OpType.READ);
		when(failing.subOperations()).thenThrow(new IllegalStateException("ranges"));

		assertThrows(IllegalStateException.class, () -> base().tryAcquireMpuObjectPermit(op(failing)));

		assertEquals(1, driver.mpuObjectThrottle.availablePermits());
		assertTrue(admit(composite(OpType.READ, "next", 8)), "the next read is admitted");
	}

	/** Split-read-window re-review, Finding 2: a read with no window took the window an upload derived. */
	@Test
	void aReadWithNoWindowIgnoresTheUploadWindow() throws Exception {
		final var cfg = config(64);
		when(cfg.configVal("driver").configVal("limit").intVal("concurrency")).thenReturn(0);
		use(new CoopStorageDriverMock<>("split-read-window", dataInput, cfg, false, 1));
		assertTrue(admit(composite(OpType.CREATE, "upload", 2)));
		final var read = composite(OpType.READ, "unbounded", 8);
		assertTrue(admit(read));

		initialPass(read, Operation.Status.SUCC);

		assertEquals(8, driver.childOpQueue.size(), "not the upload's 2-part window");
	}

	@Test
	void readsAndUploadsKeepSeparateWindows() throws Exception {
		useDriver();
		assertTrue(admit(composite(OpType.READ, "read", 8)));

		assertTrue(admit(composite(OpType.CREATE, "upload", 8)), "a read holds no upload permit");
		assertFalse(admit(composite(OpType.CREATE, "upload-2", 8)), "the first upload sizes the upload window: 1 object");
		assertEquals(CONCURRENCY, heldSlots(), "an upload takes no range slots");
		assertFalse(admit(composite(OpType.READ, "read-2", 8)));
	}

	@Test
	void aRangeOutOfRetriesAlsoGivesThePlaceBack() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "failing", 3);
		assertTrue(admit(read));
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 3);
		for (var retry = 0; retry < CoopStorageDriverBase.MAX_PART_RETRIES; retry++) {
			complete(read, ranges.get(0), Operation.Status.FAIL_IO);
			assertEquals(3, heldSlots(), "a range that is retried is queued again and keeps the place");
			dispatch(ranges.get(0));
		}

		complete(read, ranges.get(0), Operation.Status.FAIL_IO);

		assertEquals(0, heldSlots());
	}

	@Test
	void aFailedInitialPassGivesThePlaceBack() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "refused", 8);
		assertTrue(admit(read));

		initialPass(read, Operation.Status.FAIL_IO);

		assertEquals(0, heldSlots());
		assertTrue(driver.childOpQueue.isEmpty(), () -> "queued: " + driver.childOpQueue);
	}

	@Test
	void aReadThatTookNoPlaceGivesNoneBack() throws Exception {
		useDriver();
		assertTrue(admit(composite(OpType.READ, "holder", 8)));
		final var read = composite(OpType.READ, "unadmitted", 8);
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 8);

		for (var i = 0; i < 8; i++) {
			complete(read, ranges.get(i), Operation.Status.SUCC);
		}

		assertEquals(CONCURRENCY, heldSlots(), "only the holder's slots are taken, and they are not given back");
	}

	@Test
	void theStopGivesBackThePlaceOfAReadItLeavesUnresolvedOnce() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "stopped", 8);
		assertTrue(admit(read));
		final var ranges = initialPass(read, Operation.Status.SUCC);
		dispatchQueued(ranges, 0, 2);
		driver.closeAdmission();

		assertEquals(List.of(ranges.get(2), ranges.get(3)), driver.recoverQueuedOperations());

		assertEquals(OperationLifecycleState.UNRESOLVED, driver.operationLifecycle().stateOf(op(read)));
		assertEquals(0, heldSlots());
		complete(read, ranges.get(0), Operation.Status.SUCC);
		complete(read, ranges.get(1), Operation.Status.SUCC);
		assertEquals(0, heldSlots(), "the place came back once");
	}

	/** Split-read-window review, Finding 1: the stop takes back every queued range before any is sent. */
	@Test
	void theStopGivesBackThePlaceOfAReadWithNoRangeSent() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "unsent", 8);
		assertTrue(admit(read));
		final var ranges = initialPass(read, Operation.Status.SUCC);
		driver.closeAdmission();

		assertEquals(ranges.subList(0, 4), driver.recoverQueuedOperations());

		assertEquals(OperationLifecycleState.UNATTEMPTED, driver.operationLifecycle().stateOf(op(read)));
		assertEquals(0, heldSlots());
	}

	/** Split-read-window review, Finding 1: an admitted read the stop takes back before its initial pass. */
	@Test
	void theStopGivesBackThePlaceOfAReadBeforeItsInitialPass() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "admitted", 8);
		assertTrue(admit(read));
		assertTrue(driver.operationLifecycle().driverQueued(op(read)));
		driver.closeAdmission();

		assertEquals(List.of(op(read)), driver.recoverQueuedOperations());

		assertEquals(0, heldSlots());
	}

	/** Split-read-window review, Finding 1: a worker refuses a read's initial pass after the stop. */
	@Test
	void aRefusedInitialPassGivesThePlaceBack() throws Exception {
		useDriver();
		final var read = composite(OpType.READ, "refused", 8);
		assertTrue(admit(read));
		assertTrue(driver.operationLifecycle().driverQueued(op(read)));
		driver.closeAdmission();

		driver.settleRefusedDispatch(op(read));
		driver.settleRefusedDispatch(op(read));

		assertEquals(0, heldSlots(), "given back once");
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
		assertEquals(0, driver.mpuObjectThrottle.availablePermits(), "every part has ended, and the completion is still to be sent");

		dispatch(upload);
		upload.status(Operation.Status.SUCC);
		assertTrue(driver.handleCompleted(op(upload)));

		assertEquals(1, driver.mpuObjectThrottle.availablePermits());
		assertEquals(0, heldSlots(), "an upload takes no range slots");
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
		while (heldSlots() != 0 && System.nanoTime() < deadline) {
			TimeUnit.MILLISECONDS.sleep(10);
		}
		assertEquals(0, heldSlots(), "every slot came back");
	}
}

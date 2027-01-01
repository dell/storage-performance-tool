package com.dell.spt.base.load.generator;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.DataItemFactoryImpl;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.io.StorageItemInput;
import com.dell.spt.base.item.io.TerminalItemInputException;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.OperationAssembler;
import com.dell.spt.base.item.op.OperationAssemblyResult;
import com.dell.spt.base.item.op.OperationAssemblyStopReason;
import com.dell.spt.base.item.op.OperationsBuilder;
import com.dell.spt.base.item.op.OperationsBuilderImpl;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.load.lifecycle.OperationLifecycleState;
import com.dell.spt.base.load.lifecycle.OperationLifecycleTracker;
import com.dell.spt.base.storage.Credential;
import com.dell.spt.base.storage.driver.ListOptions;
import com.dell.spt.base.storage.driver.StorageDriver;
import com.github.akurilov.commons.concurrent.throttle.Throttle;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.file.FileInput;
import com.github.akurilov.commons.io.Output;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Characterization tests for the recycle-poll path in {@link LoadGeneratorImpl#doWork()}.
 * <p>
 * These tests document the current behavior of the spin-wait, yield, and output
 * logic in the shared recycle-queue branch.
 */
@SuppressWarnings("unchecked")
class LoadGeneratorImplRecycleTest {

	private static final int BATCH_SIZE = 4;

	private Input<DataItem> itemInput;
	private OperationsBuilder<DataItem, DataOperation<DataItem>> opsBuilder;
	private CollectingOutput<DataOperation<DataItem>> output;
	private LoadGeneratorImpl<DataItem, DataOperation<DataItem>> generator;

	@BeforeEach
	void setUp() throws Exception {
		// Default mock: get(List,int) returns 0 and doesn't populate the list,
		// so items stays empty and itemInputFinishFlag is set on first doWork().
		itemInput = mock(Input.class);
		when(itemInput.toString()).thenReturn("EmptyInput");

		opsBuilder = mock(OperationsBuilder.class);
		when(opsBuilder.opType()).thenReturn(OpType.READ);
		when(opsBuilder.originIndex()).thenReturn(0);

		output = new CollectingOutput<>();

		generator = new LoadGeneratorImpl<>(
						itemInput,
						opsBuilder,
						List.of(),
						output,
						BATCH_SIZE,
						0, // countLimit -> Long.MAX_VALUE
						1000, // recycleQueueCapacity
						true, // recycleFlag
						false); // shuffleFlag
	}

	@AfterEach
	void tearDown() {
		generator.close();
	}

	@Test
	void aReadCompletionCanPublishWhileTheUnusedTailIsRecovered() throws Exception {
		final var tracker = spy(new OperationLifecycleTracker<DataOperation<DataItem>>());
		final FileInput<DataItem> file = mock(FileInput.class);
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, BATCH_SIZE, 0, 2, true, false)) {
			reads.operationLifecycle(tracker);
			final var first = newOp("first");
			final var last = newOp("last");
			for (final var op : List.of(first, last)) {
				op.status(Operation.Status.SUCC);
				assertTrue(tracker.dispatched(op));
				assertTrue(tracker.completionStarted(op));
			}
			final var unused = (DataOperation<DataItem>) first.result();
			reads.recycle(unused);
			assertTrue(tracker.terminal(first));
			reads.closeAdmission();
			final var recovering = new CountDownLatch(1);
			final var proceed = new CountDownLatch(1);
			doAnswer(call -> {
				recovering.countDown();
				assertTrue(proceed.await(10, TimeUnit.SECONDS));
				return call.callRealMethod();
			}).when(tracker).unattempted(same(unused));

			try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
				final var recovery = executor.submit(reads::recoverBufferedOperations);
				try {
					assertTrue(recovering.await(5, TimeUnit.SECONDS));
					assertTrue(executor.submit(() -> {
						reads.recycle((DataOperation<DataItem>) last.result());
						return tracker.terminal(last);
					}).get(5, TimeUnit.SECONDS));
				} finally {
					proceed.countDown();
				}
				assertEquals(List.of(unused), recovery.get(5, TimeUnit.SECONDS));
			}
			assertTrue(tracker.counters().reconciled());
			assertEquals(2, tracker.counters().accepted());
			assertEquals(1, tracker.counters().unattempted());
		}
	}

	@Test
	void fileReadWithoutTrackingStillRecoversEachUnusedResultOnce() throws Exception {
		final FileInput<DataItem> file = mock(FileInput.class);
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, BATCH_SIZE, 0, 2, true, false)) {
			reads.operationLifecycle(OperationLifecycleTracker.disabled());
			final var original = newOp("unused");
			original.status(Operation.Status.SUCC);
			final var result = (DataOperation<DataItem>) original.result();
			reads.recycle(result);
			reads.closeAdmission();
			assertEquals(List.of(result), reads.recoverBufferedOperations());
			assertTrue(reads.recoverBufferedOperations().isEmpty());
			assertTrue(reads.isNothingToRecycle());
		}
	}

	@Test
	void fileReadDefersNextAdmissionAndRecoversTheUnusedTailOnce() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final FileInput<DataItem> file = mock(FileInput.class);
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, BATCH_SIZE, 2, 2, true, false)) {
			reads.operationLifecycle(tracker);
			final var results = new ArrayList<DataOperation<DataItem>>();
			for (int i = 0; i < 12; i++) {
				final var original = newOp("read-" + i);
				assertTrue(tracker.dispatched(original));
				original.status(Operation.Status.SUCC);
				assertTrue(tracker.completionStarted(original));
				final var result = (DataOperation<DataItem>) original.result();
				reads.recycle(result);
				assertTrue(tracker.terminal(original));
				assertNotSame(original.lifecycle(), result.lifecycle());
				results.add(result);
			}
			assertFalse(reads.isNothingToRecycle());
			assertFalse(tracker.hasOutstandingOperations(), "idle read results should not grow the admission registries");
			reads.doWork(); // EOF
			reads.doWork(); // count permits only two
			assertEquals(2, output.received.size());
			for (int i = 0; i < 2; i++) {
				assertSame(results.get(i), output.received.get(i));
				assertEquals(OperationLifecycleState.GENERATOR_BUFFERED, results.get(i).lifecycle().state());
				assertTrue(tracker.driverQueued(results.get(i)));
			}
			reads.closeAdmission();
			final var recovered = reads.recoverBufferedOperations();
			assertEquals(10, recovered.size());
			for (int i = 2; i < results.size(); i++) {
				assertSame(results.get(i), recovered.get(i - 2));
				assertEquals(OperationLifecycleState.UNATTEMPTED, results.get(i).lifecycle().state());
			}
			assertTrue(reads.recoverBufferedOperations().isEmpty());
			assertTrue(reads.isNothingToRecycle());
			assertEquals(10, tracker.snapshot().unattempted());
			assertEquals(2, tracker.snapshot().driverQueued());
			assertEquals(24, tracker.counters().selected());
		}
	}

	@Test
	void fileReadTakesMoreRecycledReadsThanOneLockHoldInOrder() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final FileInput<DataItem> file = mock(FileInput.class);
		final int count = 2 * LoadGeneratorImpl.RECYCLED_READS_PER_LOCK + 5;
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, 4 * count, 0, 4 * count, true, false)) {
			reads.operationLifecycle(tracker);
			final var results = new ArrayList<DataOperation<DataItem>>();
			for (int i = 0; i < count; i++) {
				final var original = newOp("read-" + i);
				assertTrue(tracker.dispatched(original));
				original.status(Operation.Status.SUCC);
				assertTrue(tracker.completionStarted(original));
				final var result = (DataOperation<DataItem>) original.result();
				reads.recycle(result);
				assertTrue(tracker.terminal(original));
				results.add(result);
			}
			reads.doWork(); // EOF
			reads.doWork();
			assertEquals(results, output.received, "every recycled read, in recycle order, over several lock holds");
			for (final var result : results) {
				assertEquals(OperationLifecycleState.GENERATOR_BUFFERED, result.lifecycle().state());
			}
			assertTrue(reads.isNothingToRecycle());
		}
	}

	/** Completing event loops recycle at the same time: one inside recycle() must not hold up another. */
	@Test
	void aRecyclerDoesNotWaitForAnotherRecycler() throws Exception {
		final var tracker = spy(new OperationLifecycleTracker<DataOperation<DataItem>>());
		final FileInput<DataItem> file = mock(FileInput.class);
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, BATCH_SIZE, 0, 10, true, false)) {
			reads.operationLifecycle(tracker);
			final var slow = newOp("slow");
			final var inside = new CountDownLatch(1);
			final var release = new CountDownLatch(1);
			doAnswer(call -> {
				inside.countDown();
				assertTrue(release.await(10, TimeUnit.SECONDS));
				return call.callRealMethod();
			}).when(tracker).generatorBuffered(same(slow));
			try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
				final var first = executor.submit(() -> reads.recycle(slow));
				try {
					assertTrue(inside.await(5, TimeUnit.SECONDS));
					executor.submit(() -> reads.recycle(newOp("fast"))).get(5, TimeUnit.SECONDS);
				} finally {
					release.countDown();
				}
				first.get(5, TimeUnit.SECONDS);
			}
		}
	}

	/** One hold per read left the generator, the only thread feeding the driver, parked behind the event loops. */
	@Test
	void fileReadTakesTheAdmissionLockOncePerRunOfRecycledReads() throws Exception {
		final FileInput<DataItem> file = mock(FileInput.class);
		final int runs = 3;
		final int count = runs * LoadGeneratorImpl.RECYCLED_READS_PER_LOCK;
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, count, 0, count, true, false)) {
			reads.operationLifecycle(OperationLifecycleTracker.disabled());
			reads.doWork(); // EOF
			for (int i = 0; i < count; i++) {
				reads.recycle(newOp("read-" + i));
			}
			final var holds = new AtomicInteger();
			for (final var name : List.of("recycleLock", "admissionLock")) {
				final var field = LoadGeneratorImpl.class.getDeclaredField(name);
				field.setAccessible(true);
				final var lock = spy((Lock) field.get(reads));
				doAnswer(call -> {
					holds.incrementAndGet();
					return call.callRealMethod();
				}).when(lock).lock();
				field.set(reads, lock);
			}
			reads.doWork();
			assertEquals(count, output.received.size());
			assertEquals(runs + 1, holds.get(), "one hold per run, and one for the admission check before the output");
		}
	}

	@Test
	void concurrentReadRecyclersLoseAndRepeatNothing() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final FileInput<DataItem> file = mock(FileInput.class);
		final int threads = 8;
		final int perThread = 500;
		// doWork() runs on this thread only, so the collecting output needs no synchronization
		final var received = output.received;
		try (var reads = new LoadGeneratorImpl<>(file, opsBuilder, List.of(), output, 256, 0, threads * perThread, true, false)) {
			reads.operationLifecycle(tracker);
			reads.doWork(); // EOF
			final var results = new CopyOnWriteArrayList<DataOperation<DataItem>>();
			final var start = new CountDownLatch(1);
			try (var executor = java.util.concurrent.Executors.newFixedThreadPool(threads)) {
				final var recyclers = new ArrayList<java.util.concurrent.Future<?>>();
				for (int t = 0; t < threads; t++) {
					final int thread = t;
					recyclers.add(executor.submit(() -> {
						start.await();
						for (int i = 0; i < perThread; i++) {
							final var original = newOp("read-" + thread + "-" + i);
							assertTrue(tracker.dispatched(original));
							original.status(Operation.Status.SUCC);
							assertTrue(tracker.completionStarted(original));
							final var result = (DataOperation<DataItem>) original.result();
							results.add(result);
							reads.recycle(result);
						}
						return null;
					}));
				}
				start.countDown();
				final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
				while (received.size() < threads * perThread && System.nanoTime() < deadline) {
					reads.doWork();
				}
				for (final var recycler : recyclers) {
					recycler.get(5, TimeUnit.SECONDS);
				}
			}
			assertEquals(threads * perThread, received.size());
			final var unique = java.util.Collections.newSetFromMap(
							new java.util.IdentityHashMap<DataOperation<DataItem>, Boolean>());
			unique.addAll(received);
			assertEquals(threads * perThread, unique.size(), "no recycled read is sent twice");
			assertTrue(unique.containsAll(results), "every recycled read is sent");
			assertTrue(reads.isNothingToRecycle());
		}
	}

	/**
	 * Exhaust item input, then recycle one op, then call doWork() again.
	 * The recycled op should appear in the output via the single-op path.
	 */
	@Test
	void recycleEnqueueThenDoWorkOutputsOp() throws Exception {
		// First doWork: exhausts item input, sets itemInputFinishFlag
		generator.doWork();
		assertTrue(generator.isItemInputFinished());
		assertEquals(0, output.received.size());

		// Recycle one op
		final DataOperation<DataItem> op = newOp("item-1");
		generator.recycle(op);
		assertFalse(generator.isNothingToRecycle());

		// Second doWork: enters recycle branch, picks up op, outputs it
		generator.doWork();
		assertEquals(1, output.received.size());
		assertSame(op, output.received.get(0));
		assertTrue(generator.isNothingToRecycle());
		assertEquals(1, generator.generatedOpCount());
	}

	/**
	 * A throttle such as java-commons' {@code RateThrottle} returns the schedule deficit (a negative
	 * count) once the quota is exhausted instead of zero. The generator must treat that as a refusal and keep
	 * running, not fail its permit-range contract and die.
	 */
	@Test
	void negativeThrottlePermitCountIsARefusalNotAContractFailure() throws Exception {
		final var permits = new AtomicInteger(-32_437);
		final Throttle deficitThrottle = new Throttle() {
			@Override
			public boolean tryAcquire() {
				return permits.get() > 0;
			}

			@Override
			public int tryAcquire(final int requested) {
				return Math.min(requested, permits.get());
			}
		};
		final var throttled = new LoadGeneratorImpl<>(
						itemInput, opsBuilder, List.of(deficitThrottle), output, BATCH_SIZE, 0, 1000, true, false);
		try {
			throttled.doWork(); // exhaust item input
			final DataOperation<DataItem> op = newOp("item-1");
			throttled.recycle(op);

			assertDoesNotThrow(throttled::doWork, "a negative permit count must be treated as zero");
			assertEquals(0, output.received.size(), "nothing may be output while the throttle refuses");
			assertFalse(throttled.isStopped(), "the generator must survive the refusal");

			permits.set(1);
			throttled.doWork();
			assertEquals(1, output.received.size(), "output resumes once permits return");
			assertSame(op, output.received.get(0));
		} finally {
			throttled.close();
		}
	}

	/**
	 * With empty recycle queue, doWork() should return promptly via the
	 * spin-wait + yield path. This verifies the yield doesn't block
	 * indefinitely.
	 */
	@Test
	void emptyRecycleQueueDoWorkReturnsPromptly() throws Exception {
		// Exhaust item input
		generator.doWork();
		assertTrue(generator.isItemInputFinished());

		// doWork with empty recycle queue -- should return quickly
		final long start = System.nanoTime();
		generator.doWork();
		final long elapsedMs = (System.nanoTime() - start) / 1_000_000;

		// Spin-wait (128x ~10ns) + yield is well under 100ms
		assertTrue(elapsedMs < 100, "doWork took " + elapsedMs + "ms; expected < 100ms");
		assertEquals(0, output.received.size());
	}

	/**
	 * Recycle multiple ops and verify a single doWork() picks up all of them
	 * (up to batchSize) and outputs them as a batch.
	 */
	@Test
	void batchRecycleOutputsAllOps() throws Exception {
		// Exhaust item input
		generator.doWork();

		// Recycle BATCH_SIZE ops
		final List<DataOperation<DataItem>> ops = new ArrayList<>();
		for (int i = 0; i < BATCH_SIZE; i++) {
			final DataOperation<DataItem> op = newOp("item-" + i);
			ops.add(op);
			generator.recycle(op);
		}

		// Single doWork should pick up and output all of them
		generator.doWork();
		assertEquals(BATCH_SIZE, output.received.size());
		for (int i = 0; i < BATCH_SIZE; i++) {
			assertSame(ops.get(i), output.received.get(i));
		}
		assertEquals(BATCH_SIZE, generator.generatedOpCount());
	}

	@Test
	void fullInputReadCanEmitOneRequestOperation() throws Exception {
		final var originIndex = 7;
		final var inputItems = List.<DataItem> of(
						new DataItemImpl("item-0", 0, 1024),
						new DataItemImpl("item-1", 0, 1024),
						new DataItemImpl("item-2", 0, 1024),
						new DataItemImpl("item-3", 0, 1024));
		final var fullInput = fixedBatchInput("FullInput", inputItems);

		final var assemblerCloseCount = new AtomicInteger();
		final var assembler = new OperationAssembler<DataItem, DataOperation<DataItem>>() {
			@Override
			public int originIndex() {
				return originIndex;
			}

			@Override
			public OpType opType() {
				return OpType.DELETE;
			}

			@Override
			public OperationAssemblyResult assemble(
							final List<DataItem> items, final List<DataOperation<DataItem>> operations) {
				assertEquals(inputItems, items);
				operations.add(new DataOperationImpl<>(
								originIndex, OpType.DELETE, items.get(0), "/bucket", null, null, List.of(), 0));
				return new OperationAssemblyResult(items.size(), operations.size());
			}

			@Override
			public void close() {
				assemblerCloseCount.incrementAndGet();
			}
		};
		final var throttleIndexes = new ArrayList<Integer>();
		final var throttlePermits = new ArrayList<Integer>();
		final var throttle = new com.github.akurilov.commons.concurrent.throttle.IndexThrottle() {
			@Override
			public boolean tryAcquire(final int index) {
				return true;
			}

			@Override
			public int tryAcquire(final int index, final int n) {
				throttleIndexes.add(index);
				throttlePermits.add(n);
				return n;
			}
		};
		final var assembledOutput = new CollectingOutput<DataOperation<DataItem>>();
		final var assembledGenerator = new LoadGeneratorImpl<>(
						fullInput,
						assembler,
						List.of(throttle),
						assembledOutput,
						BATCH_SIZE,
						0,
						1000,
						false,
						false);

		try {
			assembledGenerator.start();
			assertTrue(assembledGenerator.await(5, TimeUnit.SECONDS), "generator should complete");
			assertEquals(inputItems.size(), assembledGenerator.consumedItemCount());
			assertEquals(1, assembledGenerator.generatedOpCount());
			assertEquals(List.of(originIndex), throttleIndexes);
			assertEquals(List.of(1), throttlePermits);
			assertEquals(1, assembledOutput.received.size());
			assertEquals(OpType.DELETE, assembledOutput.received.get(0).type());
			assertEquals(originIndex, assembledOutput.received.get(0).originIndex());
		} finally {
			assembledGenerator.close();
		}
		assertEquals(1, assemblerCloseCount.get());
		verify(fullInput).close();
	}

	@Test
	void assembledOutputRangesStayWithinBufferAcrossPartialWritesAndBackpressure() throws Exception {
		final var inputItems = List.<DataItem> of(
						new DataItemImpl("item-0", 0, 1024),
						new DataItemImpl("item-1", 0, 1024),
						new DataItemImpl("item-2", 0, 1024),
						new DataItemImpl("item-3", 0, 1024));
		final var fullInput = fixedBatchInput("FullInput", inputItems);
		final var assembler = new OperationAssembler<DataItem, DataOperation<DataItem>>() {
			@Override
			public int originIndex() {
				return 0;
			}

			@Override
			public OpType opType() {
				return OpType.DELETE;
			}

			@Override
			public OperationAssemblyResult assemble(
							final List<DataItem> items, final List<DataOperation<DataItem>> operations) {
				operations.addAll(items.subList(0, 3).stream().<DataOperation<DataItem>> map(item -> new DataOperationImpl<>(
								0, OpType.DELETE, item, "/bucket", null, null, List.of(), 0)).toList());
				return new OperationAssemblyResult(items.size(), operations.size());
			}

			@Override
			public void close() {}
		};
		final var partialOutput = new PartialCollectingOutput<DataOperation<DataItem>>();
		final var assembledGenerator = new LoadGeneratorImpl<>(
						fullInput, assembler, List.of(), partialOutput, BATCH_SIZE, 0, 1000, false, false);
		try {
			assembledGenerator.doWork();
			assembledGenerator.doWork();
			assembledGenerator.doWork();

			assertEquals(List.of(3, 2, 2), partialOutput.requestedCounts);
			assertEquals(List.of(3, 2, 2), partialOutput.bufferSizes);
			assertEquals(
							List.of("item-0", "item-1", "item-2"),
							partialOutput.received.stream().map(op -> op.item().name()).toList());
			assertEquals(3, assembledGenerator.generatedOpCount());
			assertEquals(4, assembledGenerator.consumedItemCount());
		} finally {
			assembledGenerator.close();
		}
	}

	@Test
	void assemblyResultRejectsNegativeCardinalities() {
		assertThrows(IllegalArgumentException.class, () -> new OperationAssemblyResult(-1, 0));
		assertThrows(IllegalArgumentException.class, () -> new OperationAssemblyResult(0, -1));
	}

	@Test
	void consumedIdentityMismatchStopsAfterOneAssemblyAttempt() throws Exception {
		assertAssemblyContractRejected(BATCH_SIZE - 1, 0, 0);
	}

	@Test
	void emittedOperationMismatchStopsAfterOneAssemblyAttempt() throws Exception {
		assertAssemblyContractRejected(BATCH_SIZE, 1, 0);
	}

	@Test
	void operationBufferCapacityOverflowStopsAfterOneAssemblyAttempt() throws Exception {
		assertAssemblyContractRejected(BATCH_SIZE, BATCH_SIZE + 1, BATCH_SIZE + 1);
	}

	@Test
	void legacyBuilderConstructorPreservesSingleItemBehaviorAndResourceOwnership() throws Exception {
		final var originIndex = 11;
		final var inputItems = List.<DataItem> of(
						new DataItemImpl("first", 0, 1024),
						new DataItemImpl("second", 0, 1024));
		final var legacyInput = fixedBatchInput("LegacyInput", inputItems);
		final var outputPaths = (Input<String>) mock(Input.class);
		when(outputPaths.get()).thenReturn("bucket-a", "bucket-b");
		final var credentials = (Input<Credential>) mock(Input.class);
		final var firstCredential = Credential.getInstance("first-uid", "first-secret");
		final var secondCredential = Credential.getInstance("second-uid", "second-secret");
		when(credentials.get()).thenReturn(firstCredential, secondCredential);
		final var legacyBuilder = new OperationsBuilderImpl<DataItem, Operation<DataItem>>(originIndex);
		legacyBuilder
						.opType(OpType.UPDATE)
						.inputPath("/source")
						.outputPathInput(outputPaths)
						.credentialInput(credentials);
		final var throttleIndexes = new ArrayList<Integer>();
		final var throttle = new com.github.akurilov.commons.concurrent.throttle.IndexThrottle() {
			@Override
			public boolean tryAcquire(final int index) {
				return true;
			}

			@Override
			public int tryAcquire(final int index, final int n) {
				throttleIndexes.add(index);
				return n;
			}
		};
		final var legacyOutput = new CollectingOutput<Operation<DataItem>>();
		final var legacyGenerator = new LoadGeneratorImpl<>(
						legacyInput,
						legacyBuilder,
						List.of(throttle),
						legacyOutput,
						BATCH_SIZE,
						0,
						1000,
						false,
						false);

		try {
			assertEquals("UpdateLegacyInput", legacyGenerator.toString());
			legacyGenerator.start();
			assertTrue(legacyGenerator.await(5, TimeUnit.SECONDS), "legacy generator should complete");
			assertEquals(2, legacyGenerator.generatedOpCount());
			assertEquals(2, legacyGenerator.consumedItemCount());
			assertEquals(List.of(originIndex), throttleIndexes);
			assertEquals(List.of("first", "second"), legacyOutput.received.stream().map(op -> op.item().name()).toList());
			assertEquals(List.of(OpType.UPDATE, OpType.UPDATE), legacyOutput.received.stream().map(Operation::type).toList());
			assertEquals(List.of(originIndex, originIndex), legacyOutput.received.stream().map(Operation::originIndex).toList());
			assertEquals(List.of("bucket-a", "bucket-b"), legacyOutput.received.stream().map(Operation::dstPath).toList());
			assertEquals(
							List.of(firstCredential, secondCredential),
							legacyOutput.received.stream().map(Operation::credential).toList());
		} finally {
			legacyGenerator.close();
		}
		verify(legacyInput).close();
		verify(outputPaths).close();
		verify(credentials).close();
	}

	/**
	 * Start the generator VT loop, recycle ops from the test thread,
	 * and verify all ops eventually reach the output.
	 */
	@Test
	void concurrentRecycleDuringRunningGenerator() throws Exception {
		final int opCount = 20;
		final ConcurrentCollectingOutput<DataOperation<DataItem>> concurrentOutput = new ConcurrentCollectingOutput<>(opCount);

		final LoadGeneratorImpl<DataItem, DataOperation<DataItem>> runningGen = new LoadGeneratorImpl<>(
						itemInput,
						opsBuilder,
						List.of(),
						concurrentOutput,
						BATCH_SIZE,
						0,
						1000,
						true,
						false);

		try {
			runningGen.start();

			// Wait for item input to be exhausted
			assertEventually(runningGen::isItemInputFinished, 2000);

			// Recycle ops from test thread
			for (int i = 0; i < opCount; i++) {
				runningGen.recycle(newOp("concurrent-" + i));
			}

			// Wait for all ops to be output
			assertTrue(
							concurrentOutput.latch.await(5, TimeUnit.SECONDS),
							"Expected " + opCount + " ops but got " + concurrentOutput.received.size());
			assertEquals(opCount, concurrentOutput.received.size());
		} finally {
			runningGen.stop();
			runningGen.await(5, TimeUnit.SECONDS);
			runningGen.close();
		}
	}

	/**
	 * Verify isNothingToRecycle() and generatedOpCount() track queue state
	 * correctly across recycle() and doWork() calls.
	 */
	@Test
	void recycleQueueStateTracking() throws Exception {
		// Initially empty
		assertTrue(generator.isNothingToRecycle());
		assertEquals(0, generator.generatedOpCount());

		// Exhaust item input
		generator.doWork();

		// Recycle 3 ops
		for (int i = 0; i < 3; i++) {
			generator.recycle(newOp("track-" + i));
		}
		assertFalse(generator.isNothingToRecycle());

		// doWork drains the queue and outputs all ops
		generator.doWork();
		assertTrue(generator.isNothingToRecycle());
		assertEquals(3, generator.generatedOpCount());
		assertEquals(3, output.received.size());
	}

	@Test
	void registrationPrecedesSchedulingVisibilityAndHandoffTransfersCustody() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final var observedAtOutput = new AtomicReference<OperationLifecycleState>();
		final var handoffAccepted = new AtomicReference<Boolean>();
		final var handoffOutput = new CollectingOutput<DataOperation<DataItem>>() {
			@Override
			public boolean put(final DataOperation<DataItem> op) {
				observedAtOutput.set(tracker.stateOf(op));
				handoffAccepted.set(tracker.driverQueued(op));
				return super.put(op);
			}
		};
		final var handoffGenerator = new LoadGeneratorImpl<>(
						itemInput, opsBuilder, List.of(), handoffOutput, BATCH_SIZE, 0, 1000, true, false);
		final var op = newOp("registered-before-visible");
		handoffGenerator.operationLifecycle(tracker);
		try {
			handoffGenerator.doWork();
			handoffGenerator.recycle(op);
			handoffGenerator.doWork();

			assertEquals(OperationLifecycleState.GENERATOR_BUFFERED, observedAtOutput.get());
			assertEquals(Boolean.TRUE, handoffAccepted.get());
			assertEquals(OperationLifecycleState.DRIVER_QUEUED, tracker.stateOf(op));
			handoffGenerator.closeAdmission();
			assertTrue(handoffGenerator.recoverBufferedOperations().isEmpty());
			assertEquals(1, tracker.snapshot().driverQueued());
			assertEquals(0, tracker.snapshot().generatorBuffered());
		} finally {
			handoffGenerator.close();
		}
	}

	@Test
	void rejectedHandoffRemainsRecoverableExactlyOnce() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final Output<DataOperation<DataItem>> rejectingOutput = new CollectingOutput<>() {
			@Override
			public boolean put(final DataOperation<DataItem> op) {
				return false;
			}
		};
		final var rejectingGenerator = new LoadGeneratorImpl<>(
						itemInput, opsBuilder, List.of(), rejectingOutput, BATCH_SIZE, 0, 1000, true, false);
		final var op = newOp("rejected-handoff");
		rejectingGenerator.operationLifecycle(tracker);
		try {
			rejectingGenerator.doWork();
			rejectingGenerator.recycle(op);
			rejectingGenerator.doWork();
			assertEquals(OperationLifecycleState.GENERATOR_BUFFERED, tracker.stateOf(op));

			rejectingGenerator.closeAdmission();
			assertEquals(List.of(op), rejectingGenerator.recoverBufferedOperations());
			assertTrue(rejectingGenerator.recoverBufferedOperations().isEmpty());
			assertEquals(OperationLifecycleState.UNATTEMPTED, tracker.stateOf(op));
			assertEquals(1, tracker.snapshot().unattempted());
		} finally {
			rejectingGenerator.close();
		}
	}

	@Test
	void recoveryCombinesAssemblerTailRetryRecycleAndLocalBufferWithoutDuplicates() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final var inputItem = new DataItemImpl("assembled-input", 0, 1024);
		final var localBuffered = newOp("local-buffer");
		final var assemblerTail = newOp("assembler-tail");
		final var retried = newOp("retry-queue");
		final var recycled = newOp("recycle-queue");
		final var finishReason = new AtomicReference<OperationAssemblyStopReason>();
		final var assembler = new OperationAssembler<DataItem, DataOperation<DataItem>>() {
			@Override
			public int originIndex() {
				return 0;
			}

			@Override
			public OpType opType() {
				return OpType.READ;
			}

			@Override
			public OperationAssemblyResult assemble(
							final List<DataItem> items,
							final List<DataOperation<DataItem>> operations) {
				operations.add(localBuffered);
				return new OperationAssemblyResult(items.size(), 1);
			}

			@Override
			public OperationAssemblyResult finish(
							final OperationAssemblyStopReason reason,
							final List<DataOperation<DataItem>> operations) {
				finishReason.set(reason);
				operations.add(assemblerTail);
				return new OperationAssemblyResult(0, 1);
			}

			@Override
			public void close() {}
		};
		final Output<DataOperation<DataItem>> rejectingOutput = new CollectingOutput<>() {
			@Override
			public boolean put(final DataOperation<DataItem> op) {
				return false;
			}
		};
		final var recoveryGenerator = new LoadGeneratorImpl<>(
						fixedBatchInput("RecoveryInput", List.of(inputItem)),
						assembler,
						List.of(),
						rejectingOutput,
						BATCH_SIZE,
						0,
						1000,
						true,
						false);
		recoveryGenerator.operationLifecycle(tracker);
		try {
			recoveryGenerator.doWork();
			recoveryGenerator.retry(retried);
			recoveryGenerator.recycle(recycled);
			recoveryGenerator.closeAdmission();

			final var recovered = recoveryGenerator.recoverBufferedOperations();
			assertEquals(OperationAssemblyStopReason.ADMISSION_CLOSED, finishReason.get());
			assertEquals(4, recovered.size());
			for (final var expected : List.of(localBuffered, assemblerTail, retried, recycled)) {
				assertTrue(recovered.stream().anyMatch(actual -> actual == expected));
				assertEquals(OperationLifecycleState.UNATTEMPTED, expected.lifecycle().state());
			}
			assertEquals(4, tracker.snapshot().unattempted());
			assertTrue(recoveryGenerator.isNothingPendingRetry());
			assertTrue(recoveryGenerator.isNothingToRecycle());
			assertTrue(recoveryGenerator.recoverBufferedOperations().isEmpty());
		} finally {
			recoveryGenerator.close();
		}
	}

	@Test
	void directDisabledLifecycleConstructionRetainsLocalRecovery() {
		final var recycled = newOp("disabled-recycle");
		final var retried = newOp("disabled-retry");
		generator.recycle(recycled);
		generator.retry(retried);

		generator.closeAdmission();
		final var recovered = generator.recoverBufferedOperations();

		assertEquals(2, recovered.size());
		assertTrue(recovered.stream().anyMatch(actual -> actual == recycled));
		assertTrue(recovered.stream().anyMatch(actual -> actual == retried));
		assertEquals(OperationLifecycleState.NEW, recycled.lifecycle().state());
		assertEquals(OperationLifecycleState.NEW, retried.lifecycle().state());
		assertTrue(generator.recoverBufferedOperations().isEmpty());
		assertTrue(generator.isNothingPendingRetry());
		assertTrue(generator.isNothingToRecycle());
	}

	@Test
	void closingAdmissionRecoversGeneratorBufferedWorkAsUnattempted() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		generator.operationLifecycle(tracker);
		generator.doWork();
		final var buffered = newOp("buffered-at-stop");
		generator.recycle(buffered);

		generator.closeAdmission();
		final var recovered = generator.recoverBufferedOperations();

		assertEquals(List.of(buffered), recovered);
		assertEquals(OperationLifecycleState.UNATTEMPTED, buffered.lifecycle().state());
		assertEquals(1, tracker.snapshot().unattempted());
		assertTrue(generator.recoverBufferedOperations().isEmpty(), "recovery must be idempotent");

		final var lateRecycle = newOp("late-recycle");
		final var lateRetry = newOp("late-retry");
		generator.recycle(lateRecycle);
		generator.retry(lateRetry);
		assertTrue(generator.recoverBufferedOperations().isEmpty(),
						"closed admission must reject late circulation without retaining work");
		assertEquals(OperationLifecycleState.UNATTEMPTED, lateRecycle.lifecycle().state());
		assertEquals(OperationLifecycleState.UNATTEMPTED, lateRetry.lifecycle().state());
		assertEquals(3, tracker.snapshot().unattempted());
	}

	@Test
	void mutableOperationHashCannotLeaveAHandedOffGeneratorGhost() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		generator.operationLifecycle(tracker);
		generator.doWork();
		final var handedOff = newOp("mutable-generator-identity");
		generator.recycle(handedOff);
		handedOff.item().offset(23);

		generator.doWork();
		assertSame(handedOff, output.received.get(0));
		assertTrue(tracker.driverQueued(handedOff), "the downstream driver now owns this identity");

		generator.closeAdmission();
		assertTrue(generator.recoverBufferedOperations().isEmpty(),
						"generator recovery must not rediscover an identity already handed to the driver");
		assertEquals(OperationLifecycleState.DRIVER_QUEUED, handedOff.lifecycle().state());
	}

	@Test
	void admissionClosureReconcilesRetryAndRecycleOnBothSidesOfTheBoundary() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		generator.operationLifecycle(tracker);
		final var operations = new ArrayList<DataOperation<DataItem>>();
		for (var i = 0; i < 128; i++) {
			operations.add(newOp("closure-race-" + i));
		}
		final var admitted = new CountDownLatch(1);
		final var continueAfterClosure = new CountDownLatch(1);
		final var producer = Thread.ofVirtual().start(() -> {
			for (var i = 0; i < operations.size(); i++) {
				if (i % 2 == 0) {
					generator.recycle(operations.get(i));
				} else {
					generator.retry(operations.get(i));
				}
				if (i == 31) {
					admitted.countDown();
					try {
						continueAfterClosure.await();
					} catch (final InterruptedException e) {
						Thread.currentThread().interrupt();
						return;
					}
				}
			}
		});

		assertTrue(admitted.await(5, TimeUnit.SECONDS));
		generator.closeAdmission();
		generator.recoverBufferedOperations();
		continueAfterClosure.countDown();
		producer.join(TimeUnit.SECONDS.toMillis(5));
		generator.recoverBufferedOperations();

		assertFalse(producer.isAlive());
		assertEquals(128, tracker.snapshot().unattempted());
		assertTrue(operations.stream()
						.allMatch(op -> op.lifecycle().state() == OperationLifecycleState.UNATTEMPTED));
		assertTrue(generator.isNothingPendingRetry());
		assertTrue(generator.isNothingToRecycle());
	}

	@Test
	void terminalSingleOutputIsStickyAndNeverResubmitted() throws Exception {
		final var failure = new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION, "terminal output");
		final var terminalOutput = new TerminalOutput<DataOperation<DataItem>>(failure);
		final var terminalGenerator = new LoadGeneratorImpl<>(
						itemInput, opsBuilder, List.of(), terminalOutput, BATCH_SIZE, 0, 1000, true, false);
		try {
			terminalGenerator.doWork();
			terminalGenerator.recycle(newOp("terminal-single"));
			assertSame(failure, assertThrows(
							IntegrityTerminalException.class, terminalGenerator::doWork));
			assertSame(failure, terminalGenerator.terminalFailure());
			assertSame(failure, assertThrows(
							IntegrityTerminalException.class, terminalGenerator::doWork));
			assertEquals(1, terminalOutput.singleCalls.get());
		} finally {
			terminalGenerator.close();
		}
	}

	@Test
	void terminalBatchOutputIsStickyAndNeverResubmitted() throws Exception {
		final var failure = new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION, "terminal batch output");
		final var terminalOutput = new TerminalOutput<DataOperation<DataItem>>(failure);
		final var terminalGenerator = new LoadGeneratorImpl<>(
						itemInput, opsBuilder, List.of(), terminalOutput, BATCH_SIZE, 0, 1000, true, false);
		try {
			terminalGenerator.doWork();
			terminalGenerator.recycle(newOp("terminal-batch-1"));
			terminalGenerator.recycle(newOp("terminal-batch-2"));
			assertSame(failure, assertThrows(
							IntegrityTerminalException.class, terminalGenerator::doWork));
			assertSame(failure, assertThrows(
							IntegrityTerminalException.class, terminalGenerator::doWork));
			assertEquals(1, terminalOutput.batchCalls.get());
		} finally {
			terminalGenerator.close();
		}
	}

	@Test
	void typedInputFailurePropagatesWhileOrdinaryInputFailureRetainsLegacyEofBehavior() throws Exception {
		final Input<DataItem> typedInput = mock(Input.class);
		when(typedInput.toString()).thenReturn("TypedInput");
		final var failure = new IntegrityTerminalException(
						IntegrityTerminalException.Category.INPUT, "bad LIST input");
		doThrow(failure).when(typedInput).get(anyList(), anyInt());
		final var typedGenerator = new LoadGeneratorImpl<>(
						typedInput, opsBuilder, List.of(), output, BATCH_SIZE, 0, 1000, false, false);
		try {
			assertSame(failure, assertThrows(
							IntegrityTerminalException.class, typedGenerator::doWork));
			assertSame(failure, typedGenerator.terminalFailure());
		} finally {
			typedGenerator.close();
		}

		final StorageDriver<DataItem, DataOperation<DataItem>> listingDriver = mock(StorageDriver.class);
		final var listingFailure = new TerminalItemInputException(
						"failed deterministic S3 listing", new IOException("truncated XML"));
		doThrow(listingFailure).when(listingDriver).list(
						any(), anyString(), anyString(), anyInt(), nullable(DataItem.class),
						anyInt(), any(ListOptions.class));
		final Input<DataItem> storageListingInput = new StorageItemInput<>(
						listingDriver,
						BATCH_SIZE,
						new DataItemFactoryImpl<>(),
						"/bucket",
						"prefix/",
						36);
		final var listingGenerator = new LoadGeneratorImpl<>(
						storageListingInput, opsBuilder, List.of(), output,
						BATCH_SIZE, 0, 1000, false, false);
		try {
			final var terminal = assertThrows(
							IntegrityTerminalException.class, listingGenerator::doWork);
			assertEquals(IntegrityTerminalException.Category.INPUT, terminal.category());
			assertSame(listingFailure, terminal.getCause());
			assertSame(terminal, listingGenerator.terminalFailure());
		} finally {
			listingGenerator.close();
		}

		final Input<DataItem> ordinaryInput = mock(Input.class);
		when(ordinaryInput.toString()).thenReturn("OrdinaryInput");
		doThrow(new IllegalArgumentException("legacy input failure"))
						.when(ordinaryInput).get(anyList(), anyInt());
		final var ordinaryGenerator = new LoadGeneratorImpl<>(
						ordinaryInput, opsBuilder, List.of(), output, BATCH_SIZE, 0, 1000, false, false);
		try {
			ordinaryGenerator.doWork();
			assertNull(ordinaryGenerator.terminalFailure());
			assertTrue(ordinaryGenerator.isItemInputFinished());
		} finally {
			ordinaryGenerator.close();
		}
	}

	/** The recycle pull stops at the count limit, however many operations are waiting to go out again. */
	@ParameterizedTest
	@CsvSource({
			"32768, 3, 2",
			"32768, 1001, 1000",
			"4, 5, 4",
			"1, 3, 2"
	})
	void recyclePullStopsAtTheCountLimit(final int batchSize, final long countLimit, final int circulating)
					throws Exception {
		final var capped = cappedGenerator(batchSize, countLimit, List.of());
		try {
			capped.doWork(); // exhaust item input
			final var ops = newOps(circulating);
			// Each pass sends at least one operation until the count, so a short count ends the loop.
			for (var pass = 0; pass < countLimit + 20 && output.received.size() < countLimit; pass++) {
				if (capped.isNothingToRecycle()) {
					ops.forEach(capped::recycle); // the whole population comes back at once
				}
				capped.doWork();
			}
			assertEquals(countLimit, output.received.size());
			assertEquals(countLimit, capped.generatedOpCount());
		} finally {
			capped.close();
		}
	}

	/** Operations a throttle holds back stay inside the count: the pull counts them as generated. */
	@Test
	void throttledLeftoversStayWithinTheCountLimit() throws Exception {
		final Throttle onePerPass = new Throttle() {
			@Override
			public boolean tryAcquire() {
				return true;
			}

			@Override
			public int tryAcquire(final int requested) {
				return Math.min(1, requested);
			}
		};
		final var capped = cappedGenerator(32768, 6, List.of(onePerPass));
		try {
			capped.doWork();
			newOps(4).forEach(capped::recycle);
			for (var pass = 0; pass < 20 && !capped.isStopped(); pass++) {
				final var from = output.received.size();
				capped.doWork();
				output.received.subList(from, output.received.size()).forEach(capped::recycle);
			}
			assertEquals(6, output.received.size());
			assertEquals(6, capped.generatedOpCount());
		} finally {
			capped.close();
		}
	}

	/** At the count the generator stops, and what it did not pull is recovered as unattempted. */
	@Test
	void generatorFinishesAtTheCountLimitAndLeavesTheRestUnattempted() throws Exception {
		final var tracker = new OperationLifecycleTracker<DataOperation<DataItem>>();
		final var capped = cappedGenerator(32768, 3, List.of());
		capped.operationLifecycle(tracker);
		try {
			capped.doWork();
			final var ops = newOps(5);
			ops.forEach(capped::recycle);
			capped.doWork();
			assertEquals(3, output.received.size());
			assertFalse(capped.isStopped(), "the count is noticed on the next pass");

			capped.doWork();
			assertTrue(capped.isStopped());
			assertEquals(3, capped.generatedOpCount());
			final var recovered = capped.recoverBufferedOperations();
			assertEquals(2, recovered.size());
			for (final var expected : ops.subList(3, 5)) {
				assertTrue(recovered.stream().anyMatch(actual -> actual == expected));
			}
			assertEquals(2, tracker.snapshot().unattempted());
		} finally {
			capped.close();
		}
	}

	// --- helpers ---

	private LoadGeneratorImpl<DataItem, DataOperation<DataItem>> cappedGenerator(
					final int batchSize, final long countLimit, final List<Object> throttles) {
		return new LoadGeneratorImpl<>(
						itemInput, opsBuilder, throttles, output, batchSize, countLimit, 1_000_000, true, false);
	}

	private List<DataOperation<DataItem>> newOps(final int count) {
		final var ops = new ArrayList<DataOperation<DataItem>>(count);
		for (var i = 0; i < count; i++) {
			ops.add(newOp("capped-" + i));
		}
		return ops;
	}

	private static <I> Input<I> fixedBatchInput(final String name, final List<I> items) throws Exception {
		final var input = (Input<I>) mock(Input.class);
		when(input.toString()).thenReturn(name);
		final var inputReads = new AtomicInteger();
		doAnswer(invocation -> {
			final var buffer = invocation.<List<I>> getArgument(0);
			if (inputReads.getAndIncrement() == 0) {
				buffer.addAll(items);
				return items.size();
			}
			com.github.akurilov.commons.lang.Exceptions.throwUnchecked(new java.io.EOFException());
			return 0;
		}).when(input).get(anyList(), anyInt());
		return input;
	}

	private static void assertAssemblyContractRejected(
					final int consumedIdentityCount,
					final int reportedOperationCount,
					final int appendedOperationCount)
					throws Exception {
		final var inputItems = List.<DataItem> of(
						new DataItemImpl("item-0", 0, 1024),
						new DataItemImpl("item-1", 0, 1024),
						new DataItemImpl("item-2", 0, 1024),
						new DataItemImpl("item-3", 0, 1024));
		final var input = fixedBatchInput("InvalidAssemblyInput", inputItems);
		final var assemblyCalls = new AtomicInteger();
		final var assembler = new OperationAssembler<DataItem, DataOperation<DataItem>>() {
			@Override
			public int originIndex() {
				return 0;
			}

			@Override
			public OpType opType() {
				return OpType.DELETE;
			}

			@Override
			public OperationAssemblyResult assemble(
							final List<DataItem> items, final List<DataOperation<DataItem>> operations) {
				assemblyCalls.incrementAndGet();
				for (var i = 0; i < appendedOperationCount; i++) {
					operations.add(new DataOperationImpl<>(
									0,
									OpType.DELETE,
									items.get(i % items.size()),
									"/bucket",
									null,
									null,
									List.of(),
									0));
				}
				return new OperationAssemblyResult(consumedIdentityCount, reportedOperationCount);
			}

			@Override
			public void close() {}
		};
		final var invalidOutput = new CollectingOutput<DataOperation<DataItem>>();
		final var invalidGenerator = new LoadGeneratorImpl<>(
						input, assembler, List.of(), invalidOutput, BATCH_SIZE, 0, 1000, false, false);
		try {
			invalidGenerator.start();
			assertTrue(invalidGenerator.await(5, TimeUnit.SECONDS), "invalid assembler should stop the generator");
			assertEquals(1, assemblyCalls.get());
			assertEquals(0, invalidGenerator.generatedOpCount());
			assertEquals(0, invalidGenerator.consumedItemCount());
			assertTrue(invalidOutput.received.isEmpty());
		} finally {
			invalidGenerator.close();
		}
	}

	private DataOperation<DataItem> newOp(final String name) {
		final DataItem item = new DataItemImpl(name, 0, 1024);
		return new DataOperationImpl<>(0, OpType.READ, item, "/bucket", null, null, List.of(), 0);
	}

	private void assertEventually(
					final java.util.function.BooleanSupplier condition,
					final long timeoutMs)
					throws InterruptedException {
		final long deadline = System.currentTimeMillis() + timeoutMs;
		while (!condition.getAsBoolean()) {
			if (System.currentTimeMillis() > deadline) {
				fail("Condition not met within " + timeoutMs + "ms");
			}
			Thread.sleep(10);
		}
	}

	private static final class TerminalOutput<O> implements Output<O> {
		private final IntegrityTerminalException failure;
		private final AtomicInteger singleCalls = new AtomicInteger();
		private final AtomicInteger batchCalls = new AtomicInteger();

		private TerminalOutput(final IntegrityTerminalException failure) {
			this.failure = failure;
		}

		@Override
		public boolean put(final O item) {
			singleCalls.incrementAndGet();
			throw failure;
		}

		@Override
		public int put(final List<O> buffer, final int from, final int to) {
			batchCalls.incrementAndGet();
			throw failure;
		}

		@Override
		public int put(final List<O> buffer) {
			return put(buffer, 0, buffer.size());
		}

		@Override
		public Input<O> getInput() {
			return null;
		}

		@Override
		public void close() {}
	}

	/** Simple collecting output for single-threaded doWork() tests. */
	private static class CollectingOutput<O> implements Output<O> {
		final List<O> received = new ArrayList<>();

		@Override
		public boolean put(final O item) {
			if (item != null) {
				received.add(item);
			}
			return true;
		}

		@Override
		public int put(final List<O> buffer, final int from, final int to) {
			for (int i = from; i < to; i++) {
				received.add(buffer.get(i));
			}
			return to - from;
		}

		@Override
		public int put(final List<O> buffer) {
			return put(buffer, 0, buffer.size());
		}

		@Override
		public Input<O> getInput() {
			return null;
		}

		@Override
		public void close() {}
	}

	private static final class PartialCollectingOutput<O> extends CollectingOutput<O> {
		private final List<Integer> requestedCounts = new ArrayList<>();
		private final List<Integer> bufferSizes = new ArrayList<>();
		private int callCount;

		@Override
		public int put(final List<O> buffer, final int from, final int to) {
			requestedCounts.add(to - from);
			bufferSizes.add(buffer.size());
			if (callCount++ == 1) {
				return 0;
			}
			final var accepted = callCount == 1 ? 1 : to - from;
			for (var i = from; i < from + accepted; i++) {
				received.add(buffer.get(i));
			}
			return accepted;
		}
	}

	/** Thread-safe collecting output with a latch for concurrent tests. */
	private static class ConcurrentCollectingOutput<O> implements Output<O> {
		final List<O> received = new CopyOnWriteArrayList<>();
		final CountDownLatch latch;

		ConcurrentCollectingOutput(final int expectedCount) {
			latch = new CountDownLatch(expectedCount);
		}

		@Override
		public boolean put(final O item) {
			if (item != null) {
				received.add(item);
				latch.countDown();
			}
			return true;
		}

		@Override
		public int put(final List<O> buffer, final int from, final int to) {
			for (int i = from; i < to; i++) {
				received.add(buffer.get(i));
				latch.countDown();
			}
			return to - from;
		}

		@Override
		public int put(final List<O> buffer) {
			return put(buffer, 0, buffer.size());
		}

		@Override
		public Input<O> getInput() {
			return null;
		}

		@Override
		public void close() {}
	}
}

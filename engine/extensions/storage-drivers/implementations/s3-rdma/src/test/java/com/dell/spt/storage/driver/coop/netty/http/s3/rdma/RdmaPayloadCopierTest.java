package com.dell.spt.storage.driver.coop.netty.http.s3.rdma;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.github.akurilov.commons.system.SizeInBytes;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

/**
 * A payload copied in parts holds the same bytes as one copied by a single thread, and the copy
 * ends only when no thread can still write to the buffer.
 */
class RdmaPayloadCopierTest {

	private static final int PART = RdmaPayloadCopier.PART_BYTES;
	private static final long WAIT_SECONDS = 5;
	private static final long STILL_WAITING_MILLIS = 200;
	/** Not a divisor of the part size, so a part copied from the wrong offset holds other bytes. */
	private static final SizeInBytes RING_SIZE = new SizeInBytes("100KB");
	private static final long ITEM_OFFSET = 12_345;

	@Test
	void splitCopyHoldsTheSameBytesAsASingleThreadCopy() throws Exception {
		final int[] sizes = {2 * PART, 2 * PART + 1, 3 * PART - 1, 5 * PART + 12_345, 8 * PART
		};
		for (final boolean dedupable : new boolean[]{true, false
		}) {
			try (final DataInput input = input(dedupable); final var single = new RdmaPayloadCopier(1, "unused-")) {
				for (final int size : sizes) {
					final byte[] expected = copy(single, item(input, size), size);
					for (final int threads : new int[]{2, 3, 4, 8
					}) {
						try (final var copier = new RdmaPayloadCopier(threads, "rdma-copy-same-bytes-")) {
							final var item = item(input, size);
							assertArrayEquals(expected, copy(copier, item, size),
											"dedupable=" + dedupable + ", size=" + size + ", threads=" + threads);
							assertTrue(item.slices > 0, "the payload must be split");
							assertEquals(size, item.position());
						}
					}
				}
			}
		}
	}

	@Test
	void splitCopyHoldsTheSameBytesAsASingleThreadCopyInRatioMode() throws Exception {
		final int[] sizes = {2 * PART, 2 * PART + 1, 5 * PART + 12_345
		};
		try (final DataInput input = ratioInput(); final var single = new RdmaPayloadCopier(1, "unused-")) {
			for (final int size : sizes) {
				final byte[] expected = copy(single, item(input, size), size);
				try (final var copier = new RdmaPayloadCopier(4, "rdma-copy-ratio-")) {
					final var item = item(input, size);
					assertArrayEquals(expected, copy(copier, item, size), "ratio mode, size=" + size + ", threads=4");
					assertTrue(item.slices > 0, "the payload must be split");
					assertEquals(size, item.position());
				}
			}
		}
	}

	@Test
	void unalignedSlicesCopyTheWholeObjectsBytesAtTheirOffsets() throws Exception {
		final int size = 10 * PART + 12_345;
		for (final boolean dedupable : new boolean[]{true, false
		}) {
			try (final DataInput input = input(dedupable); final var single = new RdmaPayloadCopier(1, "unused-")) {
				final byte[] whole = copy(single, item(input, size), size);
				try (final var copier = new RdmaPayloadCopier(4, "rdma-copy-unaligned-")) {
					// A multipart slice starting past a 4 KiB boundary, and one starting inside a stamp.
					for (final long[] range : new long[][]{{6_000_000L, 2L * PART + 1
							}, {5L * 4_096 + 9, PART
							}
					}) {
						final int from = (int) range[0];
						final int length = (int) range[1];
						final var part = item(input, size).slice(range[0], range[1]);
						assertArrayEquals(Arrays.copyOfRange(whole, from, from + length),
										copy(copier, part, length), "dedupable=" + dedupable + ", from=" + from);
					}
					final int from = 6_000_000 + 4_097;
					final var nested = item(input, size).slice(6_000_000L, 2L * PART + 1).slice(4_097L, PART);
					assertArrayEquals(Arrays.copyOfRange(whole, from, from + PART), copy(copier, nested, PART),
									"dedupable=" + dedupable + ", nested");
				}
			}
		}
	}

	@Test
	void partsAreCopiedAtTheSameTimeByTheCallerAndThePool() throws Exception {
		final int parts = 4;
		final int size = parts * PART + 7;
		final String prefix = "rdma-copy-concurrent-";
		final Set<String> copyingThreads = ConcurrentHashMap.newKeySet();
		// Every part waits for all the others, so the copy completes only if they run concurrently.
		final CyclicBarrier allPartsCopying = new CyclicBarrier(parts);
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(anyLong(), anyLong())).thenAnswer(slice -> {
			final long from = slice.getArgument(0);
			return part(dst -> {
				copyingThreads.add(Thread.currentThread().getName());
				allPartsCopying.await(WAIT_SECONDS, TimeUnit.SECONDS);
				return fill(dst, (byte) (from / PART));
			});
		});
		final ByteBuffer dst = ByteBuffer.allocateDirect(size);

		try (final var copier = new RdmaPayloadCopier(parts, prefix)) {
			copier.copy(item, dst, size);
		}

		assertEquals(parts, copyingThreads.size(), copyingThreads.toString());
		assertTrue(copyingThreads.remove(Thread.currentThread().getName()), "the caller copies one part");
		copyingThreads.forEach(name -> assertTrue(name.startsWith(prefix), name));
		assertEquals(0, dst.position());
		assertEquals(size, dst.limit());
		for (int i = 0; i < size; i++) {
			// The last part also takes the bytes beyond the last boundary.
			assertEquals(Math.min(i / PART, parts - 1), dst.get(i), "byte " + i);
		}
	}

	@Test
	void payloadBelowTwoPartsIsCopiedByTheCallerAlone() throws Exception {
		final int size = 2 * PART - 1;
		try (final DataInput input = input(false);
						final var single = new RdmaPayloadCopier(1, "unused-");
						final var copier = new RdmaPayloadCopier(4, "rdma-copy-small-")) {
			final var item = item(input, size);

			assertArrayEquals(copy(single, item(input, size), size), copy(copier, item, size));
			assertEquals(0, item.slices);
		}
	}

	@Test
	void itemNotAtItsStartIsCopiedByTheCallerAlone() throws Exception {
		final int size = 4 * PART;
		final long start = 4096 + 7;
		try (final DataInput input = input(false);
						final var single = new RdmaPayloadCopier(1, "unused-");
						final var copier = new RdmaPayloadCopier(4, "rdma-copy-position-")) {
			final var expectedSource = item(input, size);
			expectedSource.position(start);
			final var item = item(input, size);
			item.position(start);

			assertArrayEquals(copy(single, expectedSource, size), copy(copier, item, size));
			assertEquals(0, item.slices);
			assertEquals(start + size, item.position());
		}
	}

	@Test
	void failureOfTheCallersPartIsReportedOnlyAfterThePoolFinished() throws Exception {
		final int size = 2 * PART;
		final var poolPartCopying = new CountDownLatch(1);
		final var releasePoolPart = new CountDownLatch(1);
		final var failure = new IOException("caller's part failed");
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> {
			throw failure;
		}));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			poolPartCopying.countDown();
			releasePoolPart.await();
			return fill(dst, (byte) 1);
		}));
		final var thrown = new AtomicReference<Throwable>();
		try (final var copier = new RdmaPayloadCopier(2, "rdma-copy-failure-")) {
			final Thread caller = new Thread(() -> {
				try {
					copier.copy(item, ByteBuffer.allocateDirect(size), size);
				} catch (final Throwable t) {
					thrown.set(t);
				}
			});
			caller.start();
			assertTrue(poolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));

			caller.join(STILL_WAITING_MILLIS);
			assertTrue(caller.isAlive(), "the copy must not end while a part is still being written");

			releasePoolPart.countDown();
			caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
			assertFalse(caller.isAlive());
		}
		assertSame(failure, thrown.get());
	}

	@Test
	void failureOfAPoolPartIsThrownToTheCaller() throws Exception {
		final int size = 2 * PART;
		final var failure = new IOException("pool part failed");
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			throw failure;
		}));
		try (final var copier = new RdmaPayloadCopier(2, "rdma-copy-pool-failure-")) {
			assertSame(failure, assertThrows(
							IOException.class, () -> copier.copy(item, ByteBuffer.allocateDirect(size), size)));
		}
	}

	@Test
	void interruptedCallerStillWaitsForEveryPart() throws Exception {
		final int size = 2 * PART;
		final var poolPartCopying = new CountDownLatch(1);
		final var releasePoolPart = new CountDownLatch(1);
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			poolPartCopying.countDown();
			releasePoolPart.await();
			return fill(dst, (byte) 1);
		}));
		final var thrown = new AtomicReference<Throwable>();
		final var interruptKept = new AtomicBoolean();
		final ByteBuffer dst = ByteBuffer.allocateDirect(size);
		try (final var copier = new RdmaPayloadCopier(2, "rdma-copy-interrupt-")) {
			final Thread caller = new Thread(() -> {
				try {
					copier.copy(item, dst, size);
				} catch (final Throwable t) {
					thrown.set(t);
				}
				interruptKept.set(Thread.currentThread().isInterrupted());
			});
			caller.start();
			assertTrue(poolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));

			caller.interrupt();
			caller.join(STILL_WAITING_MILLIS);
			assertTrue(caller.isAlive(), "an interrupt must not end the copy while a part is still being written");

			releasePoolPart.countDown();
			caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
			assertFalse(caller.isAlive());
		}
		assertNull(thrown.get());
		assertTrue(interruptKept.get(), "the caller's interrupt must be kept");
		assertEquals(1, dst.get(size - 1), "the pool's part was copied");
	}

	@Test
	void singleThreadCopierStartsNoThreads() throws Exception {
		final String prefix = "rdma-copy-single-";
		final int size = 4 * PART;
		try (final DataInput input = input(true); final var copier = new RdmaPayloadCopier(1, prefix)) {
			final var item = item(input, size);
			final byte[] unused = copy(copier, item, size);

			assertEquals(0, item.slices);
			assertEquals(0, liveThreads(prefix));
			assertTrue(copier.isTerminated());
		}
	}

	@Test
	void closeEndsThePoolThreads() throws Exception {
		final String prefix = "rdma-copy-close-";
		final int threads = 4;
		final int size = threads * PART;
		try (final DataInput input = input(true)) {
			final var copier = new RdmaPayloadCopier(threads, prefix);
			for (int i = 0; i < 3; i++) {
				final byte[] unused = copy(copier, item(input, size), size);
			}
			assertEquals(threads - 1, liveThreads(prefix), "the pool is bounded by the configured threads");

			copier.close();

			assertTrue(copier.isTerminated());
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
			while (liveThreads(prefix) > 0 && System.nanoTime() < deadline) {
				Thread.sleep(10);
			}
			assertEquals(0, liveThreads(prefix));
		}
	}

	@Test
	void splitCopyAfterCloseFailsInsteadOfWaiting() throws Exception {
		final int size = 2 * PART;
		try (final DataInput input = input(true)) {
			final var copier = new RdmaPayloadCopier(2, "rdma-copy-closed-");
			copier.close();

			assertThrows(RdmaPayloadCopier.StoppedException.class,
							() -> copier.copy(item(input, size), ByteBuffer.allocateDirect(size), size));
		}
	}

	@Test
	void shutdownStopsACopyWhosePoolPartIsBlocked() throws Exception {
		final int size = 2 * PART;
		final var poolPartCopying = new CountDownLatch(1);
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			poolPartCopying.countDown();
			// Ends only when shutdown interrupts the pool thread.
			new CountDownLatch(1).await();
			return fill(dst, (byte) 1);
		}));
		final var copier = new RdmaPayloadCopier(2, "rdma-copy-stop-");
		final var thrown = new AtomicReference<Throwable>();
		final Thread caller = startCopy(copier, item, size, thrown, new CountDownLatch(0));
		assertTrue(poolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));

		assertTrue(copier.shutdown());

		assertTrue(copier.isTerminated());
		caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
		assertFalse(caller.isAlive());
		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, thrown.get());
	}

	@Test
	void shutdownWaitsUntilTheBufferOfAStoppedCopyIsReleased() throws Exception {
		final int size = 2 * PART;
		final var poolPartCopying = new CountDownLatch(1);
		final var releaseBuffer = new CountDownLatch(1);
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			poolPartCopying.countDown();
			new CountDownLatch(1).await();
			return fill(dst, (byte) 1);
		}));
		final var copier = new RdmaPayloadCopier(2, "rdma-copy-release-", STILL_WAITING_MILLIS);
		final var thrown = new AtomicReference<Throwable>();
		final Thread caller = startCopy(copier, item, size, thrown, releaseBuffer);
		assertTrue(poolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));

		assertFalse(copier.shutdown(), "the stopped copy's caller still holds the buffer");
		assertTrue(copier.isTerminated(), "the pool's threads ended all the same");

		releaseBuffer.countDown();
		caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
		assertFalse(caller.isAlive());
		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, thrown.get());
		assertTrue(copier.shutdown());
	}

	@Test
	void shutdownReportsACopyThatHasNotEndedAndTheCopyIsStoppedWhenItDoes() throws Exception {
		final int size = 2 * PART;
		final var poolPartCopying = new CountDownLatch(1);
		final var releasePoolPart = new CountDownLatch(1);
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			poolPartCopying.countDown();
			awaitIgnoringInterrupts(releasePoolPart);
			return fill(dst, (byte) 1);
		}));
		final var copier = new RdmaPayloadCopier(2, "rdma-copy-late-", STILL_WAITING_MILLIS);
		final var thrown = new AtomicReference<Throwable>();
		final Thread caller = startCopy(copier, item, size, thrown, new CountDownLatch(0));
		assertTrue(poolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));

		assertFalse(copier.shutdown(), "a part that does not react to the interrupt is still copying");
		assertFalse(copier.isTerminated());

		releasePoolPart.countDown();
		caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
		assertFalse(caller.isAlive());
		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, thrown.get(),
						"every part was copied, but the copy ended after the shutdown began");
		assertTrue(copier.shutdown());
		assertTrue(copier.isTerminated());
	}

	@Test
	void shutdownFailsAPartThatHasNotStarted() throws Exception {
		final int size = 2 * PART;
		final var firstPoolPartCopying = new CountDownLatch(1);
		final var secondCallerPartCopied = new CountDownLatch(1);
		final var queuedPartRead = new AtomicBoolean();
		final DataItem first = Mockito.mock(DataItem.class);
		Mockito.when(first.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(first.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			firstPoolPartCopying.countDown();
			new CountDownLatch(1).await();
			return fill(dst, (byte) 1);
		}));
		final DataItem second = Mockito.mock(DataItem.class);
		Mockito.when(second.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> {
			final int count = fill(dst, (byte) 0);
			secondCallerPartCopied.countDown();
			return count;
		}));
		Mockito.when(second.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			queuedPartRead.set(true);
			return fill(dst, (byte) 1);
		}));
		// One pool thread: while it copies for the first payload, the second payload's part is queued.
		final var copier = new RdmaPayloadCopier(2, "rdma-copy-queued-");
		final var firstThrown = new AtomicReference<Throwable>();
		final var secondThrown = new AtomicReference<Throwable>();
		final Thread firstCaller = startCopy(copier, first, size, firstThrown, new CountDownLatch(0));
		assertTrue(firstPoolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));
		final Thread secondCaller = startCopy(copier, second, size, secondThrown, new CountDownLatch(0));
		assertTrue(secondCallerPartCopied.await(WAIT_SECONDS, TimeUnit.SECONDS));

		assertTrue(copier.shutdown());

		for (final Thread caller : new Thread[]{firstCaller, secondCaller
		}) {
			caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
			assertFalse(caller.isAlive());
		}
		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, firstThrown.get());
		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, secondThrown.get());
		assertFalse(queuedPartRead.get(), "a part that had not started must not copy after the shutdown");
	}

	@Test
	void interruptedShutdownStillWaitsForTheCopy() throws Exception {
		final int size = 2 * PART;
		final var poolPartCopying = new CountDownLatch(1);
		final var releasePoolPart = new CountDownLatch(1);
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.slice(eq(0L), anyLong())).thenAnswer(slice -> part(dst -> fill(dst, (byte) 0)));
		Mockito.when(item.slice(eq((long) PART), anyLong())).thenAnswer(slice -> part(dst -> {
			poolPartCopying.countDown();
			awaitIgnoringInterrupts(releasePoolPart);
			return fill(dst, (byte) 1);
		}));
		final var copier = new RdmaPayloadCopier(2, "rdma-copy-interrupted-close-");
		final var thrown = new AtomicReference<Throwable>();
		final Thread caller = startCopy(copier, item, size, thrown, new CountDownLatch(0));
		assertTrue(poolPartCopying.await(WAIT_SECONDS, TimeUnit.SECONDS));
		final var ended = new AtomicBoolean();
		final var interruptKept = new AtomicBoolean();
		final Thread closer = new Thread(() -> {
			Thread.currentThread().interrupt();
			ended.set(copier.shutdown());
			interruptKept.set(Thread.currentThread().isInterrupted());
		});
		closer.start();

		closer.join(STILL_WAITING_MILLIS);
		assertTrue(closer.isAlive(), "an interrupt must not end the shutdown while a part is still copying");

		releasePoolPart.countDown();
		closer.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
		assertFalse(closer.isAlive());
		assertTrue(ended.get());
		assertTrue(interruptKept.get(), "the closing thread's interrupt must be kept");
		caller.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, thrown.get());
	}

	/**
	 * Starts a copy on its own thread, as the driver's dispatcher makes it: what the copy throws is
	 * kept in {@code thrown}, and a stopped copy reports its buffer released once
	 * {@code releaseBuffer} opens.
	 */
	private static Thread startCopy(
					final RdmaPayloadCopier copier, final DataItem item, final int size,
					final AtomicReference<Throwable> thrown, final CountDownLatch releaseBuffer) {
		final Thread caller = new Thread(() -> {
			try {
				copier.copy(item, ByteBuffer.allocateDirect(size), size);
			} catch (final RdmaPayloadCopier.StoppedException e) {
				thrown.set(e);
				awaitIgnoringInterrupts(releaseBuffer);
				copier.stoppedCopyReleased();
			} catch (final Throwable t) {
				thrown.set(t);
			}
		});
		caller.start();
		return caller;
	}

	private static void awaitIgnoringInterrupts(final CountDownLatch latch) {
		boolean interrupted = false;
		while (true) {
			try {
				latch.await();
				break;
			} catch (final InterruptedException e) {
				interrupted = true;
			}
		}
		if (interrupted) {
			Thread.currentThread().interrupt();
		}
	}

	private interface PartRead {
		int read(ByteBuffer dst) throws Exception;
	}

	/** A slice whose {@code read} is {@code read}. */
	private static DataItem part(final PartRead read) throws IOException {
		final DataItem part = Mockito.mock(DataItem.class);
		Mockito.when(part.read(any(ByteBuffer.class))).thenAnswer((Answer<Integer>) invocation -> read.read(invocation.getArgument(0)));
		return part;
	}

	private static int fill(final ByteBuffer dst, final byte value) {
		final int count = dst.remaining();
		while (dst.hasRemaining()) {
			dst.put(value);
		}
		return count;
	}

	private static DataInput input(final boolean dedupable) throws IOException {
		return DataInput.instance(null, "7a42d9c483244167", RING_SIZE, 16, false, 0.0, dedupable);
	}

	private static DataInput ratioInput() throws IOException {
		return DataInput.instance(
						null, "7a42d9c483244167", new SizeInBytes(1 << 20), 16, false, 0.0, true,
						3.0, 128 * 1024, 0x0123456789abcdefL);
	}

	private static SliceCountingItem item(final DataInput input, final long size) {
		final var item = new SliceCountingItem(size);
		item.dataInput(input);
		return item;
	}

	/** Copies into a buffer larger than the payload and returns the payload. */
	private static byte[] copy(final RdmaPayloadCopier copier, final DataItem item, final int size) throws IOException {
		final ByteBuffer dst = ByteBuffer.allocateDirect(size + PART);
		copier.copy(item, dst, size);
		assertEquals(0, dst.position());
		assertEquals(size, dst.limit());
		final byte[] payload = new byte[size];
		dst.get(payload);
		return payload;
	}

	private static long liveThreads(final String prefix) {
		return Thread.getAllStackTraces().keySet().stream()
						.filter(thread -> thread.isAlive() && thread.getName().startsWith(prefix))
						.count();
	}

	private static final class SliceCountingItem extends DataItemImpl {

		int slices;

		SliceCountingItem(final long size) {
			super("obj", ITEM_OFFSET, size);
		}

		@Override
		public DataItemImpl slice(final long from, final long partSize) {
			slices++;
			return super.slice(from, partSize);
		}
	}

	// ---------- a preparation lane's copier ----------

	@Test
	void aStoppableCopierCopiesTheSameBytesInChunks() throws Exception {
		final int[] sizes = {PART - 1, PART, 3 * PART + 7
		};
		for (final int threads : new int[]{1, 2, 4
		}) {
			for (final int size : sizes) {
				try (final DataInput input = input(false);
								final var plain = new RdmaPayloadCopier(1, "unused-");
								final var stoppable = RdmaPayloadCopier.stoppable(threads, "rdma-lane-copy-")) {
					final ByteBuffer expected = ByteBuffer.allocateDirect(size);
					plain.copy(item(input, size), expected, size);
					final ByteBuffer actual = ByteBuffer.allocateDirect(size);
					final DataItem item = item(input, size);
					stoppable.copy(item, actual, size);
					assertEquals(size, actual.remaining());
					assertEquals(size, item.position(), "the item advanced by the copy");
					assertEquals(expected, actual, "threads=" + threads + " size=" + size);
				}
			}
		}
	}

	@Test
	void aStoppableOnePartCopyStopsAtItsNextChunkAndShutdownWaitsForItsRelease() throws Exception {
		final var reading = new CountDownLatch(1);
		final var proceed = new CountDownLatch(1);
		final AtomicInteger reads = new AtomicInteger();
		final DataItem item = Mockito.mock(DataItem.class);
		Mockito.when(item.read(Mockito.any(ByteBuffer.class))).thenAnswer(call -> {
			final ByteBuffer dst = call.getArgument(0);
			assertTrue(dst.remaining() <= PART, "a read asks for one chunk at most");
			reads.incrementAndGet();
			reading.countDown();
			proceed.await();
			final int count = dst.remaining();
			dst.position(dst.limit());
			return count;
		});
		final var copier = RdmaPayloadCopier.stoppable(1, "rdma-lane-copy-");
		final ByteBuffer dst = ByteBuffer.allocateDirect(3 * PART);
		final var thrown = new AtomicReference<Throwable>();
		final Thread caller = new Thread(() -> {
			try {
				copier.copy(item, dst, 3 * PART);
			} catch (final Throwable e) {
				thrown.set(e);
			}
		});
		caller.start();
		assertTrue(reading.await(10, TimeUnit.SECONDS));

		copier.signalStop();
		proceed.countDown();
		caller.join(TimeUnit.SECONDS.toMillis(10));

		assertInstanceOf(RdmaPayloadCopier.StoppedException.class, thrown.get());
		assertEquals(1, reads.get(), "it stopped at the first chunk's end");
		assertFalse(copier.awaitStop(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)), "the copy is counted until its buffer is released");
		copier.stoppedCopyReleased();
		assertTrue(copier.shutdown(), "released, so the stop ends");
	}

	@Test
	void aStoppedCopierRefusesAOnePartCopyAtOnce() throws Exception {
		final var copier = RdmaPayloadCopier.stoppable(1, "rdma-lane-copy-");
		copier.signalStop();
		final DataItem item = Mockito.mock(DataItem.class);

		assertThrows(RdmaPayloadCopier.StoppedException.class, () -> copier.copy(item, ByteBuffer.allocateDirect(PART), PART));

		Mockito.verify(item, Mockito.never()).read(Mockito.any(ByteBuffer.class));
		copier.stoppedCopyReleased();
		assertTrue(copier.shutdown());
	}

	@Test
	void theDefaultRoutesCopierStillIgnoresAStopInAOnePartCopy() throws Exception {
		final var copier = new RdmaPayloadCopier(1, "unused-");
		copier.signalStop();
		try (final DataInput input = input(false)) {
			final ByteBuffer dst = ByteBuffer.allocateDirect(PART);
			copier.copy(item(input, PART), dst, PART);
			assertEquals(PART, dst.remaining());
		}
		assertTrue(copier.shutdown(), "a copy on the calling thread alone is not tracked");
	}

	@Test
	void aChunksLimitCannotOverflowNearTheLargestBuffer() {
		assertEquals(Integer.MAX_VALUE,
						RdmaPayloadCopier.chunkLimit(Integer.MAX_VALUE - 10, Integer.MAX_VALUE));
		assertEquals(RdmaPayloadCopier.PART_BYTES,
						RdmaPayloadCopier.chunkLimit(0, Integer.MAX_VALUE));
		assertEquals(10, RdmaPayloadCopier.chunkLimit(5, 10));
	}
}

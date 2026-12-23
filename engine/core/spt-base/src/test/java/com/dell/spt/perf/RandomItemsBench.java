package com.dell.spt.perf;

import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.io.RandomItemInput;
import com.github.akurilov.commons.io.Input;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;

/**
 * Hand-written microbenchmark for {@code load-op-randomItems}: the client CPU and allocation that
 * picking a read's item costs, at random against in order. It runs as a plain program on the test
 * classpath, not as part of the test suite:
 *
 * <pre>
 * java -Xms4g -Xmx4g -cp &lt;test runtime classpath&gt; com.dell.spt.perf.RandomItemsBench \
 *     [items] [rounds] [roundMillis] [warmRounds] [threads,...]
 * </pre>
 *
 * <p>Arms, run interleaved within a case in a rotating order so machine drift hits all of them:
 * <ul>
 *   <li>{@code inOrder}: walks a loaded array and hands out the same objects again, a stand-in
 *       for a recycled read, which reuses its operation and item (it is not the recycle queue).
 *   <li>{@code randomPick}: a random index into the same array with no copy, the floor for random.
 *   <li>{@code random}: {@link RandomItemInput} as the engine runs it, a random pick plus the item copy.
 * </ul>
 *
 * <p>Every arm reads each item it hands out, so all of them pay the same memory access per item.
 * CPU time is each worker thread's own.
 *
 * <p>What it does not measure, so its numbers are a development aid and not a published figure:
 * <ul>
 *   <li>building the read operation: a random read builds a new one per item where recycle reuses
 *       one, and that cost lands in the operation builder;
 *   <li>the storage driver, the network, and the storage system, which dominate a real read;
 *   <li>loading the item list at the start of a step;
 *   <li>the recycle queue itself, which the {@code inOrder} arm stands in for;
 *   <li>the engine's threading: it picks on its generator thread under the generator's input lock, where
 *       the arms here run on 1, 8 or 32 threads of their own;
 *   <li>a real engine's heap, item names and sizes, which change the cache misses it sees.
 * </ul>
 */
public final class RandomItemsBench {

	private static final int BATCH = 4096;
	private static final String[] ARMS = {"inOrder", "randomPick", "random"
	};
	private static final List<GarbageCollectorMXBean> GC_BEANS = ManagementFactory.getGarbageCollectorMXBeans();
	private static final com.sun.management.ThreadMXBean THREADS = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
	/** Keeps the loops' results alive so the JIT can't drop the work; added once per round, not per pick. */
	private static final LongAdder SINK = new LongAdder();

	private record RoundResult(double cpuNsPerOp, double opsPerSec, double allocBytesPerOp, long gcMillis) {}

	private RandomItemsBench() {}

	public static void main(final String... args) throws Exception {
		final int itemCount = args.length > 0 ? Integer.parseInt(args[0]) : 1_000_000;
		final int rounds = args.length > 1 ? Integer.parseInt(args[1]) : 10;
		final long roundMillis = args.length > 2 ? Long.parseLong(args[2]) : 2000;
		final int warmRounds = args.length > 3 ? Integer.parseInt(args[3]) : 3;
		final int[] threadCounts = args.length > 4
						? Arrays.stream(args[4].split(",")).mapToInt(Integer::parseInt).toArray()
						: new int[]{1, 8, 32
						};

		final DataItem[] items = new DataItem[itemCount];
		for (int i = 0; i < itemCount; i++) {
			items[i] = new DataItemImpl("o" + Integer.toString(i, 36), i, 10_240, 0);
		}
		final RandomItemInput<DataItem> random = new RandomItemInput<>(arraySource(items));

		System.out.printf(Locale.ROOT, "items=%d rounds=%d roundMillis=%d warm=%d%n", itemCount, rounds, roundMillis, warmRounds);
		System.out.printf(Locale.ROOT, "%-8s %-11s %12s %14s %12s %8s%n",
						"threads", "arm", "cpu ns/op", "ops/s", "alloc B/op", "gc ms");
		for (final int threads : threadCounts) {
			for (int warm = 0; warm < warmRounds; warm++) {
				for (final String arm : ARMS) {
					round(arm, items, random, threads, roundMillis);
				}
			}
			final List<List<RoundResult>> results = new ArrayList<>();
			for (int a = 0; a < ARMS.length; a++) {
				results.add(new ArrayList<>());
			}
			for (int r = 0; r < rounds; r++) {
				for (int k = 0; k < ARMS.length; k++) {
					final int a = (r + k) % ARMS.length;
					results.get(a).add(round(ARMS[a], items, random, threads, roundMillis));
				}
			}
			for (int a = 0; a < ARMS.length; a++) {
				final List<RoundResult> rs = results.get(a);
				System.out.printf(Locale.ROOT, "%-8d %-11s %12.1f %14.0f %12.1f %8d%n",
								threads, ARMS[a],
								median(rs.stream().mapToDouble(RoundResult::cpuNsPerOp).toArray()),
								median(rs.stream().mapToDouble(RoundResult::opsPerSec).toArray()),
								median(rs.stream().mapToDouble(RoundResult::allocBytesPerOp).toArray()),
								rs.stream().mapToLong(RoundResult::gcMillis).sum());
			}
		}
		System.out.println(SINK.sum() == 42 ? "" : "done");
	}

	private static RoundResult round(
					final String arm, final DataItem[] items, final RandomItemInput<DataItem> random,
					final int threadCount, final long roundMillis) throws Exception {
		final long[] threadOps = new long[threadCount];
		final long[] threadCpu = new long[threadCount];
		final long[] threadAlloc = new long[threadCount];
		final Stop stop = new Stop();
		final CyclicBarrier start = new CyclicBarrier(threadCount + 1);
		final Thread[] workers = new Thread[threadCount];
		for (int i = 0; i < threadCount; i++) {
			final int index = i;
			workers[i] = new Thread(() -> {
				try {
					start.await();
					final long id = Thread.currentThread().threadId();
					final long allocBefore = THREADS.getThreadAllocatedBytes(id);
					final long cpuBefore = THREADS.getCurrentThreadCpuTime();
					final long ops = switch (arm) {
					case "inOrder" -> inOrderLoop(items, index, stop);
					case "randomPick" -> randomPickLoop(items, stop);
					default -> randomLoop(random, stop);
					};
					threadCpu[index] = THREADS.getCurrentThreadCpuTime() - cpuBefore;
					threadAlloc[index] = THREADS.getThreadAllocatedBytes(id) - allocBefore;
					threadOps[index] = ops;
				} catch (final Exception e) {
					throw new IllegalStateException(e);
				}
			}, "bench-" + i);
			workers[i].start();
		}
		final long gcBefore = gcMillis();
		final long startedAt = System.nanoTime();
		start.await();
		Thread.sleep(roundMillis);
		stop.now = true;
		for (final Thread worker : workers) {
			worker.join();
		}
		final double seconds = (System.nanoTime() - startedAt) / 1e9;
		final long ops = Arrays.stream(threadOps).sum();
		final long cpu = Arrays.stream(threadCpu).sum();
		final long alloc = Arrays.stream(threadAlloc).sum();
		return new RoundResult((double) cpu / ops, ops / seconds, (double) alloc / ops, gcMillis() - gcBefore);
	}

	/** Set once when a round's time is up; workers check it once per batch. */
	private static final class Stop {
		volatile boolean now;
	}

	/** Hands out the loaded objects in order, as recycle does with its reused operations. */
	private static long inOrderLoop(final DataItem[] items, final int offset, final Stop stop) {
		final List<DataItem> buffer = new ArrayList<>(BATCH);
		long ops = 0;
		int next = offset;
		long acc = 0;
		while (!stop.now) {
			buffer.clear();
			for (int i = 0; i < BATCH; i++) {
				buffer.add(items[next]);
				next = next + 1 == items.length ? 0 : next + 1;
			}
			acc += touchAll(buffer);
			ops += BATCH;
		}
		SINK.add(acc);
		return ops;
	}

	/** A random index with no copy: what random selection would cost without the item copy. */
	private static long randomPickLoop(final DataItem[] items, final Stop stop) {
		final List<DataItem> buffer = new ArrayList<>(BATCH);
		final ThreadLocalRandom rnd = ThreadLocalRandom.current();
		long ops = 0;
		long acc = 0;
		while (!stop.now) {
			buffer.clear();
			for (int i = 0; i < BATCH; i++) {
				buffer.add(items[rnd.nextInt(items.length)]);
			}
			acc += touchAll(buffer);
			ops += BATCH;
		}
		SINK.add(acc);
		return ops;
	}

	/** The engine's random input: a random pick and an independent copy per item. */
	private static long randomLoop(final RandomItemInput<DataItem> random, final Stop stop) {
		final List<DataItem> buffer = new ArrayList<>(BATCH);
		long ops = 0;
		long acc = 0;
		while (!stop.now) {
			buffer.clear();
			ops += random.get(buffer, BATCH);
			acc += touchAll(buffer);
		}
		SINK.add(acc);
		return ops;
	}

	/**
	 * Reads every picked item, as the engine does when it builds the item's read, so each arm pays
	 * the memory access for every item it hands out and not just for the last of a batch.
	 */
	private static long touchAll(final List<DataItem> buffer) {
		long acc = 0;
		for (int i = 0; i < buffer.size(); i++) {
			acc += buffer.get(i).offset();
		}
		return acc;
	}

	private static long gcMillis() {
		return GC_BEANS.stream().mapToLong(GarbageCollectorMXBean::getCollectionTime).sum();
	}

	private static double median(final double[] values) {
		final double[] sorted = values.clone();
		Arrays.sort(sorted);
		final int mid = sorted.length / 2;
		return sorted.length % 2 == 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
	}

	/** An in-memory source, so loading costs no parsing. */
	private static <I extends Item> Input<I> arraySource(final I[] items) {
		return new Input<>() {
			private int next;

			@Override
			public I get() {
				return next < items.length ? items[next++] : null;
			}

			@Override
			public int get(final List<I> buffer, final int limit) {
				int n = 0;
				while (n < limit && next < items.length) {
					buffer.add(items[next++]);
					n++;
				}
				return n;
			}

			@Override
			public long skip(final long count) {
				final long skipped = Math.min(count, items.length - next);
				next += (int) skipped;
				return skipped;
			}

			@Override
			public void reset() {
				next = 0;
			}

			@Override
			public void close() {}
		};
	}
}

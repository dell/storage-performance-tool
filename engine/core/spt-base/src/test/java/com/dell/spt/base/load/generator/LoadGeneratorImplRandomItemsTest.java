package com.dell.spt.base.load.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.io.RandomItemInput;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.OperationAssembler;
import com.dell.spt.base.item.op.OperationAssemblyResult;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.Output;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The generator loop driving a {@link RandomItemInput}, as a read with {@code load-op-randomItems} runs it. */
class LoadGeneratorImplRandomItemsTest {

	private static final int ITEMS = 10;
	private static final int COUNT_LIMIT = 500;
	private static final int BATCH_SIZE = 32;

	@Test
	void aCountLimitedRandomReadEndsWithEveryOperationFreshAndNothingToRecycle() throws Exception {
		final List<DataItem> loaded = new ArrayList<>();
		for (int i = 0; i < ITEMS; i++) {
			loaded.add(new DataItemImpl("item-" + i, i, 1024));
		}
		final var random = new RandomItemInput<>(listInput(loaded));
		final var output = new CollectingOutput();
		final var generator = new LoadGeneratorImpl<>(
						random, readAssembler(), List.of(), output, BATCH_SIZE, COUNT_LIMIT, 1000, false, false);
		try {
			generator.start();
			assertTrue(generator.await(10, TimeUnit.SECONDS), "a count-limited random read ends by itself");
			assertEquals(COUNT_LIMIT, generator.generatedOpCount());
			assertEquals(COUNT_LIMIT, output.received.size());
			assertTrue(generator.isNothingToRecycle(), "recycle is off: nothing waits to be replayed");

			final Set<String> names = output.received.stream().map(op -> op.item().name()).collect(Collectors.toSet());
			assertEquals(ITEMS, names.size(), "picks reach every loaded item");

			final Set<DataItem> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
			output.received.forEach(op -> distinct.add(op.item()));
			assertEquals(COUNT_LIMIT, distinct.size(), "every operation gets its own item object");
			loaded.forEach(item -> assertTrue(!distinct.contains(item), "loaded items are never handed out"));
		} finally {
			generator.close();
		}
	}

	private static OperationAssembler<DataItem, DataOperation<DataItem>> readAssembler() {
		return new OperationAssembler<>() {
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
							final List<DataItem> items, final List<DataOperation<DataItem>> operations) {
				for (final DataItem item : items) {
					operations.add(new DataOperationImpl<>(0, OpType.READ, item, "/bucket", null, null, List.of(), 0));
				}
				return new OperationAssemblyResult(items.size(), items.size());
			}

			@Override
			public void close() {}
		};
	}

	private static Input<DataItem> listInput(final List<DataItem> items) {
		return new Input<>() {
			private int next;

			@Override
			public DataItem get() {
				return next < items.size() ? items.get(next++) : null;
			}

			@Override
			public int get(final List<DataItem> buffer, final int limit) {
				int n = 0;
				while (n < limit && next < items.size()) {
					buffer.add(items.get(next++));
					n++;
				}
				return n;
			}

			@Override
			public long skip(final long count) {
				return 0;
			}

			@Override
			public void reset() {
				next = 0;
			}

			@Override
			public void close() {}
		};
	}

	private static final class CollectingOutput implements Output<DataOperation<DataItem>> {
		final List<DataOperation<DataItem>> received = new CopyOnWriteArrayList<>();

		@Override
		public boolean put(final DataOperation<DataItem> op) {
			if (op != null) {
				received.add(op);
			}
			return true;
		}

		@Override
		public int put(final List<DataOperation<DataItem>> buffer, final int from, final int to) {
			for (int i = from; i < to; i++) {
				received.add(buffer.get(i));
			}
			return to - from;
		}

		@Override
		public int put(final List<DataOperation<DataItem>> buffer) {
			return put(buffer, 0, buffer.size());
		}

		@Override
		public Input<DataOperation<DataItem>> getInput() {
			return null;
		}

		@Override
		public void close() {}
	}
}

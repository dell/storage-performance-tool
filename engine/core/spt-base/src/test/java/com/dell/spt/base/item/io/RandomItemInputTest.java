package com.dell.spt.base.item.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemFactoryImpl;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.ItemFactoryImpl;
import com.github.akurilov.commons.io.Input;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RandomItemInputTest {

	private static String lines(final int count) {
		final var sb = new StringBuilder();
		for (int i = 0; i < count; i++) {
			sb.append("/b/o").append(i).append(',').append(i).append(",10,0/0\n");
		}
		return sb.toString();
	}

	private static TrackingInput<DataItem> source(final String content) {
		return new TrackingInput<>(new CsvItemInput<>(
						new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)), new DataItemFactoryImpl<>()));
	}

	@Test
	void loadsEveryItemAndClosesTheSource() {
		final var src = source(lines(RandomItemInput.LOAD_BATCH_SIZE * 2 + 3));
		final var input = new RandomItemInput<>(src);
		assertEquals(RandomItemInput.LOAD_BATCH_SIZE * 2 + 3, input.size());
		assertTrue(src.closed, "the source is closed once loaded");
	}

	@Test
	void picksCoverEveryItemAndSpreadEvenly() {
		final int itemCount = 100;
		final int picks = 100_000;
		final var input = new RandomItemInput<>(source(lines(itemCount)));
		final Map<String, Integer> counts = new HashMap<>();
		final List<DataItem> buffer = new ArrayList<>();
		for (int done = 0; done < picks; done += 1000) {
			buffer.clear();
			assertEquals(1000, input.get(buffer, 1000));
			for (final DataItem item : buffer) {
				counts.merge(item.name(), 1, Integer::sum);
			}
		}
		assertEquals(itemCount, counts.size(), "every item is picked");
		final double expected = (double) picks / itemCount;
		for (final var entry : counts.entrySet()) {
			final double ratio = entry.getValue() / expected;
			assertTrue(ratio > 0.7 && ratio < 1.3, entry.getKey() + " was picked " + entry.getValue() + " times");
		}
	}

	@Test
	void neverReachesTheEndOfItsInput() {
		final var input = new RandomItemInput<>(source(lines(2)));
		final List<DataItem> buffer = new ArrayList<>();
		for (int i = 0; i < 50; i++) {
			assertEquals(64, input.get(buffer, 64));
		}
		assertEquals(50 * 64, buffer.size());
		assertEquals(2, input.size(), "picks never remove an item");
	}

	@Test
	void anItemHandedOutIsStillPickedAgain() {
		// A failed read must not take its object out of the pool: the next picks can choose it again.
		final var input = new RandomItemInput<>(source(lines(1)));
		final DataItem first = input.get();
		for (int i = 0; i < 10; i++) {
			assertEquals(first.name(), input.get().name());
		}
		assertEquals(1, input.size());
	}

	@Test
	void eachPickIsAnIndependentCopy() throws Exception {
		final var input = new RandomItemInput<>(source(lines(1)));
		final DataItem a = input.get();
		final DataItem b = input.get();
		assertNotSame(a, b);
		assertEquals(a.name(), b.name());
		assertEquals(a.offset(), b.offset());
		assertEquals(a.size(), b.size());
	}

	@Test
	void anUpdatedItemIsCopiedWithItsLayerHistory() {
		final var input = new RandomItemInput<>(source("/b/u,5,10,1/1\n"));
		final DataItem a = input.get();
		final DataItem b = input.get();
		assertNotSame(a, b);
		assertEquals(a.toString(), b.toString());
	}

	@Test
	void anItemThatIsNotDataIsHandedOutAsItIs() {
		final var src = new TrackingInput<Item>(new CsvItemInput<>(
						new ByteArrayInputStream("/b/p\n".getBytes(StandardCharsets.UTF_8)), new ItemFactoryImpl<>()));
		final var input = new RandomItemInput<>(src);
		assertSame(input.get(), input.get());
	}

	@Test
	void anEmptySourceFailsAndIsClosed() {
		final var src = source("");
		final var failure = assertThrows(IllegalConfigurationException.class, () -> new RandomItemInput<>(src));
		assertTrue(failure.getMessage().contains("at least one item on every engine"), failure.getMessage());
		assertTrue(failure.getMessage().contains("fewer test hosts"), failure.getMessage());
		assertTrue(src.closed);
	}

	@Test
	void aBadLineStillFailsTheRunAndClosesTheSource() {
		final var src = source(lines(3) + "not-an-item\n");
		assertThrows(RunTerminalException.class, () -> new RandomItemInput<>(src));
		assertTrue(src.closed);
	}

	@Test
	void aSourceThatReturnsNoItemsEndsTheLoad() {
		final var src = new TrackingInput<DataItem>(source(lines(1))) {
			private boolean served;

			@Override
			public int get(final List<DataItem> buffer, final int limit) {
				if (served) {
					return 0;
				}
				served = true;
				return super.get(buffer, limit);
			}
		};
		assertEquals(1, new RandomItemInput<>(src).size());
	}

	@Test
	void afterCloseThereIsNothingLeft() {
		final var input = new RandomItemInput<>(source(lines(2)));
		input.close();
		assertEquals(0, input.size());
		assertNull(input.get());
		assertThrows(EOFException.class, () -> input.get(new ArrayList<>(), 1));
	}

	@Test
	void skipAndResetKeepEveryItem() {
		final var input = new RandomItemInput<>(source(lines(3)));
		assertEquals(7, input.skip(7));
		input.reset();
		assertEquals(3, input.size());
		assertTrue(input.toString().startsWith("RandomItems("), input.toString());
	}

	/** Delegates to an input and records whether it was closed. */
	private static class TrackingInput<I extends Item> implements Input<I> {
		private final Input<I> delegate;
		boolean closed;

		TrackingInput(final Input<I> delegate) {
			this.delegate = delegate;
		}

		@Override
		public I get() {
			return delegate.get();
		}

		@Override
		public int get(final List<I> buffer, final int limit) {
			return delegate.get(buffer, limit);
		}

		@Override
		public long skip(final long count) {
			return delegate.skip(count);
		}

		@Override
		public void reset() {
			delegate.reset();
		}

		@Override
		public void close() throws Exception {
			closed = true;
			delegate.close();
		}
	}
}

package com.dell.spt.base.item.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemFactoryImpl;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.ItemFactoryImpl;
import com.dell.spt.base.item.PathItemImpl;
import com.github.akurilov.commons.io.Input;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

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
	void anItemThatIsNotDataIsRefused() {
		// Copying such an item isn't possible, and sharing one between operations in flight corrupts it.
		final var src = new TrackingInput<Item>(new CsvItemInput<>(
						new ByteArrayInputStream("/b/p\n".getBytes(StandardCharsets.UTF_8)), new ItemFactoryImpl<>()));
		final var failure = assertThrows(RunTerminalException.class, () -> new RandomItemInput<>(src));
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
		assertTrue(failure.getMessage().contains("reads data items only"), failure.getMessage());
		assertTrue(src.closed);
	}

	/** The entry node's check refuses only manifest rows; any other item is left to the engines' refusals. */
	@Test
	void theEntryNodeCheckRefusesOnlyAManifestRow() {
		RandomItemInput.refuseManifestRow(new PathItemImpl("/b/p"));
		RandomItemInput.refuseManifestRow(new DataItemImpl("/b/d", 0, 10, 0));
		RandomItemInput.refuseManifestRow(new IntegrityManifestDataItem("bucket", "key", 10, null));
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> RandomItemInput.refuseManifestRow(new IntegrityManifestDataItem("bucket", "a//b", 10, null)));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
	}

	@Test
	void aSubclassOfADataItemIsRefusedRatherThanCopiedAsItsParent() {
		final DataItem subclassed = new DataItemImpl("/b/s", 0, 10, 0) {};
		final var failure = assertThrows(
						RunTerminalException.class, () -> new RandomItemInput<>(listSource(List.of(subclassed))));
		assertTrue(failure.getMessage().contains("reads data items only"), failure.getMessage());
	}

	@Test
	void aManifestItemIsCopiedWithItsBucketVersionAndLayer() {
		final var nested = new IntegrityManifestDataItem("bucket-a", "dir/nested~key", 123, "");
		final var plain = new IntegrityManifestDataItem("bucket-b", "flat", 7, null);
		final var input = new RandomItemInput<DataItem>(listSource(List.of(nested, plain)));
		final List<DataItem> picks = new ArrayList<>();
		for (int i = 0; i < 20; i++) {
			assertEquals(64, input.get(picks, 64));
		}
		final Set<String> names = new HashSet<>();
		for (final DataItem pick : picks) {
			final var copy = assertInstanceOf(IntegrityManifestDataItem.class, pick);
			assertNotSame(nested, copy);
			assertNotSame(plain, copy);
			final var original = copy.name().equals(nested.name()) ? nested : plain;
			assertEquals(original.bucket(), copy.bucket());
			assertEquals(original.name(), copy.name());
			assertEquals(original.size(), copy.size());
			assertEquals(original.versionId(), copy.versionId());
			assertEquals(0, copy.offset());
			assertEquals(original.layer(), copy.layer());
			assertFalse(copy.isUpdated());
			names.add(copy.name());
		}
		assertEquals(Set.of("dir/nested~key", "flat"), names, "both rows are picked");
	}

	@Test
	void anUpdatedManifestItemIsRefused() {
		final var updated = new IntegrityManifestDataItem("bucket", "key", 10, null);
		updated.layer(1);
		final var failure = assertThrows(
						RunTerminalException.class, () -> new RandomItemInput<DataItem>(listSource(List.of(updated))));
		assertTrue(failure.getMessage().contains("updated manifest item"), failure.getMessage());
	}

	/**
	 * The request path built from a manifest key has no empty segments, so these keys would read, and
	 * cleanup delete, another key: {@code /invoice} would address {@code invoice}.
	 */
	@Test
	void aManifestKeyWithAnEmptySegmentIsRefused() {
		for (final String key : List.of("/invoice", "dir/", "a//b")) {
			final var row = new IntegrityManifestDataItem("bucket", key, 10, null);
			final var fine = new IntegrityManifestDataItem("bucket", "fine", 10, null);
			final var failure = assertThrows(
							RunTerminalException.class, () -> new RandomItemInput<DataItem>(listSource(List.of(fine, row))));
			assertEquals(IntegrityTerminalException.Category.INPUT, failure.category(), key);
			assertTrue(failure.getMessage().contains("starts or ends with \"/\" or contains \"//\""), failure.getMessage());
			assertFalse(failure.getMessage().contains(key), "the key isn't quoted: " + failure.getMessage());
		}
	}

	/** A read would measure the current version while cleanup deletes the listed one. */
	@Test
	void aVersionedManifestRowIsRefused() {
		final var current = new IntegrityManifestDataItem("bucket", "report", 10, "");
		final var versioned = new IntegrityManifestDataItem("bucket", "report", 10, "v1");
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> new RandomItemInput<DataItem>(listSource(List.of(current, versioned))));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertTrue(failure.getMessage().contains("version_id"), failure.getMessage());
	}

	/** A failure to close the source is kept with a load failure, not in its place. */
	@Test
	void aCloseFailureDoesNotHideTheLoadFailure() {
		final var closeFailure = new IllegalStateException("close failed");
		final var src = new TrackingInput<DataItem>(source(lines(1) + "not-an-item\n")) {
			@Override
			public void close() throws Exception {
				super.close();
				throw closeFailure;
			}
		};
		final var failure = assertThrows(RunTerminalException.class, () -> new RandomItemInput<>(src));
		assertTrue(src.closed);
		assertSame(closeFailure, failure.getSuppressed()[0]);
	}

	/** With nothing else failing, a close failure still fails the load. */
	@Test
	void aCloseFailureAloneIsThrown() {
		final var closeFailure = new IllegalStateException("close failed");
		final var src = new TrackingInput<DataItem>(source(lines(2))) {
			@Override
			public void close() throws Exception {
				super.close();
				throw closeFailure;
			}
		};
		assertSame(closeFailure, assertThrows(IllegalStateException.class, () -> new RandomItemInput<>(src)));
	}

	@Test
	void eachCopyKeepsItsDataInput() {
		// Item data verification reads the expected bytes through it.
		final DataInput dataInput = Mockito.mock(DataInput.class);
		final var plain = new DataItemImpl("/b/d", 0, 10, 0);
		plain.dataInput(dataInput);
		final var manifest = new IntegrityManifestDataItem("bucket", "m", 10, null);
		manifest.dataInput(dataInput);
		for (final DataItem item : List.<DataItem> of(plain, manifest)) {
			final var input = new RandomItemInput<>(listSource(List.of(item)));
			final DataItem copy = input.get();
			assertNotSame(item, copy);
			assertSame(dataInput, copy.dataInput());
		}
	}

	@Test
	void anEmptySourceFailsAndIsClosed() {
		final var src = source("");
		final var failure = assertThrows(RunTerminalException.class, () -> new RandomItemInput<>(src));
		assertEquals(IntegrityTerminalException.Category.INPUT, failure.category());
		assertEquals(RandomItemInput.EMPTY_SHARE_MESSAGE, failure.getMessage());
		assertTrue(failure.getMessage().contains("--test-hosts"), failure.getMessage());
		assertFalse(failure.getMessage().contains("Csv"), "the internal source isn't named: " + failure.getMessage());
		assertTrue(src.closed);
	}

	private static <I extends Item> Input<I> listSource(final List<I> items) {
		return new Input<>() {
			private int next;

			@Override
			public I get() {
				return next < items.size() ? items.get(next++) : null;
			}

			@Override
			public int get(final List<I> buffer, final int limit) {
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

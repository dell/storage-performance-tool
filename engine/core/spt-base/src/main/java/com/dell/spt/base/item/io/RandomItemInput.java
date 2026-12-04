package com.dell.spt.base.item.io;

import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.Item;
import com.github.akurilov.commons.io.Input;
import java.io.EOFException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Hands out items picked uniformly at random, with replacement, from a finite source that it loads
 * into memory once. It never reaches the end of its input: the step's time or count limit ends it.
 *
 * <p>Nothing is ever removed from the loaded items, so an item whose operation failed stays as
 * likely to be picked again as any other, and the reported failure rate is the storage's own.
 *
 * <p>Every pick is a copy of the loaded item, because operations in flight at the same time must not
 * share and change one item object. The copy is the one the mixed load step's read pool makes.
 *
 * @param <I> the item type
 */
public final class RandomItemInput<I extends Item> implements Input<I> {

	/** How many items each read of the source asks for while loading. */
	static final int LOAD_BATCH_SIZE = 4096;

	private final String sourceName;
	private volatile I[] items;

	/**
	 * Loads every item of {@code source}, then closes it.
	 *
	 * @throws IllegalConfigurationException if the source has no items
	 */
	@SuppressWarnings("unchecked")
	public RandomItemInput(final Input<I> source) {
		this.sourceName = String.valueOf(source);
		final List<I> loaded = new ArrayList<>();
		try {
			load(source, loaded);
		} finally {
			try {
				source.close();
			} catch (final Exception e) {
				throwUnchecked(e);
			}
		}
		if (loaded.isEmpty()) {
			// The list is dealt across the engines, so an engine can get nothing when it is shorter than their count.
			throw new IllegalConfigurationException(
							"load-op-randomItems needs at least one item on every engine, but " + sourceName
											+ " has none here: use an item list with at least as many items as engines, or fewer test hosts");
		}
		this.items = loaded.toArray((I[]) new Item[0]);
	}

	/** Reads the source to its end. An end-of-input ends the load; any other failure, a bad line say, is thrown. */
	private static <I extends Item> void load(final Input<I> source, final List<I> loaded) {
		try {
			while (true) {
				final int n = source.get(loaded, LOAD_BATCH_SIZE);
				if (n <= 0) {
					return;
				}
			}
		} catch (final Exception e) {
			if (!(e instanceof EOFException)) {
				throwUnchecked(e);
			}
		}
	}

	/** Number of items picks are made from. */
	public int size() {
		final I[] snapshot = items;
		return snapshot == null ? 0 : snapshot.length;
	}

	/** Returns a copy of a randomly picked item, or {@code null} once closed. */
	@Override
	public I get() {
		final I[] snapshot = items;
		if (snapshot == null) {
			return null;
		}
		return independentCopy(snapshot[ThreadLocalRandom.current().nextInt(snapshot.length)]);
	}

	/** Adds {@code limit} random picks to {@code buffer}; once closed, throws the end of input. */
	@Override
	public int get(final List<I> buffer, final int limit) {
		final I[] snapshot = items;
		if (snapshot == null) {
			throwUnchecked(new EOFException());
		}
		final ThreadLocalRandom random = ThreadLocalRandom.current();
		for (int i = 0; i < limit; i++) {
			buffer.add(independentCopy(snapshot[random.nextInt(snapshot.length)]));
		}
		return limit;
	}

	/** Picks are independent, so skipping some is the same as not making them. */
	@Override
	public long skip(final long count) {
		return count;
	}

	/** Picks are independent, so there is no position to go back to. */
	@Override
	public void reset() {}

	@Override
	public void close() {
		items = null;
	}

	@Override
	public String toString() {
		return "RandomItems(" + sourceName + ")";
	}

	/** Mirrors {@code PoolItemInput.randomItem()} in the mixed load step. */
	private I independentCopy(final I item) {
		if (item instanceof DataItemImpl dataItem) {
			final DataItemImpl copy;
			if (dataItem.isUpdated()) {
				copy = new DataItemImpl(dataItem.toString());
			} else {
				copy = new DataItemImpl(dataItem.name(), dataItem.offset(), dataItem.size(), dataItem.layer());
			}
			final var dataInput = dataItem.dataInput();
			if (dataInput != null) {
				copy.dataInput(dataInput);
			}
			@SuppressWarnings("unchecked")
			final I typedCopy = (I) copy;
			return typedCopy;
		}
		return item;
	}
}

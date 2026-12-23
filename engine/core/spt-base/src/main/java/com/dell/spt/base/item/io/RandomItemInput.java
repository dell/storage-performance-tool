package com.dell.spt.base.item.io;

import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;

import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.logging.Loggers;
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

	/** The public message for an engine whose share of the item list is empty. */
	static final String EMPTY_SHARE_MESSAGE = "this engine received no items for load-op-randomItems: add items, or pass fewer --test-hosts";

	private final String sourceName;
	private volatile I[] items;

	/**
	 * Loads every item of {@code source}, then closes it.
	 *
	 * @throws RunTerminalException if the source has no items, or an item this input can't copy faithfully
	 */
	@SuppressWarnings("unchecked")
	public RandomItemInput(final Input<I> source) {
		this.sourceName = String.valueOf(source);
		final List<I> loaded = new ArrayList<>();
		// A failure to close the source is added to a load failure rather than replacing it.
		try (source) {
			load(source, loaded);
		} catch (final Exception e) {
			throwUnchecked(e);
		}
		if (loaded.isEmpty()) {
			// The list is dealt across the engines, so an engine can get nothing when it is shorter than their count.
			// The entry node refuses that before any engine starts; this is the last guard. The source is named
			// only in the log: it is an engine-local temporary input.
			Loggers.ERR.debug("{}: no items to pick from at random", sourceName);
			throw new RunTerminalException(
							IntegrityTerminalException.Category.INPUT, EMPTY_SHARE_MESSAGE, null);
		}
		// Checked once over the whole list, so items a source adds in the call that ends it are checked too.
		for (final I item : loaded) {
			refuseUncopyable(item);
		}
		this.items = loaded.toArray((I[]) new Item[0]);
	}

	/**
	 * Refuses an item that {@link #independentCopy} can't copy with all its fields: anything but a plain
	 * data item or a manifest item that was never updated. Exact classes, so that a future subclass is
	 * refused rather than copied as its parent, which would drop its own fields.
	 *
	 * <p>Also refuses a manifest row whose read could address another object than the one cleanup
	 * deletes. The request path built from a key has no empty segments, so a key that starts or ends
	 * with {@code /} or holds {@code //} reads and deletes another key, as the mixed load step's read
	 * pool also refuses. A read sends a row's {@code version_id} only with versioning on, and a byte-range
	 * read never, while a DELETE always selects it: the read would measure the current version and
	 * cleanup delete the listed one.
	 */
	private static void refuseUncopyable(final Item item) {
		final Class<?> type = item.getClass();
		if (type == IntegrityManifestDataItem.class) {
			refuseManifestRow(item);
		} else if (type != DataItemImpl.class) {
			throw new RunTerminalException(
							IntegrityTerminalException.Category.CONFIGURATION,
							"load-op-randomItems reads data items only, not " + type.getSimpleName(),
							null);
		}
	}

	/**
	 * Refuses a canonical manifest row that {@link #refuseUncopyable} refuses; any other item passes. The
	 * entry node calls it on every item it distributes, so that a refused row fails the step before any
	 * engine starts reading its own share. Other items are left to the engines' own refusals.
	 */
	public static void refuseManifestRow(final Item item) {
		if (item instanceof IntegrityManifestDataItem manifestItem) {
			if (manifestItem.isUpdated()) {
				throw new RunTerminalException(
								IntegrityTerminalException.Category.CONFIGURATION,
								"load-op-randomItems can't read an updated manifest item",
								null);
			}
			final String key = manifestItem.name();
			if (key.startsWith("/") || key.endsWith("/") || key.contains("//")) {
				throw new RunTerminalException(
								IntegrityTerminalException.Category.INPUT,
								"a key in the items file starts or ends with \"/\" or contains \"//\", which "
												+ "load-op-randomItems (--random-objects) does not support",
								null);
			}
			if (manifestItem.versionId() != null && !manifestItem.versionId().isEmpty()) {
				throw new RunTerminalException(
								IntegrityTerminalException.Category.INPUT,
								"a row in the items file has a version_id, which load-op-randomItems (--random-objects) "
												+ "does not support; leave version_id empty to read current keys",
								null);
			}
		}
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

	/**
	 * A copy with every field an operation reads, of an item {@link #refuseUncopyable} accepted. A plain
	 * data item is copied as {@code PoolItemInput.randomItem()} in the mixed load step does; a manifest item
	 * keeps its bucket, version ID and layer. {@code selectionIndex} is left out on purpose: it is local to
	 * the mixed pool that sets it, and unused here.
	 */
	private I independentCopy(final I item) {
		final DataItemImpl copy;
		if (item instanceof IntegrityManifestDataItem manifestItem) {
			final var manifestCopy = new IntegrityManifestDataItem(
							manifestItem.bucket(), manifestItem.name(), manifestItem.size(), manifestItem.versionId());
			manifestCopy.layer(manifestItem.layer());
			copy = manifestCopy;
		} else if (item instanceof DataItemImpl dataItem) {
			copy = dataItem.isUpdated()
							? new DataItemImpl(dataItem.toString())
							: new DataItemImpl(dataItem.name(), dataItem.offset(), dataItem.size(), dataItem.layer());
		} else {
			throw new IllegalStateException("unexpected item type for load-op-randomItems: " + item.getClass().getName());
		}
		final var dataInput = ((DataItemImpl) item).dataInput();
		if (dataInput != null) {
			copy.dataInput(dataInput);
		}
		@SuppressWarnings("unchecked")
		final I typedCopy = (I) copy;
		return typedCopy;
	}
}

package com.dell.spt.load.step.mixed;

import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.Item;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Non-blocking item source for the {@link MixedLoadGenerator}.
 *
 * <p>Manages two item pools:
 * <ol>
 *   <li><b>Read pool</b> — immutable array of seed items populated at construction.
 *       {@link #randomItem()} returns a random item (thread-safe, no mutation).
 *       Used by GET and STAT operations only, so a mix without them can have an empty one.
 *   <li><b>Delete queue</b> — lock-free {@link ConcurrentLinkedQueue} fed by PUT completions when
 *       the mix has DELETE. It has no bound, so nothing may feed it in a mix without DELETE.
 *       {@link #pollDelete()} returns null immediately when empty (non-blocking).
 *       Used by DELETE operations.
 * </ol>
 *
 * @param <I> the item type
 */
public final class PoolItemInput<I extends Item> {

	private final I[] readPool;
	private final ConcurrentLinkedQueue<I> deleteQueue;

	/**
	 * Creates a pool with the given seed items as the read pool and an empty delete queue.
	 *
	 * @param seedItems items for the read pool, empty when the mix has no GET or STAT
	 */
	public PoolItemInput(final List<I> seedItems) {
		this(seedItems, null);
	}

	/**
	 * Creates a pool with seed items for the read pool and optional pre-populated delete queue items.
	 *
	 * @param seedItems    items for the read pool, empty when the mix has no GET or STAT
	 * @param deleteItems  items to pre-populate the delete queue (may be null or empty)
	 */
	@SuppressWarnings("unchecked")
	public PoolItemInput(final List<I> seedItems, final Collection<I> deleteItems) {
		if (seedItems == null) {
			throw new IllegalArgumentException("Seed items list must be non-null");
		}
		this.readPool = seedItems.toArray((I[]) new Item[0]);
		this.deleteQueue = new ConcurrentLinkedQueue<>();
		if (deleteItems != null) {
			this.deleteQueue.addAll(deleteItems);
		}
	}

	/**
	 * Returns a random item from the read pool. Thread-safe, never returns null.
	 *
	 * <p>This runs once per GET or STAT, so it doesn't check for an empty pool: a
	 * {@link MixedLoadGenerator} refuses GET or STAT over an empty pool when it is built.
	 *
	 * @throws IllegalArgumentException if the read pool is empty
	 */
	public I randomItem() {
		final I item = readPool[ThreadLocalRandom.current().nextInt(readPool.length)];
		if (item instanceof DataItemImpl) {
			final DataItemImpl dataItem = (DataItemImpl) item;
			final DataItemImpl independentItem;
			if (dataItem.isUpdated()) {
				independentItem = new DataItemImpl(dataItem.toString());
			} else {
				independentItem = new DataItemImpl(dataItem.name(), dataItem.offset(), dataItem.size(), dataItem.layer());
			}
			final var dataInput = dataItem.dataInput();
			if (dataInput != null) {
				independentItem.dataInput(dataInput);
			}
			@SuppressWarnings("unchecked")
			final I typedItem = (I) independentItem;
			return typedItem;
		}
		return item;
	}

	/** Number of items in the read pool. */
	public int readPoolSize() {
		return readPool.length;
	}

	/**
	 * Adds an item to the delete queue. Called when a PUT operation succeeds in a mix with DELETE.
	 * Thread-safe, non-blocking.
	 */
	public void addDeleteItem(final I item) {
		deleteQueue.offer(item);
	}

	/**
	 * Polls the next item from the delete queue. Returns null if the queue is empty.
	 * Thread-safe, non-blocking.
	 */
	public I pollDelete() {
		return deleteQueue.poll();
	}

	/** Current number of items waiting in the delete queue. */
	public int deleteQueueSize() {
		return deleteQueue.size();
	}
}

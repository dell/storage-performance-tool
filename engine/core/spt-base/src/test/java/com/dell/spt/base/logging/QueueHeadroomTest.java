package com.dell.spt.base.logging;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The check a wait's caller makes before it logs what the wait found: it never blocks. */
class QueueHeadroomTest {

	@Test
	void aQueueWithRoomHasHeadroom() {
		LogUtil.awaitQueuedEvents(10_000);
		assertTrue(LogUtil.hasQueueHeadroom());
	}

	@Test
	void aFullQueueHasNone() throws Exception {
		try (final var queue = new FullLogQueue()) {
			assertFalse(LogUtil.hasQueueHeadroom());
		}
		assertTrue(LogUtil.hasQueueHeadroom(), "the queue has room again once released");
	}
}

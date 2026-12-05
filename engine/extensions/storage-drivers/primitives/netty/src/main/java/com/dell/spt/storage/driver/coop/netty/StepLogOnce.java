package com.dell.spt.storage.driver.coop.netty;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Remembers which TLS messages a step has already logged, so that a message is written once per step
 * although one step builds several drivers (bucket provisioning, then the load) and an API-server JVM runs
 * many steps.
 *
 * <p>The state is one JVM-wide set of {@code (stepId, kind)} keys with least-recently-used eviction at
 * {@link #MAX_KEYS}: it never grows without bound, and a step only logs again after {@code MAX_KEYS} other
 * keys have been used since its own. Keys are step IDs, so steps with distinct IDs never share state.
 * Callers keep a per-driver flag in front of it so that a driver asks at most once per kind.
 */
final class StepLogOnce {

	/** The messages logged once per step. */
	enum Kind {
		/** The TLS stack line written after the SSL context is built. */
		TLS_STACK,
		/** The ERROR for a handshake refused under {@code pqcMode=require}. */
		PQC_REQUIRE_REFUSED,
	}

	static final int MAX_KEYS = 1024;

	private static final Map<Key, Boolean> SEEN = new LinkedHashMap<>(64, 0.75f, true) {
		@Override
		protected boolean removeEldestEntry(final Map.Entry<Key, Boolean> eldest) {
			return size() > MAX_KEYS;
		}
	};

	private record Key(String stepId, Kind kind) {}

	private StepLogOnce() {}

	/** Whether this is the first call for {@code stepId} and {@code kind}: the caller logs only then. */
	static boolean first(final String stepId, final Kind kind) {
		synchronized (SEEN) {
			return SEEN.put(new Key(stepId, kind), Boolean.TRUE) == null;
		}
	}

	/** The number of keys held; for tests. */
	static int size() {
		synchronized (SEEN) {
			return SEEN.size();
		}
	}
}

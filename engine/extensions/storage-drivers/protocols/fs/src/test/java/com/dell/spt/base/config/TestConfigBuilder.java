package com.dell.spt.base.config;

import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.impl.BasicConfig;

import java.util.HashMap;
import java.util.Map;

/**
 * Minimal test configuration builder for FS driver tests.
 * Provides only the paths used by the tests and FS driver:
 * - load-batch-size
 * - storage-driver-limit-concurrency
 * - storage-driver-threads
 * - storage-driver-limit-queue-input
 * - storage (namespace, auth, driver with limit and queue)
 */
public final class TestConfigBuilder {

	private static final String PATH_SEPARATOR = "-";

	public static Config config() {
		Map<String, Object> schema = createSchema();
		Map<String, Object> values = createDefaults();
		return new BasicConfig(PATH_SEPARATOR, schema, values);
	}

	private static Map<String, Object> createSchema() {
		Map<String, Object> schema = new HashMap<>();

		// load.batch.size
		Map<String, Object> load = new HashMap<>();
		Map<String, Object> batch = new HashMap<>();
		batch.put("size", Integer.class);
		load.put("batch", batch);
		schema.put("load", load);

		// storage subtree
		Map<String, Object> storage = new HashMap<>();
		storage.put("namespace", String.class);

		Map<String, Object> auth = new HashMap<>();
		auth.put("uid", String.class);
		auth.put("secret", String.class);
		auth.put("token", String.class);
		storage.put("auth", auth);

		Map<String, Object> limitQueue = new HashMap<>();
		limitQueue.put("input", Integer.class);

		Map<String, Object> limit = new HashMap<>();
		limit.put("concurrency", Integer.class);
		limit.put("queue", limitQueue);

		Map<String, Object> driver = new HashMap<>();
		driver.put("type", String.class);
		driver.put("threads", Integer.class);
		driver.put("limit", limit);

		storage.put("driver", driver);

		Map<String, Object> integrityInput = new HashMap<>();
		integrityInput.put("provenance", String.class);
		integrityInput.put("expectedProducerId", String.class);
		Map<String, Object> integrity = new HashMap<>();
		integrity.put("mode", String.class);
		integrity.put("algorithm", String.class);
		integrity.put("input", integrityInput);
		storage.put("integrity", integrity);

		// net.node.slice is referenced in some code paths; keep minimal
		Map<String, Object> netNode = new HashMap<>();
		netNode.put("slice", Boolean.class);
		Map<String, Object> net = new HashMap<>();
		net.put("node", netNode);
		storage.put("net", net);

		schema.put("storage", storage);

		Map<String, Object> dedupeSchema = new HashMap<>();
		dedupeSchema.put("ratio", Double.class);
		dedupeSchema.put("salt", Object.class);
		dedupeSchema.put("unit", String.class);
		Map<String, Object> itemDataSchema = new HashMap<>();
		itemDataSchema.put("dedupe", dedupeSchema);
		Map<String, Object> itemSchema = new HashMap<>();
		itemSchema.put("data", itemDataSchema);
		schema.put("item", itemSchema);

		return schema;
	}

	private static Map<String, Object> createDefaults() {
		Map<String, Object> values = new HashMap<>();

		Map<String, Object> load = new HashMap<>();
		Map<String, Object> batch = new HashMap<>();
		batch.put("size", 16); // may be overridden in tests
		load.put("batch", batch);
		values.put("load", load);

		Map<String, Object> dedupe = new HashMap<>();
		dedupe.put("ratio", 0.0);
		dedupe.put("salt", 0);
		dedupe.put("unit", "128KiB");
		Map<String, Object> itemData = new HashMap<>();
		itemData.put("dedupe", dedupe);
		Map<String, Object> item = new HashMap<>();
		item.put("data", itemData);
		values.put("item", item);

		Map<String, Object> storage = new HashMap<>();
		storage.put("namespace", "");

		Map<String, Object> auth = new HashMap<>();
		auth.put("uid", "");
		auth.put("secret", "");
		auth.put("token", "");
		storage.put("auth", auth);

		Map<String, Object> limitQueue = new HashMap<>();
		limitQueue.put("input", 128);

		Map<String, Object> limit = new HashMap<>();
		limit.put("concurrency", 4);
		limit.put("queue", limitQueue);

		Map<String, Object> driver = new HashMap<>();
		driver.put("type", "dummy-mock");
		driver.put("threads", 0);
		driver.put("limit", limit);

		storage.put("driver", driver);

		Map<String, Object> integrityInput = new HashMap<>();
		integrityInput.put("provenance", "none");
		integrityInput.put("expectedProducerId", "");
		Map<String, Object> integrity = new HashMap<>();
		integrity.put("mode", "none");
		integrity.put("algorithm", "sha256");
		integrity.put("input", integrityInput);
		storage.put("integrity", integrity);

		Map<String, Object> netNode = new HashMap<>();
		netNode.put("slice", false);
		Map<String, Object> net = new HashMap<>();
		net.put("node", netNode);
		storage.put("net", net);

		values.put("storage", storage);

		return values;
	}
}

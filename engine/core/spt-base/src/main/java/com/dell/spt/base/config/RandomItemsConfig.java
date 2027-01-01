package com.dell.spt.base.config;

import com.github.akurilov.confuse.Config;

/** Reads {@code load-op-randomItems}, the same way for the load generator and the entry node. */
public final class RandomItemsConfig {

	private RandomItemsConfig() {}

	/**
	 * Whether a step reads items picked at random. Off when the op schema predates the setting, or declares
	 * it but leaves it unset: configurations built in code from the merged schema don't set every key. Reads
	 * the raw value first, as {@link RangeReadConfig#fromLoad} does.
	 *
	 * @param opConfig the {@code load-op} subtree
	 */
	public static boolean enabled(final Config opConfig) {
		return opConfig.schema().containsKey("randomItems")
						&& opConfig.mapVal(null).get("randomItems") != null
						&& opConfig.boolVal("randomItems");
	}
}

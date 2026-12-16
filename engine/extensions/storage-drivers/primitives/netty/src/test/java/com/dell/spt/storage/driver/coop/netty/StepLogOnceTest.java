package com.dell.spt.storage.driver.coop.netty;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.storage.driver.coop.netty.StepLogOnce.Kind;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class StepLogOnceTest {

	@Test
	void eachStepAndKindIsFirstOnce() {
		final var stepA = uniqueStep("a");
		final var stepB = uniqueStep("b");
		assertTrue(StepLogOnce.first(stepA, Kind.TLS_STACK));
		assertFalse(StepLogOnce.first(stepA, Kind.TLS_STACK));
		assertTrue(StepLogOnce.first(stepB, Kind.TLS_STACK), "a second step in the same JVM logs too");
		assertFalse(StepLogOnce.first(stepB, Kind.TLS_STACK));
		assertTrue(StepLogOnce.first(stepA, Kind.PQC_REQUIRE_REFUSED), "kinds are independent");
		assertFalse(StepLogOnce.first(stepA, Kind.PQC_REQUIRE_REFUSED));
	}

	@Test
	void stateIsBoundedAndEvictsTheLeastRecentlyUsedStep() {
		final var old = uniqueStep("old");
		assertTrue(StepLogOnce.first(old, Kind.TLS_STACK));
		for (int i = 0; i < StepLogOnce.MAX_KEYS + 100; i++) {
			StepLogOnce.first(uniqueStep("filler-" + i), Kind.TLS_STACK);
			assertTrue(StepLogOnce.size() <= StepLogOnce.MAX_KEYS);
		}
		assertTrue(StepLogOnce.first(old, Kind.TLS_STACK), "an evicted step may log once more");
	}

	@Test
	void aRecentlyUsedStepSurvivesEviction() {
		final var live = uniqueStep("live");
		assertTrue(StepLogOnce.first(live, Kind.TLS_STACK));
		for (int i = 0; i < StepLogOnce.MAX_KEYS * 2; i++) {
			StepLogOnce.first(uniqueStep("other-" + i), Kind.TLS_STACK);
			if (i % (StepLogOnce.MAX_KEYS / 2) == 0) {
				assertFalse(StepLogOnce.first(live, Kind.TLS_STACK), "a running step keeps its key");
			}
		}
	}

	private static String uniqueStep(final String prefix) {
		return prefix + "-" + UUID.randomUUID();
	}
}

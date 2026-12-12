package com.dell.spt.base.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.junit.jupiter.api.Test;

class RunDedupeSaltsTest {

	@Test
	void theStepsOfOneRunGetDifferentDerivedSaltsEvenWithTheSameStepId() {
		final var salts = new RunDedupeSalts();
		final long first = salts.nextStepSalt(1L, 0L, "same-step");
		final long second = salts.nextStepSalt(1L, 0L, "same-step");
		assertNotEquals(first, second);
		assertEquals(1, salts.size());
	}

	@Test
	void aNewRunIdEvictsTheEarlierRun() {
		final var salts = new RunDedupeSalts();
		final long runA = salts.nextStepSalt(10L, 0L, "step");
		salts.nextStepSalt(20L, 0L, "step");
		assertEquals(1, salts.size());
		final long runAAgain = salts.nextStepSalt(10L, 0L, "step");
		assertEquals(1, salts.size());
		assertNotEquals(runA, runAAgain, "a run that was evicted starts a new salt sequence");
	}

	@Test
	void anExplicitRunSaltDerivesStepSaltsThatReproduceInAFreshRun() {
		final long run = 0xffffffffffffffffL;
		final var salts = new RunDedupeSalts();
		final long first = salts.nextStepSalt(5L, run, "a");
		final long second = salts.nextStepSalt(5L, run, "a");
		assertNotEquals(run, first, "the explicit value is the run salt, not the step salt");
		assertNotEquals(first, second);
		final var fresh = new RunDedupeSalts();
		assertEquals(first, fresh.nextStepSalt(6L, run, "a"));
		assertEquals(second, fresh.nextStepSalt(6L, run, "a"));
	}
}

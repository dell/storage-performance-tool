package com.dell.spt.base.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.junit.jupiter.api.Test;

class RunDedupeSaltsTest {

	@Test
	void theStepsOfOneRunGetDifferentDerivedSalts() {
		final var salts = new RunDedupeSalts();
		final long first = salts.nextStepSalt(1L, 0L);
		final long second = salts.nextStepSalt(1L, 0L);
		assertNotEquals(first, second);
		assertEquals(1, salts.size());
	}

	@Test
	void aNewRunIdEvictsTheEarlierRun() {
		final var salts = new RunDedupeSalts();
		final long runA = salts.nextStepSalt(10L, 0L);
		salts.nextStepSalt(20L, 0L);
		assertEquals(1, salts.size());
		final long runAAgain = salts.nextStepSalt(10L, 0L);
		assertEquals(1, salts.size());
		assertNotEquals(runA, runAAgain, "a run that was evicted starts a new salt sequence");
	}

	@Test
	void aStepWithItsOwnExplicitSaltDerivesFromItWithTheRunsCounterAfterAnEarlierStep() {
		final var salts = new RunDedupeSalts();
		final long first = salts.nextStepSalt(3L, 0x1111L);
		final long second = salts.nextStepSalt(3L, 0x2222L);
		assertEquals(DataDedupeConfig.stepSalt(0x1111L, 0), first);
		assertEquals(DataDedupeConfig.stepSalt(0x2222L, 1), second);
	}

	@Test
	void drawnSaltStepsOfOneRunShareTheDrawnSalt() {
		final var salts = new RunDedupeSalts();
		final long first = salts.nextStepSalt(4L, 0L);
		final long second = salts.nextStepSalt(4L, 0L);
		final long drawn = salts.drawnSaltOf(4L);
		assertEquals(DataDedupeConfig.stepSalt(drawn, 0), first);
		assertEquals(DataDedupeConfig.stepSalt(drawn, 1), second);
	}

	@Test
	void aNewRunStartsItsSequenceAgainWithTheSameExplicitSalt() {
		final var salts = new RunDedupeSalts();
		final long firstRun = salts.nextStepSalt(5L, 0x3333L);
		assertEquals(firstRun, new RunDedupeSalts().nextStepSalt(6L, 0x3333L));
		assertEquals(firstRun, salts.nextStepSalt(7L, 0x3333L));
	}

	@Test
	void anExplicitRunSaltDerivesStepSaltsThatReproduceInAFreshRun() {
		final long run = 0xffffffffffffffffL;
		final var salts = new RunDedupeSalts();
		final long first = salts.nextStepSalt(5L, run);
		final long second = salts.nextStepSalt(5L, run);
		assertNotEquals(run, first, "the explicit value is the run salt, not the step salt");
		assertNotEquals(first, second);
		final var fresh = new RunDedupeSalts();
		assertEquals(first, fresh.nextStepSalt(6L, run));
		assertEquals(second, fresh.nextStepSalt(6L, run));
	}
}

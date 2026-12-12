package com.dell.spt.base.data;

import com.dell.spt.base.logging.Loggers;
import java.util.HashMap;
import java.util.Map;

/**
 * The step salts of target ratio steps. Each target ratio step of a run takes the next value of the run's step
 * sequence, and its salt is derived from a run salt and that sequence number, so the steps of a run differ whatever
 * their ids. The run salt is the step's explicit salt if it sets one; otherwise it is the run's drawn salt,
 * drawn at the first step that needs it and shared by the run's other such steps. The same explicit salt in a
 * fresh run reproduces the same sequence. The engine runs one run at a time (RunServlet refuses a second), so the
 * registry keeps only the run it saw last: a new run id evicts every other run.
 */
public final class RunDedupeSalts {

	private static final class Run {
		private long drawnSalt;
		private long stepSeq;
	}

	private final Map<Long, Run> runs = new HashMap<>();

	/**
	 * The salt of the next step of {@code runId}. {@code explicitSalt} is 0 when the step sets none, and then the
	 * run's drawn salt is used.
	 */
	public synchronized long nextStepSalt(final long runId, final long explicitSalt) {
		var run = runs.get(runId);
		if (run == null) {
			runs.clear();
			run = new Run();
			runs.put(runId, run);
		}
		final long runSalt;
		if (explicitSalt != 0L) {
			runSalt = explicitSalt;
		} else {
			if (run.drawnSalt == 0L) {
				run.drawnSalt = DataDedupeConfig.drawRunSalt();
				Loggers.MSG.info(
								"Drew run salt {} for the target ratio steps of run {}; set item.data.dedupe.salt to it to reproduce them",
								DataDedupeConfig.formatSalt(run.drawnSalt), runId);
			}
			runSalt = run.drawnSalt;
		}
		return DataDedupeConfig.stepSalt(runSalt, run.stepSeq++);
	}

	synchronized int size() {
		return runs.size();
	}

	synchronized long drawnSaltOf(final long runId) {
		return runs.get(runId).drawnSalt;
	}
}

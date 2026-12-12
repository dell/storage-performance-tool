package com.dell.spt.base.data;

import java.util.HashMap;
import java.util.Map;

/**
 * The step salts of target ratio steps. A run has one run salt: the explicit salt if one is set, else a
 * random one drawn when the run's first step asks. Each step's salt is derived from the run salt, the step
 * id and the run's step sequence number, so two steps that share an id still differ, and the same run salt
 * in a fresh run reproduces the same sequence. The engine runs one run at a time (RunServlet refuses a
 * second), so the registry keeps only the run it saw last: a new run id evicts every other run.
 */
public final class RunDedupeSalts {

	private static final class Run {
		private final long salt;
		private long stepSeq;

		private Run(final long salt) {
			this.salt = salt;
		}
	}

	private final Map<Long, Run> runs = new HashMap<>();

	/** The salt of the next step of {@code runId}, derived from its run salt. */
	public synchronized long nextStepSalt(final long runId, final long explicitRunSalt, final String stepId) {
		var run = runs.get(runId);
		if (run == null) {
			runs.clear();
			run = new Run(explicitRunSalt != 0L ? explicitRunSalt : DataDedupeConfig.drawRunSalt());
			runs.put(runId, run);
		}
		return DataDedupeConfig.stepSalt(run.salt, stepId, run.stepSeq++);
	}

	synchronized int size() {
		return runs.size();
	}
}

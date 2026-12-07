package com.dell.spt.base.control.run;

import static com.dell.spt.base.Constants.KEY_STEP_ID;
import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;

import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import java.util.Map;
import javax.script.ScriptEngine;
import javax.script.ScriptException;
import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.Level;

public final class RunImpl implements Run {

	/**
	 * How long a failed run waits for its logged failure to be written, so that the step's
	 * {@code errors.log} holds it once the node reports the run failed.
	 */
	static final long FAILURE_LOG_WAIT_MILLIS = 5_000;

	private final String comment;
	private final String scenario;
	private final ScriptEngine scriptEngine;
	private final long runId;

	public RunImpl(final String comment, final String scenario, final ScriptEngine scriptEngine, final long runId) {
		this.comment = comment;
		this.scenario = scenario;
		this.scriptEngine = scriptEngine;
		this.runId = runId;
	}

	@Override
	public final long runId() {
		return runId;
	}

	@Override
	public final String comment() {
		return comment;
	}

	/**
	 * Runs the scenario. A scenario failure is not thrown and, unless it is a script failure, not
	 * logged either; a typed terminal failure is thrown. A node runs its scenario with
	 * {@link #runAndReturnFailure()} instead, so that its {@code /status} reports every failure as
	 * {@code FAILED}.
	 */
	@Override
	public final void run() {
		evaluate(false);
	}

	/**
	 * Runs the scenario as {@link #run()} does, but logs every failure and returns it: an engine
	 * started with a scenario then exits with a failure status, and a node keeps serving and reports
	 * the failure in its {@code /status}.
	 *
	 * @return the logged failure of the scenario, or {@code null} when it ran to its end
	 * @throws RunTerminalException for a typed terminal failure, as {@link #run()} does
	 */
	public Throwable runAndReturnFailure() {
		return evaluate(true);
	}

	private Throwable evaluate(final boolean logEveryFailure) {
		Loggers.SCENARIO.log(Level.INFO, scenario);
		try (final var scope = RunScope.open()) {
			scriptEngine.eval(scenario);
		} catch (final RuntimeException e) {
			final var cause = e.getCause();
			if (cause instanceof InterruptedException) {
				throwUnchecked(cause);
			}
			rethrowRunTerminal(e);
			if (logEveryFailure) {
				LogUtil.exception(Level.ERROR, e, "Scenario failed");
				LogUtil.awaitQueuedEvents(FAILURE_LOG_WAIT_MILLIS);
			}
			return e;
		} catch (final ScriptException e) {
			final var terminalCause = RunTerminalException.find(e);
			try (final var logCtx = stepLogContext(terminalCause)) {
				LogUtil.trace(
								Loggers.ERR,
								Level.ERROR,
								e,
								"\nScenario failed, line #{}, column #{}:\n{}",
								e.getLineNumber(),
								e.getColumnNumber(),
								e.getMessage());
			}
			LogUtil.awaitQueuedEvents(FAILURE_LOG_WAIT_MILLIS);
			if (terminalCause != null) {
				throw terminalCause;
			}
			return e;
		}
		return null;
	}

	private static void rethrowRunTerminal(final Throwable outer) {
		final var terminalCause = RunTerminalException.find(outer);
		if (terminalCause != null) {
			try (final var logCtx = stepLogContext(terminalCause)) {
				LogUtil.exception(Level.ERROR, terminalCause, "Scenario terminal failure");
			}
			LogUtil.awaitQueuedEvents(FAILURE_LOG_WAIT_MILLIS);
			throw terminalCause;
		}
	}

	/**
	 * The log context of the step a terminal failure names, so that it goes to that step's
	 * {@code errors.log}; an empty context for a failure that names no step.
	 */
	private static CloseableThreadContext.Instance stepLogContext(final RunTerminalException terminalCause) {
		final var stepId = terminalCause == null ? null : terminalCause.stepId();
		return stepId == null || stepId.isBlank()
						? CloseableThreadContext.putAll(Map.of())
						: CloseableThreadContext.put(KEY_STEP_ID, stepId);
	}
}

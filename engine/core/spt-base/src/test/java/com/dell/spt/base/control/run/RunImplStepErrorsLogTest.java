package com.dell.spt.base.control.run;

import static com.dell.spt.base.Constants.KEY_HOME_DIR;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.integrity.IntegrityTerminalException.Category;
import com.dell.spt.base.logging.Loggers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import javax.script.ScriptEngine;
import javax.script.ScriptException;
import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.RollingRandomAccessFileAppender;
import org.apache.logging.log4j.core.async.AsyncLoggerContext;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A run that ends on a step's terminal failure writes it to that step's {@code errors.log}, which
 * the CLI fetches with the step's results, and has written it by the time the failure reaches the
 * node's {@code /status}: the engine's loggers are asynchronous.
 */
class RunImplStepErrorsLogTest {

	@TempDir
	Path homeDir;

	@BeforeAll
	static void startTheLoggerContext() {
		// Started before home_dir points at a test's temp dir, as ErrorsLogBurstBudgetTest does
		assertNotNull(Loggers.ERR);
	}

	@Test
	void theLoggerContextIsAsynchronous() {
		assertInstanceOf(AsyncLoggerContext.class, ((Logger) Loggers.ERR).getContext());
	}

	@Test
	void aTerminalFailureIsInItsStepsErrorsLogWhenTheRunEnds() throws Exception {
		final var stepId = "errors-log-" + UUID.randomUUID();
		final var marker = "refusal-" + UUID.randomUUID();
		final var terminal = new RunTerminalException(
						Category.CONFIGURATION, stepId, "failed to open the target-bucket control client: " + marker,
						IllegalConfigurationException.publicFailure(marker));
		final var engine = mock(ScriptEngine.class);
		when(engine.eval("scenario")).thenThrow(new IllegalStateException("wrapper", terminal));
		assertStepErrorsLogHolds(stepId, marker, () -> new RunImpl("", "scenario", engine, 11L).runAndReturnFailure(),
						terminal);
	}

	@Test
	void aTerminalFailureThroughTheScriptEngineIsInItsStepsErrorsLogWhenTheRunEnds() throws Exception {
		final var stepId = "errors-log-script-" + UUID.randomUUID();
		final var marker = "refusal-" + UUID.randomUUID();
		final var terminal = new RunTerminalException(Category.EXECUTION, stepId, marker, null);
		final var engine = mock(ScriptEngine.class);
		when(engine.eval("scenario")).thenThrow(new ScriptException(new RuntimeException(terminal)));
		assertStepErrorsLogHolds(stepId, marker, () -> new RunImpl("", "scenario", engine, 12L).runAndReturnFailure(),
						terminal);
	}

	private void assertStepErrorsLogHolds(
					final String stepId,
					final String marker,
					final org.junit.jupiter.api.function.Executable run,
					final RunTerminalException terminal)
					throws Exception {
		try (final var ignored = CloseableThreadContext.put(KEY_HOME_DIR, homeDir.toString())) {
			assertSame(terminal, assertThrows(RunTerminalException.class, run));
		}
		// Read at once, as the CLI does once /status says FAILED: no wait here
		final var errFile = (RollingRandomAccessFileAppender) ((Logger) Loggers.ERR).getContext()
						.getConfiguration()
						.getAppender("errFile");
		final var file = Path.of(errFile.getManager().getFileName());
		assertTrue(
						file.endsWith(Path.of(stepId, "errors.log")),
						"the Errors logger writes to " + file + ", not the step's errors.log");
		final var text = Files.readString(file);
		assertTrue(text.contains(marker), "the step's errors.log does not hold the failure yet:\n" + text);
	}
}

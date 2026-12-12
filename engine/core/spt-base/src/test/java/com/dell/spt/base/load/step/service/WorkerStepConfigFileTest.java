package com.dell.spt.base.load.step.service;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.dell.spt.base.Constants;
import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.data.DataDedupeConfig;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.load.step.LoadStep;
import com.dell.spt.base.load.step.LoadStepFactory;
import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.load.step.linear.LinearLoadStepLocal;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManager;
import com.dell.spt.base.svc.Service;
import com.dell.spt.base.svc.ServiceUtil;
import com.github.akurilov.confuse.Config;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.CloseableThreadContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A worker's step service writes the step configuration it receives to that step's own {@code config.yaml}, the
 * file a worker serves at {@code GET /logs/<stepId>/Config}. The file is found by the path the CONFIG logger
 * writes to, so the test reads the file the engine wrote.
 */
class WorkerStepConfigFileTest {

	private static final String STEP_TYPE = "worker-config-file";

	@TempDir
	Path homeDir;

	@Test
	void theWorkerStepConfigGoesToTheStepsOwnConfigYaml() throws Exception {
		final var stepId = "worker-config-file-" + UUID.randomUUID();
		final var salt = DataDedupeConfig.formatSalt(DataDedupeConfig.stepSalt(0x1122334455667788L, 0));
		final Config config = TestConfigBuilder.config();
		config.val("load-step-id", stepId);
		config.val("run-id", 9L);
		config.val("item-data-dedupe-ratio", 3.0);
		config.val("item-data-dedupe-salt", salt);
		@SuppressWarnings("unchecked")
		final LoadStepFactory<LoadStep, ?> factory = mock(LoadStepFactory.class);
		when(factory.id()).thenReturn(STEP_TYPE);
		when(factory.createLocal(any(), anyList(), anyList(), any())).thenAnswer(call -> new LinearLoadStepLocal(
						call.getArgument(0), call.getArgument(1), call.getArgument(2), call.getArgument(3)));
		final List<Extension> extensions = List.of(factory);

		final Path file;
		try (var home = CloseableThreadContext.put(Constants.KEY_HOME_DIR, homeDir.toString());
						var util = mockStatic(ServiceUtil.class)) {
			util.when(() -> ServiceUtil.create(any(Service.class), anyInt())).thenReturn("rmi://localhost/test");
			util.when(() -> ServiceUtil.close(any(Service.class))).thenReturn("rmi://localhost/test");
			new LoadStepServiceImpl(51235, extensions, STEP_TYPE, config, List.of(), mock(MetricsManager.class));
			file = Path.of(FileManager.INSTANCE.logFileName(Loggers.CONFIG.getName(), stepId));
		}
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
		while (!holds(file, salt) && System.nanoTime() < deadline) {
			Thread.sleep(20);
		}
		assertTrue(holds(file, salt), "no step config.yaml with the received salt at " + file);
	}

	private static boolean holds(final Path file, final String salt) {
		try {
			return Files.exists(file) && Files.readString(file).contains(salt);
		} catch (final java.io.IOException partial) {
			return false;
		}
	}
}

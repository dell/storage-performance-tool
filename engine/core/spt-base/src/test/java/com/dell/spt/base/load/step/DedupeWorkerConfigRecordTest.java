package com.dell.spt.base.load.step;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.data.DataDedupeConfig;
import com.dell.spt.base.load.step.linear.LinearLoadStepLocal;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManager;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

/**
 * A worker that receives a step configuration with the entry's derived step salt records that salt, unchanged,
 * in the step's {@code config.yaml} and uses it as it is. The entry-side record is not covered here: it is made
 * when the step is constructed, before the entry derives the salt.
 */
class DedupeWorkerConfigRecordTest {

	@Test
	void aWorkerRecordsTheStepSaltItReceivesInItsConfigYaml() throws Exception {
		final var stepId = "dedupe-worker-record-" + UUID.randomUUID();
		final long receivedSalt = DataDedupeConfig.stepSalt(0x1122334455667788L, stepId, 0);
		final var config = TestConfigBuilder.config();
		config.val("load-step-id", stepId);
		config.val("run-id", 9L);
		config.val("item-data-dedupe-ratio", 3.0);
		config.val("item-data-dedupe-salt", DataDedupeConfig.formatSalt(receivedSalt));

		final var capture = new Capture(stepId);
		capture.start();
		final var logger = LoggerContext.getContext(false).getLogger(Loggers.CONFIG.getName());
		final Level previous = logger.getLevel();
		logger.addAppender(capture);
		logger.setLevel(Level.INFO);
		try {
			new LinearLoadStepLocal(config, List.of(), List.of(), mock(MetricsManager.class));
			assertTrue(capture.first.await(5, TimeUnit.SECONDS), "no step configuration was recorded");
		} finally {
			logger.removeAppender(capture);
			logger.setLevel(previous);
			capture.stop();
		}

		@SuppressWarnings("unchecked")
		final Map<String, Object> recorded = new YAMLMapper().readValue(capture.messages.get(0), Map.class);
		@SuppressWarnings("unchecked")
		final Map<String, Object> dedupe = (Map<String, Object>) ((Map<String, Object>) ((Map<String, Object>) recorded.get("item"))
						.get("data")).get("dedupe");
		final Object recordedSalt = dedupe.get("salt");
		final long recordedValue = recordedSalt instanceof Number number
						? number.longValue()
						: DataDedupeConfig.parseSalt(recordedSalt);
		assertEquals(receivedSalt, recordedValue);
	}

	private static final class Capture extends AbstractAppender {
		private final String marker;
		private final List<String> messages = new CopyOnWriteArrayList<>();
		private final java.util.concurrent.CountDownLatch first = new java.util.concurrent.CountDownLatch(1);

		Capture(final String marker) {
			super("dedupe-worker-record", null, null, true, Property.EMPTY_ARRAY);
			this.marker = marker;
		}

		@Override
		public void append(final LogEvent event) {
			final String message = event.getMessage().getFormattedMessage();
			if (message.contains(marker)) {
				messages.add(message);
				first.countDown();
			}
		}
	}
}

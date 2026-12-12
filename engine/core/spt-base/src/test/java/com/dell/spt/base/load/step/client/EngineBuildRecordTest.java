package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.buildinfo.EngineBuildInfoJson;
import com.dell.spt.base.buildinfo.EngineBuildInfoProvider;
import com.dell.spt.base.load.step.LoadStepManagerService;
import java.net.ConnectException;
import java.rmi.RemoteException;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Which nodes of a step answer with another build, and how the answer is classified. */
class EngineBuildRecordTest {

	private static final String NODE = "node-address.invalid";
	private static final String LOCAL = EngineBuildInfoJson.serialize(EngineBuildInfoProvider.global().snapshot());
	private static final String OTHER_VERSION = "{\"schema_version\":1,\"product\":\"spt-engine\",\"version\":\"0.0.1-other\","
					+ "\"revision\":\"other\",\"build_time\":\"2000-01-01T00:00:00Z\",\"development\":false,\"source_dirty\":null}";

	@Test
	void aRecordWithTheSameBuildFieldsNamesTheSameBuild() {
		assertTrue(EngineBuildInfoJson.sameBuild(LOCAL, LOCAL));
	}

	@Test
	void aRecordWithADifferentVersionNamesAnotherBuild() {
		assertFalse(EngineBuildInfoJson.sameBuild(LOCAL, OTHER_VERSION));
	}

	@Test
	void theBuildTimeAloneDoesNotNameAnotherBuild() {
		final var laterBuild = LOCAL.replaceFirst("\"build_time\":\"[^\"]*\"", "\"build_time\":\"2099-12-31T23:59:59Z\"");
		assertFalse(laterBuild.equals(LOCAL));
		assertTrue(EngineBuildInfoJson.sameBuild(LOCAL, laterBuild));
	}

	@Test
	void anAnswerThatIsNotJsonOrIsMissingNamesNoBuild() {
		assertFalse(EngineBuildInfoJson.sameBuild(LOCAL, "not json"));
		assertFalse(EngineBuildInfoJson.sameBuild(LOCAL, null));
	}

	@Test
	void aNodeWithTheSameBuildIsNotReported() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineVersion()).thenReturn(LOCAL);
		assertEquals(List.of(), LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> manager));
	}

	@Test
	void aNodeWithAnotherBuildIsReportedByAddress() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineVersion()).thenReturn(OTHER_VERSION);
		final var others = LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> manager);
		assertEquals(List.of(NODE + " (different build)"), others);
	}

	@Test
	void aNodeThatDoesNotKnowTheVersionCallIsReportedAsOlder() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineVersion()).thenThrow(new RemoteException(LoadStepManagerService.NO_ENGINE_VERSION));
		final var others = LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> manager);
		assertEquals(List.of(NODE + " (older SPT)"), others);
	}

	@Test
	void anyOtherFailureIsReportedAsNotReported() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineVersion()).thenThrow(new RemoteException("connect", new ConnectException("refused")));
		final var others = LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> manager);
		assertEquals(List.of(NODE + " (build not reported)"), others);
	}

	@Test
	void eachBuildFieldAloneNamesAnotherBuild() {
		for (final var field : List.of("product", "version", "revision", "development", "source_dirty")) {
			final var changed = LOCAL.replaceFirst("\"" + field + "\":[^,}]*", "\"" + field + "\":\"changed\"");
			assertFalse(changed.equals(LOCAL), field);
			assertFalse(EngineBuildInfoJson.sameBuild(LOCAL, changed), field);
		}
	}

	@Test
	void anAnswerThatIsNullEmptyOrNotSchemaOneIsReportedAsNotReported() throws Exception {
		final var answers = List.of(
						"",
						"null",
						"not json",
						LOCAL.replaceFirst("\"schema_version\":1", "\"schema_version\":2"));
		for (final var answer : answers) {
			final var manager = mock(LoadStepManagerService.class);
			when(manager.engineVersion()).thenReturn(answer);
			assertEquals(List.of(NODE + " (build not reported)"),
							LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> manager), answer);
		}
		final var missing = mock(LoadStepManagerService.class);
		assertEquals(List.of(NODE + " (build not reported)"),
						LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> missing));
	}

	@Test
	void aStopDuringTheBuildCheckNamesTheStep() {
		final var manager = mock(LoadStepManagerService.class);
		Thread.currentThread().interrupt();
		try {
			final var failure = assertThrows(InterruptedException.class,
							() -> LoadStepClientBase.nodesOnOtherBuilds("step", List.of(NODE), node -> manager));
			assertEquals("step: stopped while starting the step on node " + NODE, failure.getMessage());
		} finally {
			Thread.interrupted();
		}
	}
}

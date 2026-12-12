package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.load.step.LoadStepManagerService;
import com.github.akurilov.confuse.Config;
import java.net.ConnectException;
import java.rmi.RemoteException;
import java.rmi.ServerException;
import java.rmi.UnmarshalException;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Which nodes of a step may refuse a target dedupe ratio, and how the refusal reads. */
class RatioCapabilityRefusalTest {

	private static final String STEP_ID = "ratio-capability";
	private static final String NODE = "node-address.invalid";
	private static final String OTHER_NODE = "other-address.invalid";

	private static Config config(final double ratio) {
		final Config config = TestConfigBuilder.config();
		config.val("item-data-dedupe-ratio", ratio);
		return config;
	}

	private static LoadStepClientBase.StepManagers managerOf(final LoadStepManagerService manager) {
		return node -> manager;
	}

	private static String refusal(final LoadStepManagerService manager, final List<String> nodes) {
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> LoadStepClientBase.refuseUnsupportedRatio(
										STEP_ID, List.of(config(3.0)), nodes, managerOf(manager)));
		assertEquals(IntegrityTerminalException.Category.CONFIGURATION, failure.category());
		assertEquals(STEP_ID, failure.stepId());
		return failure.getMessage();
	}

	@Test
	void aWorkerWhoseCapabilitiesCallIsUnknownRefusesTheStep() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineCapabilities()).thenThrow(
						new ServerException("unknown", new UnmarshalException("unrecognized method hash: 0x1")));
		final var message = refusal(manager, List.of(NODE));
		assertEquals(
						"Step ratio-capability: item.data.dedupe.ratio=3.0 needs every engine to support "
										+ "item.data.dedupe.ratio/1 (SPT 5.18 or later); 1 of 2 engines does not. "
										+ "Run the same SPT version on the entry and every worker, or remove the ratio.",
						message);
		assertFalse(message.contains(NODE), message);
	}

	@Test
	void theDefaultOfTheCapabilitiesCallRefusesTheStep() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineCapabilities()).thenThrow(new RemoteException(LoadStepManagerService.NO_ENGINE_CAPABILITIES));
		assertTrue(refusal(manager, List.of(NODE)).contains("1 of 2 engines does not"));
	}

	@Test
	void twoLackingEnginesDoNot() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineCapabilities()).thenThrow(new RemoteException(LoadStepManagerService.NO_ENGINE_CAPABILITIES));
		assertTrue(refusal(manager, List.of(NODE, OTHER_NODE)).contains("2 of 3 engines do not"));
	}

	@Test
	void aWorkerWithoutTheRatioCapabilityRefusesTheStep() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineCapabilities()).thenReturn(Set.of("item.data.dedupe.salt/1"));
		assertTrue(refusal(manager, List.of(NODE)).contains("1 of 2 engines does not"));
	}

	@Test
	void theCountIncludesEveryEngineAndTheMessageNamesNoAddress() throws Exception {
		final var supporting = mock(LoadStepManagerService.class);
		when(supporting.engineCapabilities()).thenReturn(Set.of(LoadStepManagerService.CAPABILITY_DEDUPE_RATIO));
		final var lacking = mock(LoadStepManagerService.class);
		when(lacking.engineCapabilities()).thenThrow(new RemoteException(LoadStepManagerService.NO_ENGINE_CAPABILITIES));
		final LoadStepClientBase.StepManagers managers = node -> node.equals(OTHER_NODE) ? lacking : supporting;
		final var failure = assertThrows(
						RunTerminalException.class,
						() -> LoadStepClientBase.refuseUnsupportedRatio(
										STEP_ID, List.of(config(3.0)), List.of(NODE, OTHER_NODE), managers));
		assertTrue(failure.getMessage().contains("1 of 3 engines does not"), failure.getMessage());
		assertFalse(failure.getMessage().contains(OTHER_NODE), failure.getMessage());
	}

	@Test
	void aWorkerWithTheRatioCapabilityAllowsTheStep() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineCapabilities()).thenReturn(Set.of(LoadStepManagerService.CAPABILITY_DEDUPE_RATIO));
		assertDoesNotThrow(() -> LoadStepClientBase.refuseUnsupportedRatio(
						STEP_ID, List.of(config(3.0)), List.of(NODE), managerOf(manager)));
	}

	@Test
	void anyOtherFailureOfTheCallIsNotTheOlderWorkerMessage() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		when(manager.engineCapabilities()).thenThrow(new RemoteException("connect", new ConnectException("refused")));
		final Throwable failure = assertThrows(
						RemoteException.class,
						() -> LoadStepClientBase.refuseUnsupportedRatio(
										STEP_ID, List.of(config(3.0)), List.of(NODE), managerOf(manager)));
		assertFalse(failure instanceof RunTerminalException);
		assertTrue(failure.getCause() instanceof ConnectException, failure.toString());
	}

	@Test
	void aStepWithoutARatioMakesNoCapabilityCall() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		assertDoesNotThrow(() -> LoadStepClientBase.refuseUnsupportedRatio(
						STEP_ID, List.of(config(0.0)), List.of(NODE), managerOf(manager)));
		verifyNoInteractions(manager);
	}

	@Test
	void aSubStepWhoseEffectiveRatioIsZeroNeedsNoCapability() throws Exception {
		final var manager = mock(LoadStepManagerService.class);
		assertDoesNotThrow(() -> LoadStepClientBase.refuseUnsupportedRatio(
						STEP_ID, List.of(config(0.0), config(0.0)), List.of(NODE), managerOf(manager)));
		verifyNoInteractions(manager);
	}

	@Test
	void aRatioInAnyEffectiveSubStepIsNeeded() {
		assertTrue(LoadStepClientBase.neededDedupeRatio(List.of(config(0.0), config(3.0))).isPresent());
		assertTrue(LoadStepClientBase.neededDedupeRatio(List.of(config(0.0))).isEmpty());
	}
}

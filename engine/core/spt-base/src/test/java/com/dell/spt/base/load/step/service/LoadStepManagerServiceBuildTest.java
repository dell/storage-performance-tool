package com.dell.spt.base.load.step.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

import com.dell.spt.base.buildinfo.EngineBuildInfoJson;
import com.dell.spt.base.buildinfo.EngineBuildInfoProvider;
import com.dell.spt.base.load.step.LoadStepManagerService;
import java.util.Set;
import org.junit.jupiter.api.Test;

class LoadStepManagerServiceBuildTest {

	@Test
	void theEngineAdvertisesTheRatioCapability() {
		final var impl = mock(LoadStepManagerServiceImpl.class, CALLS_REAL_METHODS);
		assertEquals(Set.of(LoadStepManagerService.CAPABILITY_DEDUPE_RATIO), impl.engineCapabilities());
	}

	@Test
	void theEngineVersionIsAReadableRecordOfThisBuild() {
		final var impl = mock(LoadStepManagerServiceImpl.class, CALLS_REAL_METHODS);
		final var version = impl.engineVersion();
		assertTrue(EngineBuildInfoJson.readable(version), version);
		assertTrue(
						EngineBuildInfoJson.sameBuild(
										EngineBuildInfoJson.serialize(EngineBuildInfoProvider.global().snapshot()), version),
						version);
	}
}

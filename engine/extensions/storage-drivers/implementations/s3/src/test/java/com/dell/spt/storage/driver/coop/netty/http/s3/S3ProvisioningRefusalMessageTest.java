package com.dell.spt.storage.driver.coop.netty.http.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.integrity.IntegrityTerminalException.Category;
import com.dell.spt.base.storage.driver.bucket.TargetBucketProvisioning;
import com.github.akurilov.confuse.Config;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A setting the S3 driver refuses while the target-bucket control client is built: the run's
 * public failure names a vetted refusal, and never quotes a configured endpoint.
 */
class S3ProvisioningRefusalMessageTest {

	private static final List<Extension> EXTENSIONS = List.of(new S3StorageDriverExtension<>());

	private static Config stepConfig(final String stepId, final boolean ssl) {
		final Config config = S3StorageDriverTest.baseConfig(false, 1, false, null, "127.0.0.1");
		config.val("storage-driver-type", new S3StorageDriverExtension<>().id());
		config.val("storage-net-ssl-enabled", ssl);
		config.val("storage-net-timeoutMilliSec", 1_000);
		config.val("storage-targetBucket-provision", true);
		config.val("storage-auth-file", null);
		config.val("load-op-type", "create");
		config.val("item-type", "data");
		config.val("item-output-path", "/bench");
		config.val("item-input-path", null);
		config.val("item-input-file", null);
		config.val("load-step-id", stepId);
		return config;
	}

	@Test
	void anOpenSslProviderRefusalIsNamed() {
		final var stepId = "provisioning-openssl";
		final var config = stepConfig(stepId, true);
		config.val("storage-net-ssl-provider", "OPENSSL");
		final var failure = assertThrows(
						RunTerminalException.class, () -> TargetBucketProvisioning.provision(stepId, config, null, EXTENSIONS));
		assertEquals(Category.CONFIGURATION, failure.category());
		assertEquals(stepId, failure.stepId());
		assertEquals(
						"failed to open the target-bucket control client: storage.net.ssl.provider=OPENSSL is not supported"
										+ " because the bundle does not ship netty-tcnative; use storage.net.ssl.provider=JDK",
						failure.getMessage());
	}

	@Test
	void aRefusedEndpointWithCredentialsIsNotQuoted() {
		final var stepId = "provisioning-endpoint";
		final var config = stepConfig(stepId, false);
		config.val("storage-net-endpoint-selection", "round-robin");
		config.val("storage-net-endpoint-connect-timeoutMilliSec", 1_000);
		config.val("storage-net-node-addrs", List.of("user:topsecret@10.0.0.1:9000"));
		final var failure = assertThrows(
						RunTerminalException.class, () -> TargetBucketProvisioning.provision(stepId, config, null, EXTENSIONS));
		assertEquals(Category.CONFIGURATION, failure.category());
		// The log message keeps the endpoint; the public one must not
		assertTrue(failure.getCause().getMessage().contains("topsecret"), failure.getCause().getMessage());
		assertFalse(failure.getMessage().contains("topsecret"), failure.getMessage());
		assertFalse(failure.getMessage().contains("10.0.0.1"), failure.getMessage());
		assertEquals(
						"failed to open the target-bucket control client: IPv6 endpoints in storage.net.node.addrs are not"
										+ " supported by storage.net.endpoint.selection",
						failure.getMessage());
	}
}

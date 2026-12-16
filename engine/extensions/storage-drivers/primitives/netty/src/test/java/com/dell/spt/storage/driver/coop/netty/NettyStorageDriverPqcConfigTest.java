package com.dell.spt.storage.driver.coop.netty;

import static com.dell.spt.base.Constants.APP_NAME;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.storage.driver.StorageDriverBase;
import com.dell.spt.storage.driver.coop.netty.mock.NettyStorageDriverMock;
import com.github.akurilov.commons.collection.TreeUtil;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;
import com.github.akurilov.confuse.impl.BasicConfig;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import java.security.Provider;
import java.security.Security;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

@SuppressWarnings("unchecked")
class NettyStorageDriverPqcConfigTest {

	private static final String TEST_SEED = "7a42d9c483244167";
	private static final String MISSING_JSSE_PROVIDER = "NoSuchJsseProvider";
	private static final String JSSE_PROVIDER_WARNING_FRAGMENT = "PQC TLS provider";
	private static final String NAMED_GROUPS_WARNING_FRAGMENT = "failed to apply SSL named groups";

	@Test
	void unavailableConfiguredTransportReportsLinkageCauseAndAllowsRegistryRestore() {
		final var config = storageConfig("off", "");
		config.val("net-ssl-enabled", false);
		config.val("net-transport", "nio");
		final var registry = NettyStorageDriver.IO_EXECUTOR_IMPLS;
		final var original = registry.put(NettyStorageDriver.Transport.NIO, "missing.test.EventLoopGroup");
		try {
			final var failure = assertThrows(LinkageError.class, () -> newDriver(config));
			assertTrue(failure.getCause() instanceof ClassNotFoundException);
			assertTrue(failure.getMessage().contains("Netty transport"));
		} finally {
			registry.put(NettyStorageDriver.Transport.NIO, original);
		}
		assertEquals(original, registry.get(NettyStorageDriver.Transport.NIO));
	}

	@Test
	void requireModeMissingJsseProviderFailsFast() {
		final var storageConfig = storageConfig("require", MISSING_JSSE_PROVIDER);
		assertThrows(IllegalConfigurationException.class, () -> newDriver(storageConfig));
	}

	@Test
	void resolveBcjsseAliasCreatesProviderWithoutGlobalRegistration() throws Exception {
		final var resolverMethod = NettyStorageDriverBase.class.getDeclaredMethod("resolveJsseProvider", String.class);
		resolverMethod.setAccessible(true);
		final var provider = (Provider) resolverMethod.invoke(null, "BCJSSE");
		assertNotNull(provider, "BCJSSE alias should resolve to a provider instance");
		assertEquals("BCJSSE", provider.getName());
		assertNotNull(provider.getService("SSLContext", "TLS"));
	}

	@Test
	void resolveBcjsseClassNameCreatesProviderWithoutGlobalRegistration() throws Exception {
		final var resolverMethod = NettyStorageDriverBase.class.getDeclaredMethod("resolveJsseProvider", String.class);
		resolverMethod.setAccessible(true);
		final var provider = (Provider) resolverMethod.invoke(null, "org.bouncycastle.jsse.provider.BouncyCastleJsseProvider");
		assertNotNull(provider, "BCJSSE class name should resolve to a provider instance");
		assertEquals("BCJSSE", provider.getName());
		assertNotNull(provider.getService("SSLContext", "TLS"));
	}

	@Test
	void bcJsseProviderBuildsRealNettyJdkSslContext() throws Exception {
		final var resolverMethod = NettyStorageDriverBase.class.getDeclaredMethod("resolveJsseProvider", String.class);
		resolverMethod.setAccessible(true);
		final var provider = (Provider) resolverMethod.invoke(null, "BCJSSE");
		assertNotNull(provider);
		final var sslCtx = SslContextBuilder
						.forClient()
						.trustManager(InsecureTrustManagerFactory.INSTANCE)
						.sslProvider(SslProvider.JDK)
						.sslContextProvider(provider)
						.protocols("TLSv1.3", "TLSv1.2")
						.ciphers(List.of())
						.build();
		assertNotNull(sslCtx);
	}

	@Test
	void preferModeMissingJsseProviderFallsBackAndLogsWarning() throws Exception {
		final var capture = attachCapture();
		try {
			final var storageConfig = storageConfig("prefer", MISSING_JSSE_PROVIDER);
			try (final var driver = newDriver(storageConfig)) {
				assertNotNull(sslContext(driver));
			}
			assertTrue(
							capture.awaitMessageContaining(JSSE_PROVIDER_WARNING_FRAGMENT, 1000),
							"prefer mode should warn and fall back when JSSE provider is unavailable");
		} finally {
			detachCapture(capture);
		}
	}

	@Test
	void offModeIgnoresMissingJsseProviderWithoutWarning() throws Exception {
		final var capture = attachCapture();
		try {
			final var storageConfig = storageConfig("off", MISSING_JSSE_PROVIDER);
			assertDoesNotThrow(() -> {
				try (final var driver = newDriver(storageConfig)) {
					assertNotNull(sslContext(driver));
				}
			});
			capture.drain();
			assertEquals(
							0,
							capture.countMessagesContaining(JSSE_PROVIDER_WARNING_FRAGMENT),
							"off mode should not attempt PQC provider resolution");
		} finally {
			detachCapture(capture);
		}
	}

	@Test
	void preferModeDoesNotMutateJvmGlobalProviderOrder() throws Exception {
		final var providersBefore = providerNames();
		try (final var driver = newDriver(storageConfig("prefer", MISSING_JSSE_PROVIDER))) {
			assertNotNull(driver);
		}
		assertEquals(providersBefore, providerNames());
	}

	@Test
	void negotiatedTlsLogContainsProtocolAndCipher() throws Exception {
		final var capture = attachCapture();
		try {
			final var driver = loggingDriver("tls-step");
			final var sslHandler = mock(SslHandler.class);
			final SSLEngine sslEngine = mock(SSLEngine.class);
			final SSLSession sslSession = mock(SSLSession.class);
			when(sslHandler.engine()).thenReturn(sslEngine);
			when(sslEngine.getSession()).thenReturn(sslSession);
			when(sslSession.getProtocol()).thenReturn("TLSv1.3");
			when(sslSession.getCipherSuite()).thenReturn("TLS_AES_128_GCM_SHA256");

			driver.logNegotiatedTls(sslHandler);
			driver.logNegotiatedTls(sslHandler);
			assertTrue(
							capture.awaitMessageContaining(
											"negotiated TLS protocol=TLSv1.3, cipher=TLS_AES_128_GCM_SHA256", 1000),
							"negotiated protocol/cipher should be emitted to SPT logs");
			capture.drain();
			assertEquals(
							1,
							capture.countMessagesContaining("negotiated TLS protocol=TLSv1.3, cipher=TLS_AES_128_GCM_SHA256"),
							"negotiated handshake log should be emitted once per driver instance");
		} finally {
			detachCapture(capture);
		}
	}

	@Test
	void applyNamedGroupsPreferModeLogsWarningAndDoesNotThrow() throws Exception {
		final var capture = attachCapture();
		try {
			final var driver = namedGroupsDriver("named-groups-step", "prefer", new String[]{"X25519MLKEM768"
			});
			final SSLEngine sslEngine = mock(SSLEngine.class);
			final SSLParameters sslParameters = mock(SSLParameters.class);
			when(sslEngine.getSSLParameters()).thenReturn(sslParameters);
			doThrow(new IllegalArgumentException("unsupported named group")).when(sslParameters).setNamedGroups(org.mockito.ArgumentMatchers.any());

			assertDoesNotThrow(() -> driver.applyNamedGroups(sslEngine));
			assertDoesNotThrow(() -> driver.applyNamedGroups(sslEngine));
			assertTrue(
							capture.awaitMessageContaining(NAMED_GROUPS_WARNING_FRAGMENT, 1000),
							"prefer mode should warn when named groups cannot be applied");
			capture.drain();
			assertEquals(
							1,
							capture.countMessagesContaining(NAMED_GROUPS_WARNING_FRAGMENT),
							"named-groups warning should be emitted once per driver instance");
		} finally {
			detachCapture(capture);
		}
	}

	@Test
	void applyNamedGroupsRequireModeThrows() throws Exception {
		final var driver = namedGroupsDriver("named-groups-step", "require", new String[]{"X25519MLKEM768"
		});
		final SSLEngine sslEngine = mock(SSLEngine.class);
		final SSLParameters sslParameters = mock(SSLParameters.class);
		when(sslEngine.getSSLParameters()).thenReturn(sslParameters);
		doThrow(new IllegalArgumentException("unsupported named group")).when(sslParameters).setNamedGroups(org.mockito.ArgumentMatchers.any());

		assertThrows(IllegalArgumentException.class, () -> driver.applyNamedGroups(sslEngine));
	}

	@Test
	void unknownPqcModeIsRefusedNamingTheValueAndTheValidOnes() {
		for (final var mode : List.of("hybrid", "required", "on")) {
			final var failure = assertThrows(
							IllegalConfigurationException.class, () -> newDriver(storageConfig(mode, "BCJSSE")));
			assertTrue(failure.getMessage().contains("\"" + mode + "\""), failure.getMessage());
			assertTrue(failure.getMessage().contains("off, prefer, require"), failure.getMessage());
		}
	}

	@Test
	void tlsSettingRefusalsHavePublicMessagesThatQuoteNoConfiguredText() {
		final var unknownMode = assertThrows(
						IllegalConfigurationException.class, () -> newDriver(storageConfig("user:secret@host", "BCJSSE")));
		assertEquals("Unknown storage.net.ssl.pqcMode value; valid values: off, prefer, require", unknownMode.publicMessage());

		final var noTls13 = storageConfig("require", "BCJSSE");
		noTls13.val("net-ssl-protocols", List.of("TLSv1.2"));
		assertEquals(
						"storage.net.ssl.pqcMode=require needs TLSv1.3 in storage.net.ssl.protocols",
						assertThrows(IllegalConfigurationException.class, () -> newDriver(noTls13)).publicMessage());

		final var noPqcGroup = assertThrows(
						IllegalConfigurationException.class,
						() -> newDriver(storageConfig("require", "BCJSSE", List.of("x25519", "secp256r1"))));
		assertTrue(noPqcGroup.publicMessage().startsWith(
						"storage.net.ssl.pqcMode=require needs a post-quantum group in storage.net.ssl.namedGroups"),
						noPqcGroup.publicMessage());
		assertFalse(noPqcGroup.publicMessage().contains("x25519"), noPqcGroup.publicMessage());

		final var onlyPqc = assertThrows(
						IllegalConfigurationException.class,
						() -> newDriver(storageConfig("off", "BCJSSE", List.of("X25519MLKEM768"))));
		assertTrue(onlyPqc.publicMessage().contains("has only post-quantum groups"), onlyPqc.publicMessage());
		assertFalse(onlyPqc.publicMessage().contains("X25519MLKEM768"), onlyPqc.publicMessage());

		final var missingJsse = assertThrows(
						IllegalConfigurationException.class,
						() -> newDriver(storageConfig("require", MISSING_JSSE_PROVIDER)));
		assertTrue(missingJsse.publicMessage().contains("storage.net.ssl.jsseProvider"), missingJsse.publicMessage());
		assertFalse(missingJsse.publicMessage().contains(MISSING_JSSE_PROVIDER), missingJsse.publicMessage());
	}

	@Test
	void unknownPqcModeIsRefusedWithTlsDisabledToo() {
		final var config = storageConfig("hybrid", "BCJSSE");
		config.val("net-ssl-enabled", false);
		assertThrows(IllegalConfigurationException.class, () -> newDriver(config));
	}

	@Test
	void pqcModeIgnoresCaseAndBlankIsOff() {
		assertEquals("require", NettyStorageDriverBase.parsePqcMode("REQUIRE"));
		assertEquals("prefer", NettyStorageDriverBase.parsePqcMode(" Prefer "));
		assertEquals("off", NettyStorageDriverBase.parsePqcMode(null));
		assertEquals("off", NettyStorageDriverBase.parsePqcMode(" "));
	}

	@Test
	void requireWithoutPostQuantumGroupFailsAtStart() {
		for (final var groups : List.of(List.<String> of(), List.of("x25519", "secp256r1"))) {
			final var failure = assertThrows(
							IllegalConfigurationException.class,
							() -> newDriver(storageConfig("require", "BCJSSE", groups)));
			assertTrue(failure.getMessage().contains("needs a post-quantum group"), failure.getMessage());
		}
	}

	@Test
	void requireWithoutTls13FailsAtStart() {
		final var config = storageConfig("require", "BCJSSE");
		config.val("net-ssl-protocols", List.of("TLSv1.2"));
		final var failure = assertThrows(IllegalConfigurationException.class, () -> newDriver(config));
		assertTrue(failure.getMessage().contains("needs TLSv1.3"), failure.getMessage());
	}

	@Test
	void requireWithOpensslProviderFailsAtStart() {
		final var config = storageConfig("require", "BCJSSE");
		config.val("net-ssl-provider", "OPENSSL");
		final var failure = assertThrows(IllegalConfigurationException.class, () -> newDriver(config));
		assertTrue(failure.getMessage().contains("storage.net.ssl.provider=JDK"), failure.getMessage());
	}

	@Test
	void sslProviderParsesJdkAndRefusesOpenSslAndUnknownNames() {
		for (final var name : List.of("JDK", " JDK ", "jdk", "", "   ")) {
			assertEquals(io.netty.handler.ssl.SslProvider.JDK, NettyStorageDriverBase.parseSslProvider(name), name);
		}
		assertEquals(io.netty.handler.ssl.SslProvider.JDK, NettyStorageDriverBase.parseSslProvider(null));
		for (final var name : List.of("OPENSSL", "OPENSSL_REFCNT", "openssl", " OpenSSL ")) {
			final var failure = assertThrows(IllegalConfigurationException.class,
							() -> NettyStorageDriverBase.parseSslProvider(name));
			assertTrue(failure.getMessage().contains("netty-tcnative"), failure.getMessage());
			assertTrue(failure.getMessage().contains("storage.net.ssl.provider=JDK"), failure.getMessage());
			// The public message names the provider by its upper-case name
			assertEquals(
							"storage.net.ssl.provider=" + name.strip().toUpperCase(java.util.Locale.ROOT)
											+ " is not supported because the bundle does not ship netty-tcnative; use storage.net.ssl.provider=JDK",
							failure.publicMessage());
		}
		final var unknown = assertThrows(IllegalConfigurationException.class,
						() -> NettyStorageDriverBase.parseSslProvider(" BoringSSL "));
		assertTrue(unknown.getMessage().contains("\" BoringSSL \""), unknown.getMessage());
		assertTrue(unknown.getMessage().contains("valid value: JDK"), unknown.getMessage());
		assertEquals("Unknown storage.net.ssl.provider value; valid value: JDK", unknown.publicMessage());
	}

	@Test
	void openSslAndOpenSslRefcntAreRefusedWithTlsOnInEveryMode() throws Exception {
		for (final var mode : List.of("off", "prefer", "require")) {
			for (final var name : List.of("OPENSSL", "OPENSSL_REFCNT")) {
				final var config = storageConfig(mode, "BCJSSE");
				config.val("net-ssl-provider", name);
				final var failure = assertThrows(IllegalConfigurationException.class, () -> newDriver(config));
				assertTrue(failure.getMessage().contains("netty-tcnative"), mode + " " + failure.getMessage());
				assertTrue(failure.getMessage().contains("storage.net.ssl.provider=JDK"), mode + " " + failure.getMessage());
			}
		}
	}

	@Test
	void jdkProviderNamesAreAcceptedWithTlsOn() throws Exception {
		for (final var name : List.of("JDK", " JDK ", "jdk", "")) {
			final var config = storageConfig("prefer", "BCJSSE");
			config.val("net-ssl-provider", name);
			try (final var driver = newDriver(config)) {
				assertNotNull(driver, name);
			}
		}
		final var missing = storageConfig("prefer", "BCJSSE");
		missing.val("net-ssl-provider", null);
		try (final var driver = newDriver(missing)) {
			assertNotNull(driver);
		}
	}

	@Test
	void openSslIsIgnoredWithTlsOff() throws Exception {
		final var config = storageConfig("prefer", "BCJSSE");
		config.val("net-ssl-enabled", false);
		config.val("net-ssl-provider", "OPENSSL");
		try (final var driver = newDriver(config)) {
			assertNotNull(driver);
		}
	}

	@Test
	void nullProtocolsAreAnEmptyListInEveryMode() throws Exception {
		for (final var protocols : java.util.Arrays.asList(null, List.<String> of())) {
			final var require = storageConfig("require", "BCJSSE");
			require.val("net-ssl-protocols", protocols);
			final var requireFailure = assertThrows(IllegalConfigurationException.class, () -> newDriver(require));
			assertTrue(requireFailure.getMessage().contains("needs TLSv1.3"), requireFailure.getMessage());
			final var off = storageConfig("off", null);
			off.val("net-ssl-protocols", protocols);
			final var offFailure = assertThrows(IllegalConfigurationException.class, () -> newDriver(off));
			assertTrue(offFailure.getMessage().contains("cannot write a ClientHello"), offFailure.getMessage());
			// prefer has no ClientHello check: it starts, as with an empty list, and its connections fail
			final var prefer = storageConfig("prefer", "BCJSSE");
			prefer.val("net-ssl-protocols", protocols);
			try (final var driver = newDriver(uniqueStep("prefer-protocols"), prefer)) {
				assertNotNull(driver);
			}
		}
	}

	@Test
	void aStartRefusedByTheClientHelloCheckLeavesTheStackLineToTheStep() throws Exception {
		final var stepId = uniqueStep("stack-refused");
		final var capture = attachCapture();
		try {
			// an empty cipher list cannot write a ClientHello: refused by the check, after the context is built
			final var refused = storageConfig("off", null);
			refused.val("net-ssl-ciphers", List.of());
			final var failure = assertThrows(IllegalConfigurationException.class, () -> newDriver(stepId, refused));
			assertTrue(failure.getMessage().contains("cannot write a ClientHello"), failure.getMessage());
			capture.drain();
			assertEquals(0, capture.countMessagesContaining(stepId + ": SSL/TLS stack: "), "a refused start logs no stack");
			try (final var driver = newDriver(stepId, storageConfig("off", null))) {
				assertNotNull(driver);
			}
			capture.drain();
			assertEquals(1, capture.countMessagesContaining(stepId + ": SSL/TLS stack: SunJSSE"), "the next start logs it");
		} finally {
			detachCapture(capture);
		}
	}

	@Test
	void requireOffersOnlyPostQuantumGroupsOverTls13() throws Exception {
		final var config = storageConfig("require", "BCJSSE", List.of("x25519", "x25519mlkem768", "secp256r1"));
		try (final var driver = newDriver(uniqueStep("require-offer"), config)) {
			assertEquals(List.of("X25519MLKEM768"), connectionOffer(driver), "lower-case names match too");
			assertEquals(List.of("TLSv1.3"), List.of(sslContextEngine(driver).getEnabledProtocols()));
		}
	}

	@Test
	void requireWithSunJsseFailsAtStartOnlyWhereItHasNoHybridGroup() throws Exception {
		final var config = storageConfig("require", "SunJSSE");
		if (Runtime.version().feature() < 24) {
			final var failure = assertThrows(IllegalConfigurationException.class, () -> newDriver(config));
			assertTrue(failure.getMessage().contains("SunJSSE offers no post-quantum group"), failure.getMessage());
		} else {
			try (final var driver = newDriver(uniqueStep("require-sunjsse"), config)) {
				assertTrue(connectionOffer(driver).contains("X25519MLKEM768"));
			}
		}
	}

	@Test
	void offDropsPostQuantumGroupsFromTheConfiguredList() {
		assertArrayEquals(
						new String[]{"x25519", "secp256r1"
						},
						NettyStorageDriverBase.offGroups(new String[]{"X25519MLKEM768", " x25519", "mlkem768", "secp256r1"
						}));
		assertArrayEquals(
						NettyStorageDriverBase.OFF_DEFAULT_GROUPS.toArray(new String[0]),
						NettyStorageDriverBase.offGroups(new String[0]));
		final var failure = assertThrows(
						IllegalConfigurationException.class,
						() -> NettyStorageDriverBase.offGroups(new String[]{"X25519MLKEM768", "SecP256r1MLKEM768"
						}));
		assertTrue(failure.getMessage().contains("only post-quantum groups"), failure.getMessage());
	}

	@Test
	void offUsesTheJdkStackAndOffersOnlyClassicalGroupsWhateverJsseProviderSays() throws Exception {
		for (final var jsseProvider : java.util.Arrays.asList(null, "SunJSSE", "BCJSSE", "auto")) {
			for (final var groups : List.of(
							List.of("X25519MLKEM768", "x25519", "secp256r1"),
							List.<String> of())) {
				try (final var driver = newDriver(uniqueStep("off"), storageConfig("off", jsseProvider, groups))) {
					final var offered = connectionOffer(driver);
					assertFalse(TlsGroupSupport.offersPqcGroup(offered), jsseProvider + " " + groups + ": " + offered);
					assertFalse(offered.isEmpty());
					assertEquals("SunJSSE", stackName(driver), "jsseProvider=" + jsseProvider);
				}
			}
		}
	}

	@Test
	void clientHelloCheckRefusesAPqcOfferUnderOffAndNoneUnderRequire() {
		// off: reached only if a stack ignored the explicit classical list (SunJSSE lets it override
		// -Djdk.tls.namedGroups on Java 21 and 25, so no real stack here trips it)
		final var offProblem = NettyStorageDriverBase.clientHelloProblem(
						"off", "SunJSSE", new String[]{"x25519"
						}, List.of("X25519MLKEM768", "x25519"));
		assertNotNull(offProblem);
		assertTrue(offProblem.contains("pqcMode=off") && offProblem.contains("offered: X25519MLKEM768, x25519"), offProblem);
		assertNull(NettyStorageDriverBase.clientHelloProblem("off", "SunJSSE", new String[]{"x25519"
		}, List.of("x25519")));
		final var requireProblem = NettyStorageDriverBase.clientHelloProblem(
						"require", "SunJSSE", new String[]{"X25519MLKEM768"
						}, List.of());
		assertNotNull(requireProblem);
		assertTrue(requireProblem.contains("offers no post-quantum group of X25519MLKEM768"), requireProblem);
		assertNull(NettyStorageDriverBase.clientHelloProblem(
						"require", "BCJSSE", new String[]{"X25519MLKEM768"
						}, List.of("X25519MLKEM768")));
	}

	@Test
	void offWithOnlyPostQuantumGroupsFailsAtStart() {
		assertThrows(
						IllegalConfigurationException.class,
						() -> newDriver(storageConfig("off", null, List.of("X25519MLKEM768"))));
	}

	@Test
	void stackLineIsLoggedOncePerStepInEveryMode() throws Exception {
		final var capture = attachCapture();
		try {
			final var steps = new ArrayList<String>();
			for (final var mode : List.of("off", "prefer", "require")) {
				for (int step = 0; step < 2; step++) {
					final var stepId = uniqueStep("stack-" + mode);
					steps.add(stepId);
					// bucket provisioning, then the load: two drivers per step
					for (int driver = 0; driver < 2; driver++) {
						try (final var d = newDriver(stepId, storageConfig(mode, "BCJSSE"))) {
							assertNotNull(d);
						}
					}
				}
			}
			capture.drain();
			for (final var stepId : steps) {
				assertEquals(1, capture.countMessagesContaining(stepId + ": SSL/TLS stack: "), stepId);
			}
			assertTrue(capture.awaitMessageContaining("SSL/TLS stack: SunJSSE", 1000));
			assertTrue(capture.awaitMessageContaining(
							"SSL/TLS stack: BCJSSE" + NettyStorageDriverBase.BCJSSE_COST_NOTE, 1000));
		} finally {
			detachCapture(capture);
		}
	}

	@Test
	void negotiatedTlsLogAppendsGroupAndStack() throws Exception {
		final var capture = attachCapture();
		try {
			final var driver = loggingDriver("tls-group-step");
			final var stackField = NettyStorageDriverBase.class.getDeclaredField("sslStackName");
			stackField.setAccessible(true);
			stackField.set(driver, "BCJSSE");
			final var sslHandler = mock(SslHandler.class);
			final SSLEngine sslEngine = mock(SSLEngine.class);
			final SSLSession sslSession = mock(SSLSession.class);
			when(sslHandler.engine()).thenReturn(sslEngine);
			when(sslEngine.getSession()).thenReturn(sslSession);
			when(sslSession.getProtocol()).thenReturn("TLSv1.3");
			when(sslSession.getCipherSuite()).thenReturn("TLS_AES_128_GCM_SHA256");

			driver.logNegotiatedTls(sslHandler, "X25519MLKEM768");
			assertTrue(capture.awaitMessageContaining(
							"tls-group-step: negotiated TLS protocol=TLSv1.3, cipher=TLS_AES_128_GCM_SHA256, group=X25519MLKEM768, stack=BCJSSE",
							1000));
		} finally {
			detachCapture(capture);
		}
	}

	static String uniqueStep(final String prefix) {
		return prefix + "-" + java.util.UUID.randomUUID();
	}

	static String stackName(final NettyStorageDriverBase<?, ?> driver) throws ReflectiveOperationException {
		final var field = NettyStorageDriverBase.class.getDeclaredField("sslStackName");
		field.setAccessible(true);
		return (String) field.get(driver);
	}

	/** The groups a connection of {@code driver} offers: a handler from its context, with its groups applied. */
	static List<String> connectionOffer(final NettyStorageDriverMock<Item, Operation<Item>> driver) throws Exception {
		final var engine = sslContextEngine(driver);
		((NettyStorageDriverBase<Item, Operation<Item>>) driver).applyNamedGroups(engine);
		return TlsGroupSupport.offeredGroups(engine);
	}

	private static SSLEngine sslContextEngine(final NettyStorageDriverMock<Item, Operation<Item>> driver) {
		return ((SslHandler) sslContext(driver).newHandler(io.netty.buffer.ByteBufAllocator.DEFAULT)).engine();
	}

	private static List<String> providerNames() {
		final var providers = Security.getProviders();
		final var names = new ArrayList<String>(providers.length);
		for (final Provider provider : providers) {
			names.add(provider.getName());
		}
		return names;
	}

	static SslContext sslContext(final NettyStorageDriverMock<Item, Operation<Item>> driver) {
		try {
			final var sslCtxField = NettyStorageDriverBase.class.getDeclaredField("sslCtx");
			sslCtxField.setAccessible(true);
			return (SslContext) sslCtxField.get(driver);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError("Test fixture cannot access TLS context", e);
		}
	}

	static NettyStorageDriverMock<Item, Operation<Item>> newDriver(final Config storageConfig)
					throws Exception {
		return newDriver("test-step", storageConfig);
	}

	static NettyStorageDriverMock<Item, Operation<Item>> newDriver(final String stepId, final Config storageConfig)
					throws Exception {
		return new NettyStorageDriverMock<>(
						stepId,
						DataInput.instance(null, TEST_SEED, new SizeInBytes("64KB"), 16, false, 0.0, true),
						storageConfig,
						false,
						1);
	}

	private static NettyStorageDriverBase<Item, Operation<Item>> loggingDriver(final String stepId) throws Exception {
		final var driver = mock(NettyStorageDriverBase.class, org.mockito.Mockito.withSettings().defaultAnswer(CALLS_REAL_METHODS));
		final var stepIdField = StorageDriverBase.class.getDeclaredField("stepId");
		stepIdField.setAccessible(true);
		stepIdField.set(driver, stepId);
		final var namedGroupsWarnedField = NettyStorageDriverBase.class.getDeclaredField("namedGroupsWarned");
		namedGroupsWarnedField.setAccessible(true);
		namedGroupsWarnedField.set(driver, new java.util.concurrent.atomic.AtomicBoolean(false));
		final var tlsHandshakeLoggedField = NettyStorageDriverBase.class.getDeclaredField("tlsHandshakeLogged");
		tlsHandshakeLoggedField.setAccessible(true);
		tlsHandshakeLoggedField.set(driver, new java.util.concurrent.atomic.AtomicBoolean(false));
		return driver;
	}

	private static NettyStorageDriverBase<Item, Operation<Item>> namedGroupsDriver(
					final String stepId, final String pqcMode, final String[] namedGroups)
					throws Exception {
		final var driver = loggingDriver(stepId);
		final var pqcModeField = NettyStorageDriverBase.class.getDeclaredField("sslPqcMode");
		pqcModeField.setAccessible(true);
		pqcModeField.set(driver, pqcMode);
		final var namedGroupsField = NettyStorageDriverBase.class.getDeclaredField("sslNamedGroups");
		namedGroupsField.setAccessible(true);
		namedGroupsField.set(driver, namedGroups);
		return driver;
	}

	static Config storageConfig(final String pqcMode, final String jsseProvider) {
		return storageConfig(pqcMode, jsseProvider, List.of("X25519MLKEM768", "x25519", "secp256r1"));
	}

	static Config storageConfig(final String pqcMode, final String jsseProvider, final List<String> namedGroups) {
		try {
			final var configSchema = mergedSchema();
			final Config config = new BasicConfig("-", configSchema);

			config.val("storage-namespace", "");
			config.val("storage-auth-uid", "test-user");
			config.val("storage-auth-secret", "test-secret");
			config.val("storage-auth-token", null);

			config.val("storage-driver-threads", 1);
			config.val("storage-driver-limit-concurrency", 0);
			config.val("storage-driver-limit-queue-input", 16);
			config.val("storage-integrity-mode", "none");
			config.val("storage-integrity-algorithm", "sha256");
			config.val("storage-integrity-input-provenance", "none");
			config.val("storage-integrity-input-expectedProducerId", "");

			config.val("storage-net-bindBacklogSize", 0);
			config.val("storage-net-interestOpQueued", false);
			config.val("storage-net-keepAlive", true);
			config.val("storage-net-linger", 0);
			config.val("storage-net-reuseAddr", true);
			config.val("storage-net-rcvBuf", 0);
			config.val("storage-net-sndBuf", 0);
			config.val("storage-net-tcpNoDelay", true);
			config.val("storage-net-timeoutMilliSec", 1000);
			config.val("storage-net-ioRatio", 50);
			config.val("storage-net-transport", "nio");
			config.val("storage-net-writeSpinCount", 1);
			config.val("storage-net-node-addrs", List.of("127.0.0.1"));
			config.val("storage-net-node-port", 9020);
			config.val("storage-net-node-connAttemptsLimit", 0);
			config.val("storage-net-node-slice", false);

			config.val("storage-net-ssl-enabled", true);
			config.val("storage-net-ssl-provider", "JDK");
			config.val("storage-net-ssl-protocols", List.of("TLSv1.3", "TLSv1.2"));
			// null, as shipped: the stack's default suites
			config.val("storage-net-ssl-ciphers", null);
			config.val("storage-net-ssl-pqcMode", pqcMode);
			config.val("storage-net-ssl-jsseProvider", jsseProvider);
			config.val("storage-net-ssl-namedGroups", namedGroups);

			return config.configVal("storage");
		} catch (final Exception e) {
			throw new RuntimeException(e);
		}
	}

	private static Map<String, Object> mergedSchema() {
		try {
			final List<Map<String, Object>> configSchemas = Extension
							.load(Thread.currentThread().getContextClassLoader())
							.stream()
							.map(Extension::schemaProvider)
							.filter(Objects::nonNull)
							.map(sp -> {
								try {
									return sp.schema();
								} catch (final Exception e) {
									throw new RuntimeException(e);
								}
							})
							.filter(Objects::nonNull)
							.collect(Collectors.toList());
			SchemaProvider
							.resolve(APP_NAME, Thread.currentThread().getContextClassLoader())
							.stream()
							.findFirst()
							.ifPresent(configSchemas::add);
			return TreeUtil.reduceForest(configSchemas);
		} catch (final Exception e) {
			throw new RuntimeException(e);
		}
	}

	static CapturingAppender attachCapture() {
		final var msgLogger = (Logger) Loggers.MSG;
		final var errLogger = (Logger) Loggers.ERR;
		final var previousMsgLevel = msgLogger.getLevel();
		final var previousErrLevel = errLogger.getLevel();
		final var msgLevelChanged = previousMsgLevel == null
						|| (previousMsgLevel.isMoreSpecificThan(Level.INFO) && !Level.INFO.equals(previousMsgLevel));
		final var errLevelChanged = previousErrLevel == null
						|| (previousErrLevel.isMoreSpecificThan(Level.WARN) && !Level.WARN.equals(previousErrLevel));
		// detachCapture puts these back, so that later tests in this JVM see the levels this one found
		final var appender = new CapturingAppender(
						msgLogger, errLogger, previousMsgLevel, msgLevelChanged, previousErrLevel, errLevelChanged);
		appender.start();
		msgLogger.addAppender(appender);
		errLogger.addAppender(appender);
		if (msgLevelChanged) {
			msgLogger.setLevel(Level.INFO);
		}
		if (errLevelChanged) {
			errLogger.setLevel(Level.WARN);
		}
		try {
			appender.drain();
			appender.messages.clear();
		} catch (final Throwable t) {
			try {
				detachCapture(appender);
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			throw t;
		}
		return appender;
	}

	static void detachCapture(final CapturingAppender appender) throws InterruptedException {
		try {
			appender.drain(2_000, false);
		} finally {
			// Even when the wait is interrupted or the drain fails, so that the appender and levels never stay
			appender.msgLogger.removeAppender(appender);
			appender.errLogger.removeAppender(appender);
			if (appender.msgLevelChanged) {
				appender.msgLogger.setLevel(appender.previousMsgLevel);
			}
			if (appender.errLevelChanged) {
				appender.errLogger.setLevel(appender.previousErrLevel);
			}
			appender.stop();
		}
	}

	static final class CapturingAppender extends AbstractAppender {

		private static final AtomicLong SEQ = new AtomicLong();

		private final Logger msgLogger;
		private final Logger errLogger;
		private final List<String> messages = Collections.synchronizedList(new ArrayList<>());
		private final ConcurrentHashMap<String, CountDownLatch> fences = new ConcurrentHashMap<>();
		private final Level previousMsgLevel;
		private final boolean msgLevelChanged;
		private final Level previousErrLevel;
		private final boolean errLevelChanged;

		private CapturingAppender(
						final Logger msgLogger,
						final Logger errLogger,
						final Level previousMsgLevel,
						final boolean msgLevelChanged,
						final Level previousErrLevel,
						final boolean errLevelChanged) {
			super("netty-pqc-capture-" + SEQ.incrementAndGet(), null, null, true, Property.EMPTY_ARRAY);
			this.msgLogger = msgLogger;
			this.errLogger = errLogger;
			this.previousMsgLevel = previousMsgLevel;
			this.msgLevelChanged = msgLevelChanged;
			this.previousErrLevel = previousErrLevel;
			this.errLevelChanged = errLevelChanged;
		}

		@Override
		public void append(final LogEvent event) {
			final var message = event.getMessage().getFormattedMessage();
			final var latch = fences.remove(message);
			if (latch != null) {
				latch.countDown();
				return;
			}
			messages.add(message);
		}

		void drain() {
			drain(10_000, true);
		}

		private void drain(final long timeoutMillis, final boolean failOnTimeout) {
			drainLogger(msgLogger, timeoutMillis, failOnTimeout);
			drainLogger(errLogger, timeoutMillis, failOnTimeout);
		}

		private void drainLogger(final Logger target, final long timeoutMillis, final boolean failOnTimeout) {
			final var token = "netty-pqc-fence-" + SEQ.incrementAndGet();
			final var latch = new CountDownLatch(1);
			fences.put(token, latch);
			target.warn(token);
			try {
				final boolean arrived = latch.await(timeoutMillis, TimeUnit.MILLISECONDS);
				if (!arrived && failOnTimeout) {
					throw new AssertionError("Async log fence was not delivered within " + timeoutMillis + " ms");
				}
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
				if (failOnTimeout) {
					throw new AssertionError("Interrupted while draining async logger", e);
				}
			} finally {
				fences.remove(token);
			}
		}

		boolean awaitMessageContaining(final String fragment, final long timeoutMs) throws InterruptedException {
			final var deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
			while (System.nanoTime() < deadline) {
				if (contains(fragment)) {
					return true;
				}
				Thread.sleep(10);
			}
			return contains(fragment);
		}

		private boolean contains(final String fragment) {
			synchronized (messages) {
				for (final var msg : messages) {
					if (msg.contains(fragment)) {
						return true;
					}
				}
			}
			return false;
		}

		List<String> messages() {
			synchronized (messages) {
				return List.copyOf(messages);
			}
		}

		int countMessagesContaining(final String fragment) {
			var n = 0;
			synchronized (messages) {
				for (final var msg : messages) {
					if (msg.contains(fragment)) {
						n++;
					}
				}
			}
			return n;
		}
	}
}

package com.dell.spt.storage.driver.coop.netty;

import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.DEFAULT_GROUPS;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.JDK;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.exchange;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.newDriver;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.storageConfig;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.Outcome;
import com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.Server;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.nio.NioEventLoopGroup;
import java.nio.file.Path;
import java.security.Provider;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Which TLS stack each {@code pqcMode} and {@code jsseProvider} gets on the running JDK, and the group it
 * negotiates with a real TLS server on 127.0.0.1. Run on JDK 21 and JDK 25: the expectations follow the JDK.
 */
class NettyPqcTlsSelectionTest {

	private static final List<String> TLS13_AND_12 = List.of("TLSv1.3", "TLSv1.2");
	private static final List<String> ALL_SERVER_GROUPS = List.of(
					"X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024", "MLKEM768", "x25519", "secp256r1");
	private static final int BYTES = 256 * 1024;

	@TempDir
	static Path keyDir;
	private static KeyManagerFactory serverKeys;
	private static NioEventLoopGroup clientGroup;

	@BeforeAll
	static void setUp() throws Exception {
		serverKeys = PqcTlsLoopback.serverKeys(keyDir);
		clientGroup = new NioEventLoopGroup(1);
	}

	@AfterAll
	static void tearDown() throws Exception {
		clientGroup.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).sync();
	}

	@TestFactory
	Stream<DynamicTest> modeAndProviderMatrix() {
		return Stream.of("off", "prefer", "require")
						.flatMap(mode -> Stream.of("auto", "SunJSSE", "BCJSSE")
										.map(jsse -> DynamicTest.dynamicTest(
														"pqcMode=" + mode + " jsseProvider=" + jsse, () -> matrixCell(mode, jsse))));
	}

	private static void matrixCell(final String mode, final String jsse) throws Exception {
		if ("require".equals(mode) && "SunJSSE".equals(jsse) && JDK < 25) {
			// SunJSSE 21 offers no hybrid group: require's ClientHello check refuses it at start
			final var refused = assertThrows(
							IllegalConfigurationException.class,
							() -> newDriver(storageConfig(mode, jsse, DEFAULT_GROUPS, TLS13_AND_12, null)).close());
			assertTrue(refused.getMessage().contains("SunJSSE offers no post-quantum group"), refused.getMessage());
			return;
		}
		final var outcome = run(mode, jsse, DEFAULT_GROUPS, ALL_SERVER_GROUPS);
		final String expectedStack;
		if ("off".equals(mode) || "SunJSSE".equals(jsse)) {
			expectedStack = "SunJSSE";
		} else if ("BCJSSE".equals(jsse)) {
			expectedStack = "BCJSSE";
		} else {
			expectedStack = JDK >= 25 ? "SunJSSE" : "BCJSSE";
		}
		assertStack(expectedStack, outcome);
		if ("off".equals(mode)) {
			// off offers only the configured classical groups, on the JDK's TLS whatever jsseProvider says
			assertTrue(List.of("x25519", "secp256r1").contains(outcome.group()), outcome.toString());
		} else if ("SunJSSE".equals(jsse) && JDK < 25) {
			// SunJSSE 21 drops the hybrid group from setNamedGroups silently
			assertEquals("x25519", outcome.group());
		} else {
			assertEquals("X25519MLKEM768", outcome.group());
		}
	}

	@Test
	void autoProbeSeesWhetherTheJdkOffersTheHybridGroup() {
		final var jdkTls = NettyStorageDriverBase.jdkTlsProviderOfferingPqc(TLS13_AND_12, DEFAULT_GROUPS.toArray(new String[]{}));
		if (JDK >= 25) {
			assertEquals("SunJSSE", jdkTls);
		} else {
			assertNull(jdkTls, "JDK 21 accepts X25519MLKEM768 in setNamedGroups but does not offer it");
		}
	}

	@Test
	void secP256r1Mlkem768AloneStillUsesTheJdk() throws Exception {
		hybridGroupMissingFromTheJdkDefaultList("SecP256r1MLKEM768");
	}

	@Test
	void secP384r1Mlkem1024AloneStillUsesTheJdk() throws Exception {
		hybridGroupMissingFromTheJdkDefaultList("SecP384r1MLKEM1024");
	}

	private static void hybridGroupMissingFromTheJdkDefaultList(final String group) throws Exception {
		final var outcome = run("prefer", "auto", List.of(group), ALL_SERVER_GROUPS);
		assertStack(JDK >= 25 ? "SunJSSE" : "BCJSSE", outcome);
		assertEquals(group, outcome.group());
	}

	@Test
	void explicitBcjsseIsToldApartFromTheDefault() throws Exception {
		final var explicit = run("prefer", "BCJSSE", DEFAULT_GROUPS, ALL_SERVER_GROUPS);
		final var byDefault = run("prefer", "auto", DEFAULT_GROUPS, ALL_SERVER_GROUPS);
		assertStack("BCJSSE", explicit);
		if (JDK >= 25) {
			assertStack("SunJSSE", byDefault);
			assertNotEquals(explicit.stack(), byDefault.stack());
		}
		assertEquals("X25519MLKEM768", explicit.group());
		assertEquals("X25519MLKEM768", byDefault.group());
	}

	@Test
	void classicalOnlyGroupsStayOnTheJdk() throws Exception {
		final var outcome = run("prefer", "auto", List.of("x25519", "secp256r1"), ALL_SERVER_GROUPS);
		assertStack("SunJSSE", outcome);
		assertEquals("x25519", outcome.group());
	}

	@Test
	void emptyGroupsStayOnTheJdk() {
		assertEquals("SunJSSE", NettyStorageDriverBase.jdkTlsProviderOfferingPqc(TLS13_AND_12, new String[]{}));
	}

	@Test
	void pureMlkemGoesToBouncyCastle() throws Exception {
		final var outcome = run("prefer", "auto", List.of("MLKEM768", "x25519"), ALL_SERVER_GROUPS);
		assertStack("BCJSSE", outcome);
		assertEquals("MLKEM768", outcome.group());
	}

	@Test
	void lowerCaseGroupNamesMatch() throws Exception {
		final var outcome = run("prefer", "auto", List.of("x25519mlkem768", "x25519"), ALL_SERVER_GROUPS);
		assertStack(JDK >= 25 ? "SunJSSE" : "BCJSSE", outcome);
		assertEquals("X25519MLKEM768", outcome.group());
	}

	@Test
	void classicalTargetCompletesAClassicalHandshakeByDefault() throws Exception {
		classicalTarget("auto");
	}

	@Test
	void classicalTargetCompletesAClassicalHandshakeOnExplicitBcjsse() throws Exception {
		classicalTarget("BCJSSE");
	}

	private static void classicalTarget(final String jsse) throws Exception {
		final var outcome = run("prefer", jsse, DEFAULT_GROUPS, List.of("x25519", "secp256r1"));
		assertStack("auto".equals(jsse) && JDK >= 25 ? "SunJSSE" : "BCJSSE", outcome);
		assertEquals("x25519", outcome.group());
	}

	@Test
	void tls12OnlyStaysOnTheJdk() throws Exception {
		// The post-quantum groups are TLS 1.3 only: no stack offers one over TLS 1.2, so BCJSSE would only cost CPU
		final var tls12 = List.of("TLSv1.2");
		assertEquals("SunJSSE", NettyStorageDriverBase.jdkTlsProviderOfferingPqc(tls12, DEFAULT_GROUPS.toArray(new String[]{})));
		try (final var server = new Server(serverKeys, ALL_SERVER_GROUPS, TLS13_AND_12, BYTES);
						final var driver = newDriver(storageConfig("prefer", "auto", DEFAULT_GROUPS, tls12, null))) {
			final var outcome = exchange(driver, clientGroup, server, BYTES, BYTES);
			System.out.printf(Locale.ROOT, "PQC-SELECTION JDK=%d protocols=%s -> %s%n", JDK, tls12, outcome);
			assertStack("SunJSSE", outcome);
			assertEquals("TLSv1.2", outcome.protocol());
			assertEquals("x25519", outcome.group());
		}
	}

	@Test
	void groupNamesFromTheCliAreTrimmed() throws Exception {
		// The engine CLI parses a list option by splitting at commas and keeps the spaces
		final var config = storageConfig(
						"prefer", "auto", DEFAULT_GROUPS, TLS13_AND_12, null, "--storage-net-ssl-namedGroups=x25519, X25519MLKEM768");
		assertEquals(
						List.of("x25519", " X25519MLKEM768"),
						config.configVal("net").configVal("ssl").listVal("namedGroups"),
						"test precondition: the parsed list keeps the space");
		// A server with only the hybrid group: the handshake succeeds only if the client offers it
		try (final var server = new Server(serverKeys, List.of("X25519MLKEM768"), TLS13_AND_12, BYTES);
						final var driver = newDriver(config)) {
			final var engine = PqcTlsLoopback.sslContext(driver).newEngine(ByteBufAllocator.DEFAULT);
			((NettyStorageDriverBase<?, ?>) driver).applyNamedGroups(engine);
			final var offered = TlsGroupSupport.offeredGroups(engine);
			assertTrue(offered.contains("X25519MLKEM768"), offered.toString());
			final var outcome = exchange(driver, clientGroup, server, BYTES, BYTES);
			System.out.printf(Locale.ROOT, "PQC-SELECTION JDK=%d spaced CLI groups offered=%s -> %s%n", JDK, offered, outcome);
			assertStack(JDK >= 25 ? "SunJSSE" : "BCJSSE", outcome);
			assertEquals("X25519MLKEM768", outcome.group());
		}
	}

	@Test
	void trimmedNamesDropBlanks() {
		assertArrayEquals(
						new String[]{"X25519MLKEM768", "x25519"
						},
						NettyStorageDriverBase.trimmedNames(Arrays.asList(" X25519MLKEM768 ", "", "  ", null, "x25519")));
		assertArrayEquals(new String[]{}, NettyStorageDriverBase.trimmedNames(List.of()));
	}

	@Test
	void spacedProtocolsAreTrimmed() throws Exception {
		// "--storage-net-ssl-protocols=TLSv1.3, TLSv1.2" keeps the space; the JDK refuses " TLSv1.2" at connect
		final var spaced = List.of("TLSv1.3", " TLSv1.2");
		final var tls12 = List.of(" TLSv1.2 ");
		for (final var mode : List.of("prefer", "off")) {
			try (final var server = new Server(serverKeys, ALL_SERVER_GROUPS, TLS13_AND_12, BYTES);
							final var driver = newDriver(storageConfig(mode, "auto", DEFAULT_GROUPS, spaced, null))) {
				assertEquals("TLSv1.3", exchange(driver, clientGroup, server, BYTES, BYTES).protocol(), mode);
			}
			try (final var server = new Server(serverKeys, ALL_SERVER_GROUPS, TLS13_AND_12, BYTES);
							final var driver = newDriver(storageConfig(mode, "auto", DEFAULT_GROUPS, tls12, null))) {
				assertEquals("TLSv1.2", exchange(driver, clientGroup, server, BYTES, BYTES).protocol(), mode);
			}
		}
	}

	@Test
	void probeFailuresCountAsNoOffer() throws Exception {
		final var withTlsv9 = List.of("TLSv1.3", "TLSv9");
		assertNull(NettyStorageDriverBase.jdkTlsProviderOfferingPqc(withTlsv9, DEFAULT_GROUPS.toArray(new String[]{})));
		// require offers TLSv1.3 only, so auto decides on that: the same list does not make its probe fail
		try (final var driver = newDriver(storageConfig("require", "auto", DEFAULT_GROUPS, withTlsv9, null))) {
			assertEquals(JDK >= 25 ? "SunJSSE" : "BCJSSE", PqcTlsLoopback.jsseProvider(PqcTlsLoopback.sslContext(driver)).getName());
		}
	}

	@Test
	void autoUnderRequireDecidesOnThePostQuantumGroupsAlone() throws Exception {
		// require drops x25519 before auto's probe, and the ClientHello check then runs on the stack auto chose
		final var outcome = run("require", "auto", List.of("x25519", "X25519MLKEM768"), ALL_SERVER_GROUPS);
		assertStack(JDK >= 25 ? "SunJSSE" : "BCJSSE", outcome);
		assertEquals("X25519MLKEM768", outcome.group());
		final var pureMlkem = run("require", "auto", List.of("MLKEM768", "x25519"), ALL_SERVER_GROUPS);
		assertStack("BCJSSE", pureMlkem);
		assertEquals("MLKEM768", pureMlkem.group());
	}

	@Test
	void autoIsTheDefaultAndMatchesAnyCase() {
		assertTrue(NettyStorageDriverBase.isAutoJsseProvider("auto"));
		assertTrue(NettyStorageDriverBase.isAutoJsseProvider(" AUTO "));
		assertTrue(NettyStorageDriverBase.isAutoJsseProvider(""));
		assertTrue(NettyStorageDriverBase.isAutoJsseProvider(null));
		assertTrue(!NettyStorageDriverBase.isAutoJsseProvider("BCJSSE"));
		assertTrue(!NettyStorageDriverBase.isAutoJsseProvider("SunJSSE"));
	}

	private static Outcome run(
					final String mode, final String jsse, final List<String> clientGroups, final List<String> serverGroups)
					throws Exception {
		try (final var server = new Server(serverKeys, serverGroups, TLS13_AND_12, BYTES);
						final var driver = newDriver(storageConfig(mode, jsse, clientGroups, TLS13_AND_12, null))) {
			final var outcome = exchange(driver, clientGroup, server, BYTES, BYTES);
			System.out.printf(
							Locale.ROOT,
							"PQC-SELECTION JDK=%d pqcMode=%s jsseProvider=%s namedGroups=%s serverGroups=%s -> %s%n",
							JDK,
							mode,
							jsse,
							clientGroups,
							serverGroups,
							outcome);
			return outcome;
		}
	}

	static void assertStack(final String expected, final Outcome outcome) throws Exception {
		assertEquals(expected, outcome.stack(), outcome.toString());
		if ("BCJSSE".equals(expected)) {
			assertSplitAead(outcome.provider());
		}
	}

	static void assertSplitAead(final Provider provider) throws Exception {
		assertInstanceOf(BouncyCastleJsseProvider.class, provider);
		final var field = BouncyCastleJsseProvider.class.getDeclaredField("configCryptoProvider");
		field.setAccessible(true);
		assertInstanceOf(BouncyCastleJsseFactory.SplitAeadTlsCryptoProvider.class, field.get(provider));
	}
}

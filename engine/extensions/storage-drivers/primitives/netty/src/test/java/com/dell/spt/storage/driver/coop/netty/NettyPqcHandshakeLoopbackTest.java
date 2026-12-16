package com.dell.spt.storage.driver.coop.netty;

import static com.dell.spt.storage.driver.coop.netty.NettyStorageDriverPqcConfigTest.attachCapture;

import com.dell.spt.storage.driver.coop.netty.NettyStorageDriverPqcConfigTest.CapturingAppender;
import static com.dell.spt.storage.driver.coop.netty.NettyStorageDriverPqcConfigTest.detachCapture;
import static com.dell.spt.storage.driver.coop.netty.NettyStorageDriverPqcConfigTest.newDriver;
import static com.dell.spt.storage.driver.coop.netty.NettyStorageDriverPqcConfigTest.storageConfig;
import static com.dell.spt.storage.driver.coop.netty.NettyStorageDriverPqcConfigTest.uniqueStep;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.storage.driver.coop.netty.mock.NettyStorageDriverMock;
import com.github.akurilov.confuse.Config;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslHandler;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.Provider;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Real handshakes between a driver's own pipeline ({@code appendHandlers}) and loopback servers on SunJSSE or
 * BCJSSE: what {@code pqcMode} offers, what it refuses, and the group the observer reads.
 */
class NettyPqcHandshakeLoopbackTest {

	private static final List<String> DEFAULT_GROUPS = List.of("X25519MLKEM768", "x25519", "secp256r1");
	private static final Pattern NEGOTIATED = Pattern.compile("negotiated TLS protocol=(\\S+), cipher=(\\S+), group=(\\S+), stack=(\\S+)");
	private static final boolean JDK_HAS_HYBRID = Runtime.version().feature() >= 24;

	@TempDir
	static Path keyDir;

	private static KeyStore ecKeys;
	private static KeyStore rsaKeys;
	private static EventLoopGroup group;

	@BeforeAll
	static void setUp() throws Exception {
		ecKeys = keys(keyDir, "EC");
		rsaKeys = keys(keyDir, "RSA");
		group = new NioEventLoopGroup(1);
	}

	@AfterAll
	static void tearDown() {
		group.shutdownGracefully(0, 0, TimeUnit.SECONDS).awaitUninterruptibly(5, TimeUnit.SECONDS);
	}

	@Test
	void requireNegotiatesTheHybridGroupWithAPqcServer() throws Exception {
		for (final var serverStack : pqcServerStacks()) {
			try (final var server = TlsServer.start(serverStack, ecKeys, List.of("TLSv1.3"), List.of("X25519MLKEM768"), null)) {
				final var result = handshake("require", "BCJSSE", DEFAULT_GROUPS, server);
				assertTrue(result.success(), serverStack + ": " + result);
				assertEquals("X25519MLKEM768", result.group(), serverStack + ": " + result);
				assertEquals("BCJSSE", result.stack());
				assertFalse(result.observerLeft());
				if (JDK_HAS_HYBRID) {
					final var sun = handshake("require", "SunJSSE", DEFAULT_GROUPS, server);
					assertTrue(sun.success(), serverStack + ": " + sun);
					assertEquals("X25519MLKEM768", sun.group());
					assertEquals("SunJSSE", sun.stack());
				}
			}
		}
	}

	@Test
	void requireRefusesClassicalTls13() throws Exception {
		try (final var server = TlsServer.start(null, ecKeys, List.of("TLSv1.3"), List.of("x25519", "secp256r1"), null)) {
			assertRefused(handshakeTwice("require", "BCJSSE", DEFAULT_GROUPS, null, server));
		}
	}

	@Test
	void requireRefusesTls12Ecdhe() throws Exception {
		try (final var server = TlsServer.start(null, ecKeys, List.of("TLSv1.2"), List.of("x25519", "secp256r1"), null)) {
			assertRefused(handshakeTwice("require", "BCJSSE", DEFAULT_GROUPS, null, server));
		}
	}

	@Test
	void requireRefusesTls12DheWithAUserCipherList() throws Exception {
		final var dhe = "TLS_DHE_RSA_WITH_AES_128_GCM_SHA256";
		try (final var server = TlsServer.start(null, rsaKeys, List.of("TLSv1.2"), null, List.of(dhe))) {
			// the classical handshake the server offers completes for a client that allows TLS 1.2
			final var prefer = handshake("prefer", "SunJSSE", DEFAULT_GROUPS, List.of("TLS_AES_128_GCM_SHA256", dhe), server);
			assertTrue(prefer.success(), prefer.toString());
			assertEquals("TLSv1.2", prefer.protocol(), prefer.toString());
			assertEquals(TlsHandshakeGroupObserver.DHE, prefer.group(), prefer.toString());
			assertRefused(handshakeTwice("require", "BCJSSE", DEFAULT_GROUPS, List.of("TLS_AES_128_GCM_SHA256", dhe), server));
		}
	}

	@Test
	void requireRefusesTls12RsaKeyExchangeWithDefaultCiphers() throws Exception {
		final var rsa = "TLS_RSA_WITH_AES_128_GCM_SHA256";
		try (final var server = TlsServer.start(bcjsse(), rsaKeys, List.of("TLSv1.2"), null, List.of(rsa))) {
			final var prefer = handshake("prefer", "BCJSSE", DEFAULT_GROUPS, server);
			assertTrue(prefer.success(), "BCJSSE enables RSA key exchange by default: " + prefer);
			assertEquals("none", prefer.group(), "RSA key exchange has no group");
			assertRefused(handshakeTwice("require", "BCJSSE", DEFAULT_GROUPS, null, server));
		}
	}

	@Test
	void aConnectFailureIsNotARefusalAndLeavesTheStepErrorToARealOne() throws Exception {
		final int closedPort;
		try (final var probe = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
			closedPort = probe.getLocalPort();
		}
		try (final var pqc = TlsServer.start(bcjsse(), ecKeys, List.of("TLSv1.3"), List.of("X25519MLKEM768"), null);
						final var classical = TlsServer.start(null, ecKeys, List.of("TLSv1.3"), List.of("x25519", "secp256r1"), null)) {
			final var stepId = uniqueStep("connect-failure");
			final var refusal = stepId + ": TLS handshake failed";
			final var capture = attachCapture();
			try (final var driver = newDriver(stepId, config("require", "BCJSSE", DEFAULT_GROUPS, null, pqc))) {
				// one driver of one step: a PQC node, a node that is down, then a classical node
				assertTrue(attempt(driver, pqc.port()), "the PQC node completes the handshake");
				assertFalse(attempt(driver, closedPort), "the TCP connect fails");
				awaitLogBarrier(capture, stepId);
				assertEquals(0, capture.countMessagesContaining(refusal), "a connect failure is not a refusal: " + capture.messages());
				assertFalse(attempt(driver, classical.port()), "the classical node refuses");
				assertFalse(attempt(driver, classical.port()), "and again");
				assertTrue(capture.awaitMessageContaining(refusal, 5000), "the real refusal is logged: " + capture.messages());
				awaitLogBarrier(capture, stepId);
				final var errors = capture.messages().stream().filter(m -> m.startsWith(refusal)).toList();
				assertEquals(1, errors.size(), "once per step: " + errors);
				assertTrue(errors.get(0).contains("offered groups: X25519MLKEM768"), errors.get(0));
				assertFalse(errors.get(0).contains("removed before handshake completed"), "not the connect failure: " + errors.get(0));
			} finally {
				detachCapture(capture);
			}
		}
	}

	@Test
	void aStopWithARequireHandshakeInFlightLogsNoRefusal() throws Exception {
		final var held = new CopyOnWriteArrayList<Socket>();
		try (final var server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress())) {
			// accepts TCP and never answers: the client's handshake stays in flight
			final var acceptor = new Thread(() -> {
				try {
					while (true) {
						held.add(server.accept());
					}
				} catch (final IOException closed) {
					// the test closed the server
				}
			}, "stalling-server");
			acceptor.setDaemon(true);
			acceptor.start();
			final var stepId = uniqueStep("stop-mid-handshake");
			final var capture = attachCapture();
			try {
				final var config = storageConfig("require", "BCJSSE");
				config.val("net-node-port", server.getLocalPort());
				config.val("net-timeoutMilliSec", 30_000);
				final var driver = newDriver(stepId, config);
				final NettyStorageDriverBase<Item, Operation<Item>> base = driver;
				// on the driver's own event loops, which its stop shuts down
				final var connect = base.connectUnpooled(
								new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getLocalPort()), 5_000);
				connect.syncUninterruptibly();
				final var ssl = connect.channel().pipeline().get(SslHandler.class);
				final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
				while (held.isEmpty() && System.nanoTime() < deadline) {
					Thread.sleep(10);
				}
				assertFalse(held.isEmpty(), "the server accepted");
				assertFalse(ssl.handshakeFuture().isDone(), "the handshake is in flight");
				driver.close();
				assertTrue(ssl.handshakeFuture().isDone(), "the stop ended the handshake");
				assertFalse(ssl.handshakeFuture().isSuccess());
				awaitLogBarrier(capture, stepId);
				assertEquals(0, capture.countMessagesContaining(stepId + ": TLS handshake failed"), capture.messages().toString());
			} finally {
				detachCapture(capture);
				for (final var socket : held) {
					socket.close();
				}
			}
		}
	}

	@Test
	void offNegotiatesAClassicalGroupWithAServerThatPrefersPqc() throws Exception {
		for (final var serverStack : pqcServerStacks()) {
			try (final var server = TlsServer.start(serverStack, ecKeys, List.of("TLSv1.3"),
							List.of("X25519MLKEM768", "x25519", "secp256r1"), null)) {
				for (final var jsseProvider : java.util.Arrays.asList(null, "SunJSSE", "BCJSSE", "auto")) {
					for (final var groups : List.of(DEFAULT_GROUPS, List.<String> of())) {
						final var result = handshake("off", jsseProvider, groups, server);
						final var label = serverStack + " jsseProvider=" + jsseProvider + " groups=" + groups + ": " + result;
						assertTrue(result.success(), label);
						assertEquals("x25519", result.group(), label);
						assertEquals("SunJSSE", result.stack(), label);
						assertFalse(result.observerLeft(), label);
					}
				}
			}
		}
	}

	@Test
	void preferStillNegotiatesTheHybridGroup() throws Exception {
		try (final var server = TlsServer.start(bcjsse(), ecKeys, List.of("TLSv1.3"),
						List.of("X25519MLKEM768", "x25519", "secp256r1"), null)) {
			final var result = handshake("prefer", "BCJSSE", DEFAULT_GROUPS, server);
			assertTrue(result.success(), result.toString());
			assertEquals("X25519MLKEM768", result.group());
		}
	}

	@Test
	void observerReadsTheGroupAfterAHelloRetryRequest() throws Exception {
		// the client sends a key share for its first group only; a P-256-only server asks again
		try (final var server = TlsServer.start(null, ecKeys, List.of("TLSv1.3"), List.of("secp256r1"), null)) {
			for (final var jsseProvider : List.of("SunJSSE", "BCJSSE")) {
				final var result = handshake("prefer", jsseProvider, DEFAULT_GROUPS, server);
				assertTrue(result.success(), result.toString());
				assertEquals("secp256r1", result.group(), jsseProvider);
			}
		}
	}

	@Test
	void observerReadsTheTls12Curve() throws Exception {
		try (final var server = TlsServer.start(null, ecKeys, List.of("TLSv1.2"), List.of("secp256r1"), null)) {
			for (final var jsseProvider : List.of("SunJSSE", "BCJSSE")) {
				final var result = handshake("prefer", jsseProvider, DEFAULT_GROUPS, server);
				assertTrue(result.success(), result.toString());
				assertEquals("TLSv1.2", result.protocol());
				assertEquals("secp256r1", result.group(), jsseProvider);
			}
		}
	}

	@Test
	void noObserverIsAddedOnceTheDriverHasLoggedAHandshake() throws Exception {
		try (final var server = TlsServer.start(null, ecKeys, List.of("TLSv1.3"), List.of("x25519"), null);
						final var driver = newDriver(uniqueStep("observer"), config("prefer", "BCJSSE", DEFAULT_GROUPS, null, server))) {
			final var first = connect(driver, server);
			assertTrue(first.success());
			final var channel = open(driver, server);
			try {
				assertNull(channel.pipeline().get(TlsHandshakeGroupObserver.class), "the second connection has no observer");
			} finally {
				channel.close().syncUninterruptibly();
			}
		}
	}

	private static void assertRefused(final List<Result> results) {
		for (final var result : results) {
			assertFalse(result.success(), result.toString());
			assertFalse(result.observerLeft(), "the observer is gone after a failed handshake");
		}
		final var errors = results.get(0).errors();
		assertEquals(1, errors.size(), "one ERROR per step for two refused connections and two drivers: " + errors);
		assertTrue(errors.get(0).contains("pqcMode=require"), errors.get(0));
		assertTrue(errors.get(0).contains("offered groups: X25519MLKEM768"), errors.get(0));
	}

	/** Two drivers of one step, each with one refused connection; the step's ERRORs are in each result. */
	private List<Result> handshakeTwice(
					final String mode, final String jsseProvider, final List<String> groups, final List<String> ciphers,
					final TlsServer server) throws Exception {
		final var stepId = uniqueStep("refused");
		final var capture = attachCapture();
		try {
			final var results = new ArrayList<Result>();
			for (int i = 0; i < 2; i++) {
				try (final var driver = newDriver(stepId, config(mode, jsseProvider, groups, ciphers, server))) {
					results.add(connect(driver, server));
				}
			}
			capture.awaitMessageContaining(stepId + ": TLS handshake failed", 5000);
			// every line the drivers logged, a duplicate ERROR included, has reached the capture
			capture.drain();
			final var errors = new ArrayList<String>();
			for (final var message : capture.messages()) {
				if (message.startsWith(stepId + ": TLS handshake failed")) {
					errors.add(message);
				}
			}
			final var out = new ArrayList<Result>();
			for (final var r : results) {
				out.add(r.withErrors(errors));
			}
			return out;
		} finally {
			detachCapture(capture);
		}
	}

	private Result handshake(final String mode, final String jsseProvider, final List<String> groups, final TlsServer server)
					throws Exception {
		return handshake(mode, jsseProvider, groups, null, server);
	}

	private Result handshake(
					final String mode, final String jsseProvider, final List<String> groups, final List<String> ciphers,
					final TlsServer server) throws Exception {
		final var capture = attachCapture();
		try (final var driver = newDriver(uniqueStep("hs"), config(mode, jsseProvider, groups, ciphers, server))) {
			final var result = connect(driver, server);
			if (!result.success()) {
				return result;
			}
			// the line comes from the event loop, through the logger's own thread
			capture.awaitMessageContaining("negotiated TLS protocol=", 5000);
			for (final var message : capture.messages()) {
				final var m = NEGOTIATED.matcher(message);
				if (m.find()) {
					return result.withLine(m.group(1), m.group(3), m.group(4));
				}
			}
			return result;
		} finally {
			detachCapture(capture);
		}
	}

	private static Config config(
					final String mode, final String jsseProvider, final List<String> groups, final List<String> ciphers,
					final TlsServer server) {
		final var config = storageConfig(mode, jsseProvider, groups);
		config.val("net-node-port", server.port());
		if (ciphers != null) {
			config.val("net-ssl-ciphers", ciphers);
		}
		return config;
	}

	/** Connects through the driver's own handlers and waits until the driver's handshake listener has run. */
	private static Result connect(final NettyStorageDriverMock<Item, Operation<Item>> driver, final TlsServer server)
					throws Exception {
		final var channel = open(driver, server);
		try {
			final var ssl = channel.pipeline().get(SslHandler.class);
			ssl.handshakeFuture().awaitUninterruptibly(10, TimeUnit.SECONDS);
			// listeners run on the event loop in order: a later task sees the driver's listener done
			channel.eventLoop().submit(() -> {}).syncUninterruptibly();
			final boolean observerLeft = channel.pipeline().get(TlsHandshakeGroupObserver.class) != null;
			final var cause = ssl.handshakeFuture().cause();
			return new Result(ssl.handshakeFuture().isSuccess(), observerLeft, null, null, null, List.of(),
							cause == null ? null : cause.toString(), server.lastError());
		} finally {
			channel.close().syncUninterruptibly();
		}
	}

	/**
	 * Waits until a line logged now on the driver's error logger has arrived, so that every line the driver
	 * logged before it has arrived too: the loggers deliver through their own thread, in order.
	 */
	private static void awaitLogBarrier(final CapturingAppender capture, final String stepId) throws InterruptedException {
		final var barrier = stepId + ": log barrier " + java.util.UUID.randomUUID();
		Loggers.ERR.warn(barrier);
		assertTrue(capture.awaitMessageContaining(barrier, 5000), "the barrier line arrived");
	}

	/**
	 * Connects through the driver's own handlers to {@code port}, which may refuse the TCP connect, and
	 * returns whether the handshake succeeded once the driver's handshake listener has run.
	 */
	private static boolean attempt(final NettyStorageDriverMock<Item, Operation<Item>> driver, final int port) {
		final NettyStorageDriverBase<Item, Operation<Item>> base = driver;
		final var ssl = new AtomicReference<SslHandler>();
		final var connect = new Bootstrap()
						.group(group)
						.channel(NioSocketChannel.class)
						.handler(new ChannelInitializer<SocketChannel>() {
							@Override
							protected void initChannel(final SocketChannel ch) {
								base.appendHandlers(ch);
								ssl.set(ch.pipeline().get(SslHandler.class));
							}
						})
						.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
		connect.awaitUninterruptibly(10, TimeUnit.SECONDS);
		final var handshake = ssl.get().handshakeFuture();
		handshake.awaitUninterruptibly(10, TimeUnit.SECONDS);
		// listeners run on the event loop in order: a later task sees the driver's listener done
		connect.channel().eventLoop().submit(() -> {}).syncUninterruptibly();
		connect.channel().close().syncUninterruptibly();
		return handshake.isSuccess();
	}

	private static Channel open(final NettyStorageDriverMock<Item, Operation<Item>> driver, final TlsServer server) {
		final NettyStorageDriverBase<Item, Operation<Item>> base = driver;
		return new Bootstrap()
						.group(group)
						.channel(NioSocketChannel.class)
						.handler(new ChannelInitializer<SocketChannel>() {
							@Override
							protected void initChannel(final SocketChannel ch) {
								base.appendHandlers(ch);
							}
						})
						.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.port()))
						.syncUninterruptibly()
						.channel();
	}

	private record Result(
					boolean success, boolean observerLeft, String protocol, String group, String stack, List<String> errors,
					String clientError, String serverError) {

		Result withLine(final String protocol, final String group, final String stack) {
			return new Result(success, observerLeft, protocol, group, stack, errors, clientError, serverError);
		}

		Result withErrors(final List<String> errors) {
			return new Result(success, observerLeft, protocol, group, stack, errors, clientError, serverError);
		}
	}

	/** Server stacks that can negotiate X25519MLKEM768 on this JDK: BCJSSE, and SunJSSE from JDK 24. */
	private static List<Provider> pqcServerStacks() {
		final var stacks = new ArrayList<Provider>();
		stacks.add(bcjsse());
		if (JDK_HAS_HYBRID) {
			stacks.add(null);
		}
		return stacks;
	}

	private static Provider bcjsse() {
		return new BouncyCastleJsseProvider(new BouncyCastleProvider());
	}

	private static final String KEY_PASSWORD = "loopback";

	private static KeyStore keys(final Path dir, final String keyAlg) throws Exception {
		final var keystore = dir.resolve(keyAlg + ".p12");
		final var password = KEY_PASSWORD;
		final var keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
		final var log = dir.resolve(keyAlg + "-keytool.log");
		final var cmd = new ArrayList<>(List.of(keytool, "-genkeypair", "-alias", "server", "-keyalg", keyAlg));
		cmd.addAll("EC".equals(keyAlg) ? List.of("-groupname", "secp256r1") : List.of("-keysize", "2048"));
		cmd.addAll(List.of("-dname", "CN=localhost", "-validity", "2", "-storetype", "PKCS12",
						"-keystore", keystore.toString(), "-storepass", password, "-keypass", password));
		final var process = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
		try {
			if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
				throw new IllegalStateException("keytool failed: " + Files.readString(log));
			}
		} finally {
			if (process.isAlive()) {
				process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
			}
		}
		final var store = KeyStore.getInstance("PKCS12");
		try (final var in = Files.newInputStream(keystore)) {
			store.load(in, password.toCharArray());
		}
		return store;
	}

	/** Key managers of the server's own stack: BCJSSE does not take the JDK's. */
	private static KeyManager[] keyManagers(final Provider stack, final KeyStore store) throws Exception {
		final var factory = stack == null
						? KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
						: KeyManagerFactory.getInstance("PKIX", stack);
		factory.init(store, KEY_PASSWORD.toCharArray());
		return factory.getKeyManagers();
	}

	/** A loopback TLS server that completes handshakes and then reads until the client closes. */
	private static final class TlsServer implements AutoCloseable {

		private final SSLServerSocket socket;
		private final Thread acceptor;
		private volatile String lastError;

		private TlsServer(final SSLServerSocket socket) {
			this.socket = socket;
			this.acceptor = new Thread(this::serve, "loopback-tls-server");
			this.acceptor.setDaemon(true);
			this.acceptor.start();
		}

		/** A server on {@code stack} ({@code null} for the JDK default) with the given protocols, groups and suites. */
		static TlsServer start(
						final Provider stack, final KeyStore keys, final List<String> protocols, final List<String> groups,
						final List<String> ciphers) throws Exception {
			final var context = stack == null ? SSLContext.getInstance("TLS") : SSLContext.getInstance("TLS", stack);
			context.init(keyManagers(stack, keys), null, null);
			final var socket = (SSLServerSocket) context.getServerSocketFactory()
							.createServerSocket(0, 16, InetAddress.getLoopbackAddress());
			final var params = socket.getSSLParameters();
			params.setProtocols(protocols.toArray(new String[0]));
			if (groups != null) {
				params.setNamedGroups(groups.toArray(new String[0]));
			}
			if (ciphers != null) {
				params.setCipherSuites(ciphers.toArray(new String[0]));
			}
			socket.setSSLParameters(params);
			return new TlsServer(socket);
		}

		String lastError() {
			return lastError;
		}

		int port() {
			return socket.getLocalPort();
		}

		private void serve() {
			while (!socket.isClosed()) {
				try {
					final var client = (SSLSocket) socket.accept();
					final var handler = new Thread(() -> {
						try (client) {
							client.setSoTimeout(10_000);
							client.startHandshake();
							final var in = client.getInputStream();
							while (in.read() >= 0) {
								// discard until the client closes
							}
						} catch (final IOException | RuntimeException e) {
							// refused handshakes are the point of several tests; kept for failure messages
							lastError = e.toString();
						}
					}, "loopback-tls-conn");
					handler.setDaemon(true);
					handler.start();
				} catch (final IOException closed) {
					return;
				}
			}
		}

		@Override
		public void close() throws Exception {
			socket.close();
			acceptor.join(5_000);
		}
	}
}

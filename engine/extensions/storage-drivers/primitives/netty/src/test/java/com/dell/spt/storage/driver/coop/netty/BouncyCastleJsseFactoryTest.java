package com.dell.spt.storage.driver.coop.netty;

import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.DEFAULT_GROUPS;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.JDK;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.exchange;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.newDriver;
import static com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.storageConfig;
import static com.dell.spt.storage.driver.coop.netty.NettyPqcTlsSelectionTest.assertSplitAead;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.Outcome;
import com.dell.spt.storage.driver.coop.netty.PqcTlsLoopback.Server;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.handler.ssl.SslContext;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.security.Provider;
import java.security.SecureRandom;
import java.security.Security;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import javax.crypto.Cipher;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLEngine;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.bouncycastle.tls.crypto.impl.TlsAEADCipherImpl;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCryptoProvider;
import org.bouncycastle.tls.crypto.impl.jcajce.JceAEADCipherImpl;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Bouncy Castle TLS with the JDK's AEAD ciphers, and the driver without the Bouncy Castle classes. */
class BouncyCastleJsseFactoryTest {

	private static final List<String> TLS13 = List.of("TLSv1.3");
	private static final int BYTES = 1024 * 1024;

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
		clientGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
	}

	@Test
	void aesGcmComesFromTheJdkAndOtherCiphersFallBackToBouncyCastle() throws Exception {
		final var crypto = (BouncyCastleJsseFactory.SplitAeadTlsCrypto) new BouncyCastleJsseFactory.SplitAeadTlsCryptoProvider(
						new BouncyCastleProvider()).create(new SecureRandom());
		final var jdkAesGcm = Cipher.getInstance("AES/GCM/NoPadding").getProvider().getName();
		assertNotEquals("BC", jdkAesGcm);
		for (final int keySize : new int[]{16, 32
		}) {
			for (final boolean encrypting : new boolean[]{true, false
			}) {
				final var impl = crypto.createAEADCipher("AES/GCM/NoPadding", "AES", keySize, encrypting);
				assertEquals(jdkAesGcm, cipherProvider(impl), "AES-" + keySize * 8 + "-GCM encrypting=" + encrypting);
			}
		}
		// The JDK has no ARIA: Bouncy Castle keeps it
		final var aria = crypto.createAEADCipher("ARIA/GCM/NoPadding", "ARIA", 16, true);
		assertEquals("BC", cipherProvider(aria));
		// Control: the unsplit crypto, as SPT built it up to 5.17.1, takes AES-GCM from Bouncy Castle
		final var unsplit = new JcaTlsCryptoProvider().setProvider(new BouncyCastleProvider()).create(new SecureRandom());
		final var method = unsplit.getClass().getDeclaredMethod("createAEADCipher", String.class, String.class, int.class, boolean.class);
		method.setAccessible(true);
		assertEquals("BC", cipherProvider((TlsAEADCipherImpl) method.invoke(unsplit, "AES/GCM/NoPadding", "AES", 16, true)));
	}

	@Test
	void bcjsseNameAndClassNameBothGetTheSplitAead() throws Exception {
		final var providersBefore = providerNames();
		assertSplitAead(resolve("BCJSSE"));
		assertSplitAead(resolve("bcjsse"));
		assertSplitAead(resolve("org.bouncycastle.jsse.provider.BouncyCastleJsseProvider"));
		assertEquals(providersBefore, providerNames(), "nothing is registered JVM-wide");
	}

	@Test
	void aBcjsseRegisteredJvmWideIsNotUsed() throws Exception {
		// BCJSSE always means SPT's own, with the JDK's AES-GCM, also when the JVM has one registered
		final var registered = new BouncyCastleJsseProvider(new BouncyCastleProvider());
		assertNull(Security.getProvider("BCJSSE"), "test precondition: BCJSSE not registered");
		Security.addProvider(registered);
		try {
			assertSame(registered, Security.getProvider("BCJSSE"));
			for (final var name : List.of("BCJSSE", "bcjsse", " BCJSSE ", BouncyCastleJsseProvider.class.getName())) {
				final var provider = resolve(name);
				assertNotSame(registered, provider, name);
				assertSplitAead(provider);
			}
			// Explicit BCJSSE, and auto's fallback to it (pure ML-KEM goes to Bouncy Castle on every JDK)
			for (final var config : List.of(
							storageConfig("prefer", "BCJSSE", DEFAULT_GROUPS, TLS13, null),
							storageConfig("require", "BCJSSE", DEFAULT_GROUPS, TLS13, null),
							storageConfig("prefer", "auto", List.of("MLKEM768", "x25519"), TLS13, null))) {
				try (final var driver = newDriver(config)) {
					final var provider = PqcTlsLoopback.jsseProvider(PqcTlsLoopback.sslContext(driver));
					assertNotSame(registered, provider);
					assertSplitAead(provider);
				}
			}
		} finally {
			Security.removeProvider(registered.getName());
		}
	}

	@Test
	void otherExplicitProvidersAreUsedAsGiven() throws Exception {
		assertSame(Security.getProvider("SunJSSE"), resolve("SunJSSE"));
	}

	@Test
	void aes128GcmBothDirections() throws Exception {
		final var outcome = splitExchange(TLS13, List.of("TLS_AES_128_GCM_SHA256"));
		assertEquals("TLS_AES_128_GCM_SHA256", outcome.cipher());
		assertEquals("X25519MLKEM768", outcome.group());
	}

	@Test
	void aes256GcmBothDirections() throws Exception {
		final var outcome = splitExchange(TLS13, List.of("TLS_AES_256_GCM_SHA384"));
		assertEquals("TLS_AES_256_GCM_SHA384", outcome.cipher());
		assertEquals("X25519MLKEM768", outcome.group());
	}

	@Test
	void tls12AesGcmBothDirections() throws Exception {
		final var outcome = splitExchange(List.of("TLSv1.2"), null);
		assertEquals("TLSv1.2", outcome.protocol());
		assertTrue(outcome.cipher().startsWith("TLS_ECDHE_") && outcome.cipher().contains("_GCM_"), outcome.toString());
		assertEquals("x25519", outcome.group(), "TLS 1.2 has no hybrid group: the first classical one");
	}

	@Test
	void chacha20Poly1305StillWorks() throws Exception {
		// bctls builds ChaCha20-Poly1305 without createAEADCipher, so it stays on Bouncy Castle's code
		final var outcome = splitExchange(TLS13, List.of("TLS_CHACHA20_POLY1305_SHA256"));
		assertEquals("TLS_CHACHA20_POLY1305_SHA256", outcome.cipher());
	}

	@Test
	void withoutBouncyCastleClassesTheDriverStillLoadsAndFallsBack() throws Exception {
		final var loader = new NoBouncyCastleLoader();
		final var driverClass = loader.loadClass("com.dell.spt.storage.driver.coop.netty.mock.NettyStorageDriverMock");
		assertSame(loader, driverClass.getClassLoader());
		assertThrows(ClassNotFoundException.class, () -> loader.loadClass(BouncyCastleJsseProvider.class.getName()));

		final var capture = attachCapture();
		try {
			// off never needs Bouncy Castle
			assertEquals("SunJSSE", stackOf(newIsolatedDriver(driverClass, isolatedConfig("off", "auto"))));
			// explicit BCJSSE: prefer warns and runs on the JDK, require stops
			assertEquals("SunJSSE", stackOf(newIsolatedDriver(driverClass, isolatedConfig("prefer", "BCJSSE"))));
			assertTrue(capture.contains("PQC TLS provider \"BCJSSE\" is unavailable"));
			final var refused = assertThrows(
							InvocationTargetException.class,
							() -> newIsolatedDriver(driverClass, isolatedConfig("require", "BCJSSE")));
			assertInstanceOf(IllegalConfigurationException.class, refused.getCause());
			// auto needs Bouncy Castle only where the JDK offers no hybrid group
			capture.clear();
			assertEquals("SunJSSE", stackOf(newIsolatedDriver(driverClass, isolatedConfig("prefer", "auto"))));
			if (JDK >= 25) {
				assertEquals("SunJSSE", stackOf(newIsolatedDriver(driverClass, isolatedConfig("require", "auto"))));
				assertTrue(!capture.contains("is unavailable"), capture.messages.toString());
			} else {
				assertTrue(capture.contains("PQC TLS provider \"BCJSSE\" is unavailable"));
				final var requireAuto = assertThrows(
								InvocationTargetException.class,
								() -> newIsolatedDriver(driverClass, isolatedConfig("require", "auto")));
				assertInstanceOf(IllegalConfigurationException.class, requireAuto.getCause());
			}
		} finally {
			detachCapture(capture);
		}
	}

	/**
	 * An exchange through explicit BCJSSE, which also checks the record ciphers of the live connection: AES-GCM is
	 * the JDK's (SunJCE) in both directions, ChaCha20-Poly1305 stays on Bouncy Castle's code.
	 */
	private static Outcome splitExchange(final List<String> protocols, final List<String> ciphers) throws Exception {
		try (final var server = new Server(serverKeys, DEFAULT_GROUPS, protocols, BYTES);
						final var driver = newDriver(storageConfig("prefer", "BCJSSE", DEFAULT_GROUPS, protocols, ciphers))) {
			final var recordCiphers = new ArrayList<String>();
			final var outcome = exchange(driver, clientGroup, server, BYTES, BYTES, engine -> recordCiphers.addAll(recordCipherProviders(engine)));
			System.out.printf(
							Locale.ROOT,
							"PQC-SPLIT JDK=%d protocols=%s ciphers=%s -> %s recordCiphers=%s%n",
							JDK,
							protocols,
							ciphers,
							outcome,
							recordCiphers);
			assertEquals("BCJSSE", outcome.stack());
			assertSplitAead(outcome.provider());
			final var expected = outcome.cipher().contains("_GCM_") ? "SunJCE" : "BC";
			assertEquals(List.of(expected, expected), recordCiphers, "read and write record ciphers: " + outcome);
			return outcome;
		}
	}

	/**
	 * The providers of the read and write record ciphers on a live Bouncy Castle client engine, read from bctls's
	 * record stream: a bctls upgrade that builds AES-GCM by another route than {@code createAEADCipher} fails here.
	 */
	private static List<String> recordCipherProviders(final SSLEngine engine) {
		try {
			final Object recordStream = field(field(engine, "protocol"), "recordStream");
			final var providers = new ArrayList<String>();
			for (final var direction : List.of("readCipher:decryptCipher", "writeCipher:encryptCipher")) {
				final var names = direction.split(":");
				final Object impl = field(field(recordStream, names[0]), names[1]);
				if (impl instanceof JceAEADCipherImpl jce) {
					providers.add(cipherProvider(jce));
				} else {
					// Bouncy Castle's own AEAD (ChaCha20-Poly1305), not a JCE cipher
					assertTrue(impl.getClass().getName().startsWith("org.bouncycastle."), impl.getClass().getName());
					providers.add("BC");
				}
			}
			return providers;
		} catch (final Exception e) {
			throw new AssertionError("cannot read the record ciphers of " + engine.getClass().getName(), e);
		}
	}

	private static Object field(final Object target, final String name) throws ReflectiveOperationException {
		for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
			try {
				final Field field = type.getDeclaredField(name);
				field.setAccessible(true);
				return field.get(target);
			} catch (final NoSuchFieldException ignored) {
				// look in the superclass
			}
		}
		throw new NoSuchFieldException(target.getClass().getName() + "." + name);
	}

	private static Provider resolve(final String name) throws Exception {
		final var method = NettyStorageDriverBase.class.getDeclaredMethod("resolveJsseProvider", String.class);
		method.setAccessible(true);
		final var provider = (Provider) method.invoke(null, name);
		assertNotNull(provider, name);
		return provider;
	}

	private static String cipherProvider(final TlsAEADCipherImpl impl) throws Exception {
		assertInstanceOf(JceAEADCipherImpl.class, impl);
		final var field = JceAEADCipherImpl.class.getDeclaredField("cipher");
		field.setAccessible(true);
		return ((Cipher) field.get(impl)).getProvider().getName();
	}

	private static List<String> providerNames() {
		final var names = new ArrayList<String>();
		for (final var provider : Security.getProviders()) {
			names.add(provider.getName());
		}
		return names;
	}

	private static Config isolatedConfig(final String mode, final String jsse) {
		return storageConfig(mode, jsse, DEFAULT_GROUPS, List.of("TLSv1.3", "TLSv1.2"), null);
	}

	private static AutoCloseable newIsolatedDriver(final Class<?> driverClass, final Config config) throws Exception {
		return (AutoCloseable) driverClass
						.getConstructor(String.class, DataInput.class, Config.class, boolean.class, int.class)
						.newInstance(
										"no-bc",
										DataInput.instance(null, "7a42d9c483244167", new SizeInBytes("64KB"), 16, false, 0.0, true),
										config,
										false,
										1);
	}

	private static String stackOf(final AutoCloseable driver) throws Exception {
		try (driver) {
			Class<?> base = driver.getClass();
			while (!base.getSimpleName().equals("NettyStorageDriverBase")) {
				base = base.getSuperclass();
			}
			final var field = base.getDeclaredField("sslCtx");
			field.setAccessible(true);
			return PqcTlsLoopback.jsseProvider((SslContext) field.get(driver)).getName();
		}
	}

	/**
	 * Loads the netty driver package itself, child first, and refuses every Bouncy Castle class, as when the netty jar
	 * is built without them. Everything else comes from the test class path.
	 */
	static final class NoBouncyCastleLoader extends URLClassLoader {

		private static final String DRIVER_PACKAGE = "com.dell.spt.storage.driver.coop.netty.";

		NoBouncyCastleLoader() {
			super(new URL[]{
					codeSource(NettyStorageDriverBase.class), codeSource(BouncyCastleJsseFactoryTest.class)
			}, BouncyCastleJsseFactoryTest.class.getClassLoader());
		}

		private static URL codeSource(final Class<?> type) {
			return type.getProtectionDomain().getCodeSource().getLocation();
		}

		@Override
		protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
			if (name.startsWith("org.bouncycastle.")) {
				throw new ClassNotFoundException(name);
			}
			if (!name.startsWith(DRIVER_PACKAGE)) {
				return super.loadClass(name, resolve);
			}
			synchronized (getClassLoadingLock(name)) {
				var type = findLoadedClass(name);
				if (type == null) {
					try {
						type = findClass(name);
					} catch (final ClassNotFoundException e) {
						type = super.loadClass(name, false);
					}
				}
				if (resolve) {
					resolveClass(type);
				}
				return type;
			}
		}
	}

	private static CapturingAppender attachCapture() {
		final var msgLogger = (Logger) Loggers.MSG;
		final var previousLevel = msgLogger.getLevel();
		final var levelChanged = previousLevel == null
						|| (previousLevel.isMoreSpecificThan(Level.INFO) && !Level.INFO.equals(previousLevel));
		final var appender = new CapturingAppender(msgLogger, previousLevel, levelChanged);
		appender.start();
		msgLogger.addAppender(appender);
		if (levelChanged) {
			msgLogger.setLevel(Level.INFO);
		}
		try {
			appender.clear();
		} catch (final Throwable t) {
			detachCapture(appender);
			throw t;
		}
		return appender;
	}

	private static void detachCapture(final CapturingAppender appender) {
		try {
			appender.drain(2_000, false);
		} finally {
			appender.logger.removeAppender(appender);
			if (appender.levelChanged) {
				appender.logger.setLevel(appender.previousLevel);
			}
			appender.stop();
		}
	}

	private static final class CapturingAppender extends AbstractAppender {

		private static final AtomicLong SEQ = new AtomicLong();

		private final Logger logger;
		private final List<String> messages = Collections.synchronizedList(new ArrayList<>());
		private final ConcurrentHashMap<String, CountDownLatch> fences = new ConcurrentHashMap<>();
		private final Level previousLevel;
		private final boolean levelChanged;

		private CapturingAppender(final Logger logger, final Level previousLevel, final boolean levelChanged) {
			super("netty-no-bc-capture-" + SEQ.incrementAndGet(), null, null, true, Property.EMPTY_ARRAY);
			this.logger = logger;
			this.previousLevel = previousLevel;
			this.levelChanged = levelChanged;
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

		boolean contains(final String fragment) {
			drain(10_000, true);
			synchronized (messages) {
				return messages.stream().anyMatch(m -> m.contains(fragment));
			}
		}

		void clear() {
			drain(10_000, true);
			messages.clear();
		}

		private void drain(final long timeoutMillis, final boolean failOnTimeout) {
			final var token = "netty-no-bc-fence-" + SEQ.incrementAndGet();
			final var latch = new CountDownLatch(1);
			fences.put(token, latch);
			logger.warn(token);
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
	}
}

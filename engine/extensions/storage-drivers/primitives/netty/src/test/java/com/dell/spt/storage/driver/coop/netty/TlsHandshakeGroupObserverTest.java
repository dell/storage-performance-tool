package com.dell.spt.storage.driver.coop.netty;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.storage.driver.coop.netty.TlsHandshakeGroupObserver.KeyExchange;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.embedded.EmbeddedChannel;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.bouncycastle.tls.CipherSuite;
import org.bouncycastle.tls.KeyExchangeAlgorithm;
import org.bouncycastle.tls.TlsUtils;
import org.junit.jupiter.api.Test;

class TlsHandshakeGroupObserverTest {

	private static final int RECORD_CCS = 20;
	private static final int RECORD_HANDSHAKE = 22;
	private static final int HS_SERVER_HELLO = 2;
	private static final int HS_CERTIFICATE = 11;
	private static final int HS_SERVER_KEY_EXCHANGE = 12;
	private static final int HS_SERVER_HELLO_DONE = 14;
	private static final int TLS_AES_128_GCM_SHA256 = 0x1301;
	private static final int TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 = 0xC02F;
	private static final int TLS_DHE_RSA_WITH_AES_128_GCM_SHA256 = 0x009E;
	private static final int TLS_RSA_WITH_AES_128_GCM_SHA256 = 0x009C;
	private static final byte[] HRR_RANDOM = {
			(byte) 0xCF, (byte) 0x21, (byte) 0xAD, (byte) 0x74, (byte) 0xE5, (byte) 0x9A, (byte) 0x61, (byte) 0x11,
			(byte) 0xBE, (byte) 0x1D, (byte) 0x8C, (byte) 0x02, (byte) 0x1E, (byte) 0x65, (byte) 0xB8, (byte) 0x91,
			(byte) 0xC2, (byte) 0xA2, (byte) 0x11, (byte) 0x16, (byte) 0x7A, (byte) 0xBB, (byte) 0x8C, (byte) 0x5E,
			(byte) 0x07, (byte) 0x9E, (byte) 0x09, (byte) 0xE2, (byte) 0xC8, (byte) 0xA8, (byte) 0x33, (byte) 0x9C
	};

	@Test
	void readsX25519Mlkem768FromServerHelloFedOneByteAtATime() {
		final var wire = record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO, tls13ServerHello(new byte[32], 0x11ec)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		for (final byte b : wire) {
			channel.writeInbound(Unpooled.wrappedBuffer(new byte[]{b
			}));
			drainInbound(channel, forwarded);
		}
		assertArrayEquals(wire, forwarded.toByteArray(), "every byte is forwarded unchanged");
		assertEquals("X25519MLKEM768", observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer), "the observer removes itself");
		channel.finishAndReleaseAll();
	}

	@Test
	void skipsHelloRetryRequestAndReadsTheFollowingServerHello() {
		final var hrr = record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO,
						serverHello(HRR_RANDOM, concat(ext(0x002b, 0x03, 0x04), ext(0x0033, 0x00, 0x17)))));
		final var ccs = record(RECORD_CCS, new byte[]{1
		});
		final var serverHello = record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO, tls13ServerHello(new byte[32], 0x0017)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		channel.writeInbound(Unpooled.wrappedBuffer(hrr));
		assertNull(observer.negotiatedGroup(), "a HelloRetryRequest names no negotiated group");
		assertNotNull(channel.pipeline().context(observer), "the observer waits for the real ServerHello");
		channel.writeInbound(Unpooled.wrappedBuffer(ccs));
		channel.writeInbound(Unpooled.wrappedBuffer(serverHello));
		assertEquals("secp256r1", observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void reportsPskOnlyResumptionWithoutKeyShare() {
		final var body = serverHello(new byte[32], concat(ext(0x002b, 0x03, 0x04), ext(0x0029, 0x00, 0x00)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		channel.writeInbound(Unpooled.wrappedBuffer(record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO, body))));
		assertEquals(TlsHandshakeGroupObserver.RESUMED_PSK, observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void readsTls12CurveAfterACertificateLargerThanTheBound() {
		final var certificate = new byte[20_000];
		Arrays.fill(certificate, (byte) 0x5a);
		final var wire = concat(
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO,
										serverHello(new byte[32], null, TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256))),
						// a 20 KB Certificate message spans two records
						records(RECORD_HANDSHAKE, handshake(HS_CERTIFICATE, certificate), 16_384),
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_KEY_EXCHANGE, new byte[]{3, 0x00, 0x1d, 1, 0
						})));
		assertTrue(certificate.length > TlsHandshakeGroupObserver.MAX_BUFFERED_BYTES);
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		channel.writeInbound(Unpooled.wrappedBuffer(wire));
		drainInbound(channel, forwarded);
		assertArrayEquals(wire, forwarded.toByteArray());
		assertEquals("x25519", observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void reportsNoneForTls12WithoutServerKeyExchange() {
		final var wire = concat(
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO,
										serverHello(new byte[32], ext(0xff01, 0x00), TLS_RSA_WITH_AES_128_GCM_SHA256))),
						record(RECORD_HANDSHAKE, handshake(HS_CERTIFICATE, new byte[600])),
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO_DONE, new byte[0])));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		channel.writeInbound(Unpooled.wrappedBuffer(wire));
		assertEquals(TlsHandshakeGroupObserver.NONE, observer.negotiatedGroup(), "RSA key exchange has no group");
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void reportsDheForATls12DheServerKeyExchangeWhosePrimeLengthLooksLikeANamedCurve() {
		// ServerDHParams of a 6144-bit prime: dh_p length 0x0300, whose high byte is the named-curve type
		final var dhParams = new byte[2 + 768 + 3 + 2 + 256];
		dhParams[0] = 0x03;
		dhParams[1] = 0x00;
		dhParams[2] = (byte) 0xff;
		dhParams[770] = 0x00;
		dhParams[771] = 0x01;
		dhParams[772] = 0x02;
		dhParams[773] = 0x01;
		dhParams[774] = 0x00;
		final var wire = concat(
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO,
										serverHello(new byte[32], ext(0xff01, 0x00), TLS_DHE_RSA_WITH_AES_128_GCM_SHA256))),
						record(RECORD_HANDSHAKE, handshake(HS_CERTIFICATE, new byte[600])),
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_KEY_EXCHANGE, dhParams)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		channel.writeInbound(Unpooled.wrappedBuffer(wire));
		drainInbound(channel, forwarded);
		assertArrayEquals(wire, forwarded.toByteArray());
		assertEquals(TlsHandshakeGroupObserver.DHE, observer.negotiatedGroup(), "not the curve 0x00ff");
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void readsServerHelloSplitAcrossTwoRecords() {
		final var message = handshake(HS_SERVER_HELLO, tls13ServerHello(new byte[32], 0x11ec));
		// the handshake header and the start of the body in one record, the rest in the next
		final var wire = concat(
						record(RECORD_HANDSHAKE, Arrays.copyOfRange(message, 0, 20)),
						record(RECORD_HANDSHAKE, Arrays.copyOfRange(message, 20, message.length)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		channel.writeInbound(Unpooled.wrappedBuffer(Arrays.copyOfRange(wire, 0, 7)));
		channel.writeInbound(Unpooled.wrappedBuffer(Arrays.copyOfRange(wire, 7, wire.length)));
		drainInbound(channel, forwarded);
		assertArrayEquals(wire, forwarded.toByteArray());
		assertEquals("X25519MLKEM768", observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void readsServerHelloWhoseHandshakeHeaderIsSplitAcrossRecords() {
		final var message = handshake(HS_SERVER_HELLO, tls13ServerHello(new byte[32], 0x001d));
		final var wire = concat(
						record(RECORD_HANDSHAKE, Arrays.copyOfRange(message, 0, 2)),
						record(RECORD_HANDSHAKE, Arrays.copyOfRange(message, 2, message.length)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		channel.writeInbound(Unpooled.wrappedBuffer(wire));
		assertEquals("x25519", observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void truncatedServerHelloForwardsBytesAndReportsNothing() {
		final var wire = record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO, tls13ServerHello(new byte[32], 0x11ec)));
		final var truncated = Arrays.copyOf(wire, wire.length - 30);
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		channel.writeInbound(Unpooled.wrappedBuffer(truncated));
		drainInbound(channel, forwarded);
		assertArrayEquals(truncated, forwarded.toByteArray());
		assertNull(observer.negotiatedGroup());
		// the connection closes before the rest arrives: nothing throws, and the driver's handshake listener
		// removes the observer (see NettyPqcHandshakeLoopbackTest)
		channel.finishAndReleaseAll();
	}

	@Test
	void malformedServerHelloRemovesObserverWithoutFailingTheConnection() {
		// a ServerHello body far shorter than its fixed fields, framed correctly
		final var wire = record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO, new byte[]{3, 3, 1, 2, 3
		}));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		channel.writeInbound(Unpooled.wrappedBuffer(wire));
		drainInbound(channel, forwarded);
		assertArrayEquals(wire, forwarded.toByteArray());
		assertNull(observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.checkException();
		channel.finishAndReleaseAll();
	}

	@Test
	void serverHelloLongerThanTheBoundRemovesObserver() {
		final var header = new byte[]{HS_SERVER_HELLO, 0, (byte) 0x50, 0
		}; // claims 20480 bytes
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		channel.writeInbound(Unpooled.wrappedBuffer(record(RECORD_HANDSHAKE, header)));
		assertNull(observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void nonTlsBytesRemoveObserverAndAreForwarded() {
		final var wire = "HTTP/1.1 400 Bad Request\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var forwarded = new ByteArrayOutputStream();
		channel.writeInbound(Unpooled.wrappedBuffer(wire));
		drainInbound(channel, forwarded);
		assertArrayEquals(wire, forwarded.toByteArray());
		assertNull(observer.negotiatedGroup());
		assertNull(channel.pipeline().context(observer));
		channel.finishAndReleaseAll();
	}

	@Test
	void readerIndexIsNotMoved() {
		final var wire = record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO, tls13ServerHello(new byte[32], 0x11ec)));
		final var observer = new TlsHandshakeGroupObserver();
		final var channel = new EmbeddedChannel(observer);
		final var buf = Unpooled.wrappedBuffer(wire);
		channel.writeInbound(buf);
		final ByteBuf out = channel.readInbound();
		assertEquals(0, out.readerIndex());
		assertEquals(wire.length, out.readableBytes());
		out.release();
		channel.finishAndReleaseAll();
	}

	/**
	 * IANA suites the local table holds that this Bouncy Castle does not know (RC4 and DES suites); every other entry
	 * is checked against Bouncy Castle below.
	 */
	private static final Map<Integer, KeyExchange> IANA_ONLY = Map.ofEntries(
					Map.entry(0xC007, KeyExchange.ECDHE), // TLS_ECDHE_ECDSA_WITH_RC4_128_SHA
					Map.entry(0xC011, KeyExchange.ECDHE), // TLS_ECDHE_RSA_WITH_RC4_128_SHA
					Map.entry(0xC016, KeyExchange.ECDHE), // TLS_ECDH_anon_WITH_RC4_128_SHA
					Map.entry(0x0011, KeyExchange.DHE), // TLS_DHE_DSS_EXPORT_WITH_DES40_CBC_SHA
					Map.entry(0x0012, KeyExchange.DHE), // TLS_DHE_DSS_WITH_DES_CBC_SHA
					Map.entry(0x0014, KeyExchange.DHE), // TLS_DHE_RSA_EXPORT_WITH_DES40_CBC_SHA
					Map.entry(0x0015, KeyExchange.DHE), // TLS_DHE_RSA_WITH_DES_CBC_SHA
					Map.entry(0x0017, KeyExchange.DHE), // TLS_DH_anon_EXPORT_WITH_RC4_40_MD5
					Map.entry(0x0018, KeyExchange.DHE), // TLS_DH_anon_WITH_RC4_128_MD5
					Map.entry(0x0019, KeyExchange.DHE), // TLS_DH_anon_EXPORT_WITH_DES40_CBC_SHA
					Map.entry(0x001A, KeyExchange.DHE)); // TLS_DH_anon_WITH_DES_CBC_SHA

	@Test
	void keyExchangeTableMatchesBouncyCastleForEverySuiteItKnows() throws Exception {
		final var known = new TreeMap<Integer, String>();
		final var mismatches = new ArrayList<String>();
		for (final Field field : CipherSuite.class.getFields()) {
			if (field.getType() != int.class || !Modifier.isStatic(field.getModifiers())) {
				continue;
			}
			final int suite = field.getInt(null);
			final var expected = bouncyCastleKeyExchange(suite);
			if (expected == null) {
				continue; // not a suite Bouncy Castle classifies
			}
			known.put(suite, field.getName());
			final var actual = TlsHandshakeGroupObserver.keyExchange(suite);
			if (actual != expected) {
				mismatches.add(String.format("0x%04X %s: expected %s, was %s", suite, field.getName(), expected, actual));
			}
		}
		assertTrue(known.size() > 250, "Bouncy Castle classifies " + known.size() + " suites");
		assertEquals(List.of(), mismatches);
		// The suites only the IANA registry adds are classified, and Bouncy Castle still does not know them
		IANA_ONLY.forEach((suite, kind) -> {
			assertEquals(kind, TlsHandshakeGroupObserver.keyExchange(suite), String.format("0x%04X", suite));
			assertTrue(!known.containsKey(suite), String.format("0x%04X is now known to Bouncy Castle", suite));
		});
	}

	@Test
	void keyExchangeCoversTheCommonSuites() {
		for (final int suite : List.of(0xC009, 0xC00A, 0xC013, 0xC014, 0xC023, 0xC024, 0xC027, 0xC028, 0xC02B, 0xC02C,
						0xC02F, 0xC030, 0xC072, 0xC073, 0xC076, 0xC077, 0xCCA8, 0xCCA9)) {
			assertEquals(KeyExchange.ECDHE, TlsHandshakeGroupObserver.keyExchange(suite), String.format("0x%04X", suite));
		}
		for (final int suite : List.of(0x0033, 0x0039, 0x0067, 0x006B, 0x009E, 0x009F, 0x00A2, 0x00A3, 0xCCAA)) {
			assertEquals(KeyExchange.DHE, TlsHandshakeGroupObserver.keyExchange(suite), String.format("0x%04X", suite));
		}
		// static ECDH (no ServerKeyExchange), ECDHE_PSK and DHE_PSK (a PSK hint first), RSA, TLS 1.3, unknown
		for (final int suite : List.of(0xC02D, 0xC031, 0xC074, 0xC035, 0xCCAC, 0x00AA, 0x009C, 0x1301, 0x0000, 0xFFFF, -1)) {
			assertEquals(KeyExchange.OTHER, TlsHandshakeGroupObserver.keyExchange(suite), String.format("0x%04X", suite));
		}
	}

	@Test
	void loadsAndClassifiesWithoutTheBouncyCastleClasses() throws Exception {
		final var loader = new BouncyCastleJsseFactoryTest.NoBouncyCastleLoader();
		final var observerClass = loader.loadClass(TlsHandshakeGroupObserver.class.getName());
		assertTrue(observerClass.getClassLoader() == loader, "the observer comes from the filtering loader");
		assertThrows(ClassNotFoundException.class, () -> loader.loadClass(TlsUtils.class.getName()));
		final var constructor = observerClass.getDeclaredConstructor();
		constructor.setAccessible(true);
		final var negotiatedGroup = observerClass.getDeclaredMethod("negotiatedGroup");
		negotiatedGroup.setAccessible(true);
		// a TLS 1.2 ECDHE handshake, then a DHE one: both are classified by the cipher suite
		final var ecdhe = concat(
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO,
										serverHello(new byte[32], ext(0xff01, 0x00), TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256))),
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_KEY_EXCHANGE, new byte[]{3, 0x00, 0x1d, 1, 0
						})));
		final var dhe = concat(
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_HELLO,
										serverHello(new byte[32], ext(0xff01, 0x00), TLS_DHE_RSA_WITH_AES_128_GCM_SHA256))),
						record(RECORD_HANDSHAKE, handshake(HS_SERVER_KEY_EXCHANGE, new byte[]{0x01, 0x00, 0x7f
						})));
		for (final var wire : List.of(ecdhe, dhe)) {
			final var observer = (ChannelHandler) constructor.newInstance();
			final var channel = new EmbeddedChannel(observer);
			final var forwarded = new ByteArrayOutputStream();
			channel.writeInbound(Unpooled.wrappedBuffer(wire));
			channel.checkException();
			drainInbound(channel, forwarded);
			assertArrayEquals(wire, forwarded.toByteArray());
			assertEquals(wire == ecdhe ? "x25519" : TlsHandshakeGroupObserver.DHE, negotiatedGroup.invoke(observer));
			assertNull(channel.pipeline().context(observer));
			channel.finishAndReleaseAll();
		}
	}

	/** Bouncy Castle's key exchange of {@code suite} as the observer's kind, or null when it does not know it. */
	private static KeyExchange bouncyCastleKeyExchange(final int suite) {
		final int algorithm;
		try {
			algorithm = TlsUtils.getKeyExchangeAlgorithm(suite);
		} catch (final RuntimeException unknown) {
			return null;
		}
		return switch (algorithm) {
		case -1 -> null;
		case KeyExchangeAlgorithm.ECDHE_ECDSA, KeyExchangeAlgorithm.ECDHE_RSA, KeyExchangeAlgorithm.ECDH_anon ->
			KeyExchange.ECDHE;
		case KeyExchangeAlgorithm.DHE_DSS, KeyExchangeAlgorithm.DHE_DSS_EXPORT, KeyExchangeAlgorithm.DHE_RSA,
						KeyExchangeAlgorithm.DHE_RSA_EXPORT, KeyExchangeAlgorithm.DH_anon,
						KeyExchangeAlgorithm.DH_anon_EXPORT ->
			KeyExchange.DHE;
		default -> KeyExchange.OTHER;
		};
	}

	private static void drainInbound(final EmbeddedChannel channel, final ByteArrayOutputStream out) {
		ByteBuf buf;
		while ((buf = channel.readInbound()) != null) {
			final var bytes = new byte[buf.readableBytes()];
			buf.getBytes(buf.readerIndex(), bytes);
			out.writeBytes(bytes);
			buf.release();
		}
	}

	private static byte[] tls13ServerHello(final byte[] random, final int group) {
		final var keyShare = concat(new byte[]{(byte) (group >> 8), (byte) group, 0x00, 0x20
		}, new byte[32]);
		return serverHello(random, concat(ext(0x002b, 0x03, 0x04), ext(0x0033, keyShare)));
	}

	private static byte[] serverHello(final byte[] random, final byte[] extensions) {
		return serverHello(random, extensions, TLS_AES_128_GCM_SHA256);
	}

	private static byte[] serverHello(final byte[] random, final byte[] extensions, final int cipherSuite) {
		final var out = new ByteArrayOutputStream();
		out.write(0x03);
		out.write(0x03);
		out.writeBytes(random);
		out.write(0); // legacy_session_id
		out.write((cipherSuite >> 8) & 0xff);
		out.write(cipherSuite & 0xff);
		out.write(0); // compression
		if (extensions != null) {
			out.write((extensions.length >> 8) & 0xff);
			out.write(extensions.length & 0xff);
			out.writeBytes(extensions);
		}
		return out.toByteArray();
	}

	private static byte[] handshake(final int type, final byte[] body) {
		return concat(
						new byte[]{(byte) type, (byte) (body.length >> 16), (byte) (body.length >> 8), (byte) body.length
						},
						body);
	}

	private static byte[] record(final int type, final byte[] fragment) {
		return concat(
						new byte[]{(byte) type, 0x03, 0x03, (byte) (fragment.length >> 8), (byte) fragment.length
						},
						fragment);
	}

	/** {@code payload} in records of at most {@code maxFragment} bytes. */
	private static byte[] records(final int type, final byte[] payload, final int maxFragment) {
		final var out = new ByteArrayOutputStream();
		for (int i = 0; i < payload.length; i += maxFragment) {
			out.writeBytes(record(type, Arrays.copyOfRange(payload, i, Math.min(payload.length, i + maxFragment))));
		}
		return out.toByteArray();
	}

	private static byte[] ext(final int type, final int... data) {
		final var bytes = new byte[data.length];
		for (int i = 0; i < data.length; i++) {
			bytes[i] = (byte) data[i];
		}
		return ext(type, bytes);
	}

	private static byte[] ext(final int type, final byte[] data) {
		return concat(
						new byte[]{(byte) (type >> 8), (byte) type, (byte) (data.length >> 8), (byte) data.length
						},
						data);
	}

	private static byte[] concat(final byte[]... parts) {
		final var out = new ByteArrayOutputStream();
		for (final var part : parts) {
			out.writeBytes(part);
		}
		return out.toByteArray();
	}
}

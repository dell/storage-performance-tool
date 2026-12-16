package com.dell.spt.storage.driver.coop.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import java.util.Arrays;

/**
 * Reads the negotiated key-exchange group from the server's plaintext handshake messages: the
 * {@code key_share} of a TLS 1.3 ServerHello, or the named curve of a TLS 1.2 ServerKeyExchange.
 *
 * <p>Placed before {@code SslHandler} on a connection whose handshake the driver still has to log. It reads
 * with {@code getBytes} without moving buffer indices, always forwards each message unchanged, and removes
 * itself once it has a result, at the {@link #MAX_BUFFERED_BYTES} bound, on bytes that are not TLS
 * records, or on malformed bytes, which never fail the connection. The driver also removes it when the
 * handshake completes or fails. One instance serves one connection, on that connection's event loop.
 *
 * <ul>
 *   <li>A HelloRetryRequest (RFC 8446 4.1.3 magic random) is skipped; its group may never be negotiated.
 *   <li>A TLS 1.3 ServerHello with {@code pre_shared_key} and no {@code key_share} gives {@value #RESUMED_PSK}.
 *   <li>TLS 1.2 without a ServerKeyExchange (RSA key exchange) gives {@value #NONE}. The ServerKeyExchange is
 *       read by the ServerHello's cipher suite: ECDHE gives its named curve, finite-field DHE gives
 *       {@value #DHE}, and any other key exchange, or an ECDHE one without a named curve, gives no group.
 *   <li>Certificate and other bodies are skipped without buffering.
 * </ul>
 */
final class TlsHandshakeGroupObserver extends ChannelInboundHandlerAdapter {

	/** The largest ServerHello or ServerKeyExchange body buffered before the observer gives up. */
	static final int MAX_BUFFERED_BYTES = 16 * 1024;

	static final String RESUMED_PSK = "resumed-psk";
	static final String NONE = "none";
	/** A TLS 1.2 finite-field Diffie-Hellman key exchange, whose ServerKeyExchange names no group. */
	static final String DHE = "dhe";

	private static final int MAX_RECORD_LENGTH = 16 * 1024 + 2048;
	private static final int CONTENT_CHANGE_CIPHER_SPEC = 20;
	private static final int CONTENT_HANDSHAKE = 22;
	private static final int HS_SERVER_HELLO = 2;
	private static final int HS_SERVER_KEY_EXCHANGE = 12;
	private static final int HS_SERVER_HELLO_DONE = 14;
	private static final int EXT_PRE_SHARED_KEY = 0x0029;
	private static final int EXT_SUPPORTED_VERSIONS = 0x002b;
	private static final int EXT_KEY_SHARE = 0x0033;
	private static final int TLS13 = 0x0304;
	private static final int CURVE_TYPE_NAMED = 3;

	private static final byte[] HELLO_RETRY_REQUEST_RANDOM = {
			(byte) 0xCF, (byte) 0x21, (byte) 0xAD, (byte) 0x74, (byte) 0xE5, (byte) 0x9A, (byte) 0x61, (byte) 0x11,
			(byte) 0xBE, (byte) 0x1D, (byte) 0x8C, (byte) 0x02, (byte) 0x1E, (byte) 0x65, (byte) 0xB8, (byte) 0x91,
			(byte) 0xC2, (byte) 0xA2, (byte) 0x11, (byte) 0x16, (byte) 0x7A, (byte) 0xBB, (byte) 0x8C, (byte) 0x5E,
			(byte) 0x07, (byte) 0x9E, (byte) 0x09, (byte) 0xE2, (byte) 0xC8, (byte) 0xA8, (byte) 0x33, (byte) 0x9C
	};

	// Record framing
	private final byte[] recordHeader = new byte[5];
	private int recordHeaderLength;
	private int recordType = -1;
	private int recordRemaining;

	// Handshake message reassembly across records and reads
	private final byte[] messageHeader = new byte[4];
	private int messageHeaderLength;
	private int messageType = -1;
	private int messageLength = -1;
	private int messageSeen;
	private byte[] messageBody;

	private boolean tls12;
	private int cipherSuite = -1;
	private boolean done;
	private volatile String negotiatedGroup;

	/** The group read so far, or {@code null}. */
	String negotiatedGroup() {
		return negotiatedGroup;
	}

	boolean done() {
		return done;
	}

	@Override
	public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
		if (!done && msg instanceof ByteBuf buf) {
			try {
				inspect(buf);
			} catch (final RuntimeException malformed) {
				done = true;
			}
			if (done && ctx.pipeline().context(this) != null) {
				ctx.pipeline().remove(this);
			}
		}
		ctx.fireChannelRead(msg);
	}

	private void inspect(final ByteBuf buf) {
		int idx = buf.readerIndex();
		final int end = buf.writerIndex();
		while (idx < end && !done) {
			if (recordRemaining == 0) {
				final int take = Math.min(5 - recordHeaderLength, end - idx);
				buf.getBytes(idx, recordHeader, recordHeaderLength, take);
				recordHeaderLength += take;
				idx += take;
				if (recordHeaderLength < 5) {
					return;
				}
				recordHeaderLength = 0;
				recordType = u8(recordHeader, 0);
				recordRemaining = u16(recordHeader, 3);
				if (u8(recordHeader, 1) != 3 || recordRemaining > MAX_RECORD_LENGTH) {
					done = true; // not a TLS record
					return;
				}
				if (recordType == CONTENT_CHANGE_CIPHER_SPEC) {
					if (tls12) {
						done = true; // later TLS 1.2 handshake records are encrypted
						return;
					}
				} else if (recordType != CONTENT_HANDSHAKE) {
					done = true; // alert, encrypted data or not TLS
					return;
				}
				continue;
			}
			final int chunk = Math.min(recordRemaining, end - idx);
			if (recordType == CONTENT_HANDSHAKE) {
				readHandshake(buf, idx, chunk);
			}
			idx += chunk;
			recordRemaining -= chunk;
		}
	}

	private void readHandshake(final ByteBuf buf, final int from, final int length) {
		int idx = from;
		final int end = from + length;
		while (idx < end && !done) {
			if (messageLength < 0) {
				final int take = Math.min(4 - messageHeaderLength, end - idx);
				buf.getBytes(idx, messageHeader, messageHeaderLength, take);
				messageHeaderLength += take;
				idx += take;
				if (messageHeaderLength < 4) {
					return;
				}
				messageHeaderLength = 0;
				messageType = u8(messageHeader, 0);
				messageLength = (u8(messageHeader, 1) << 16) | u16(messageHeader, 2);
				messageSeen = 0;
				if (messageType == HS_SERVER_HELLO || (tls12 && messageType == HS_SERVER_KEY_EXCHANGE)) {
					if (messageLength > MAX_BUFFERED_BYTES) {
						done = true;
						return;
					}
					messageBody = new byte[messageLength];
				} else {
					messageBody = null;
				}
				if (messageLength == 0) {
					endMessage();
				}
				continue;
			}
			final int take = Math.min(messageLength - messageSeen, end - idx);
			if (messageBody != null) {
				buf.getBytes(idx, messageBody, messageSeen, take);
			}
			messageSeen += take;
			idx += take;
			if (messageSeen == messageLength) {
				endMessage();
			}
		}
	}

	private void endMessage() {
		final var body = messageBody;
		final int type = messageType;
		messageBody = null;
		messageLength = -1;
		if (type == HS_SERVER_HELLO) {
			readServerHello(body);
		} else if (tls12 && type == HS_SERVER_KEY_EXCHANGE) {
			readServerKeyExchange(body);
			done = true;
		} else if (tls12 && type == HS_SERVER_HELLO_DONE) {
			negotiatedGroup = NONE;
			done = true;
		}
	}

	private void readServerHello(final byte[] body) {
		// legacy_version(2) random(32) legacy_session_id<0..32> cipher_suite(2) compression(1) extensions<..>
		if (Arrays.equals(body, 2, 34, HELLO_RETRY_REQUEST_RANDOM, 0, 32)) {
			return; // a HelloRetryRequest: the real ServerHello follows
		}
		int pos = 34;
		pos += 1 + u8(body, pos);
		cipherSuite = u16(body, pos);
		pos += 3;
		if (pos + 2 > body.length) {
			tls12 = true; // no extensions: TLS 1.2 or older
			return;
		}
		final int end = Math.min(body.length, pos + 2 + u16(body, pos));
		pos += 2;
		boolean tls13 = false;
		boolean psk = false;
		int keyShareGroup = -1;
		while (pos + 4 <= end) {
			final int type = u16(body, pos);
			final int length = u16(body, pos + 2);
			pos += 4;
			if (pos + length > end) {
				break;
			}
			if (type == EXT_SUPPORTED_VERSIONS && length == 2) {
				tls13 = u16(body, pos) == TLS13;
			} else if (type == EXT_KEY_SHARE && length >= 2) {
				keyShareGroup = u16(body, pos);
			} else if (type == EXT_PRE_SHARED_KEY) {
				psk = true;
			}
			pos += length;
		}
		if (!tls13) {
			tls12 = true;
			return;
		}
		if (keyShareGroup >= 0) {
			negotiatedGroup = TlsGroupSupport.groupName(keyShareGroup);
		} else if (psk) {
			negotiatedGroup = RESUMED_PSK;
		}
		done = true;
	}

	/**
	 * A DHE ServerKeyExchange starts with the prime's length, whose high byte can equal the named-curve type
	 * (3 for a 6144-bit prime), so only an ECDHE suite's body is read as a curve.
	 */
	private void readServerKeyExchange(final byte[] body) {
		switch (keyExchange(cipherSuite)) {
		case ECDHE -> {
			if (body.length >= 3 && u8(body, 0) == CURVE_TYPE_NAMED) {
				negotiatedGroup = TlsGroupSupport.groupName(u16(body, 1));
			}
		}
		case DHE -> negotiatedGroup = DHE;
		case OTHER -> {
			// PSK, SRP or an unknown suite: the body does not start with the key-exchange parameters
		}
		}
	}

	/** How a TLS 1.2 ServerKeyExchange of a cipher suite starts. */
	enum KeyExchange {
		/** ECDHE_ECDSA, ECDHE_RSA or ECDH_anon: {@code ServerECDHParams}, a named curve first. */
		ECDHE,
		/** DHE_DSS, DHE_RSA or DH_anon, export variants included: {@code ServerDHParams}, the prime first. */
		DHE,
		/** Anything else, including PSK, SRP, static (EC)DH, RSA and unknown suites. */
		OTHER
	}

	/**
	 * ECDHE_ECDSA, ECDHE_RSA and ECDH_anon suites of the IANA TLS Cipher Suites registry, sorted. A local table, so
	 * that the observer needs no Bouncy Castle class: the driver also runs without them.
	 */
	private static final int[] ECDHE_SUITES = {
			0xC006, 0xC007, 0xC008, 0xC009, 0xC00A, // ECDHE_ECDSA: NULL, RC4, 3DES, AES-CBC
			0xC010, 0xC011, 0xC012, 0xC013, 0xC014, // ECDHE_RSA: NULL, RC4, 3DES, AES-CBC
			0xC015, 0xC016, 0xC017, 0xC018, 0xC019, // ECDH_anon: NULL, RC4, 3DES, AES-CBC
			0xC023, 0xC024, 0xC027, 0xC028, // AES-CBC SHA-2
			0xC02B, 0xC02C, 0xC02F, 0xC030, // AES-GCM
			0xC048, 0xC049, 0xC04C, 0xC04D, // ARIA-CBC
			0xC05C, 0xC05D, 0xC060, 0xC061, // ARIA-GCM
			0xC072, 0xC073, 0xC076, 0xC077, // Camellia-CBC
			0xC086, 0xC087, 0xC08A, 0xC08B, // Camellia-GCM
			0xC0AC, 0xC0AD, 0xC0AE, 0xC0AF, // AES-CCM
			0xCCA8, 0xCCA9 // ChaCha20-Poly1305
	};

	/** DHE_DSS, DHE_RSA and DH_anon suites, export variants included, of the IANA registry, sorted. */
	private static final int[] DHE_SUITES = {
			0x0011, 0x0012, 0x0013, 0x0014, 0x0015, 0x0016, 0x0017, 0x0018, 0x0019, 0x001A, 0x001B, // DES, RC4, 3DES
			0x0032, 0x0033, 0x0034, 0x0038, 0x0039, 0x003A, 0x0040, // AES-CBC
			0x0044, 0x0045, 0x0046, // Camellia-CBC
			0x0067, 0x006A, 0x006B, 0x006C, 0x006D, // AES-CBC SHA-256
			0x0087, 0x0088, 0x0089, // Camellia-CBC
			0x0099, 0x009A, 0x009B, // SEED
			0x009E, 0x009F, 0x00A2, 0x00A3, 0x00A6, 0x00A7, // AES-GCM
			0x00BD, 0x00BE, 0x00BF, 0x00C3, 0x00C4, 0x00C5, // Camellia-CBC SHA-2
			0xC042, 0xC043, 0xC044, 0xC045, 0xC046, 0xC047, // ARIA-CBC
			0xC052, 0xC053, 0xC056, 0xC057, 0xC05A, 0xC05B, // ARIA-GCM
			0xC07C, 0xC07D, 0xC080, 0xC081, 0xC084, 0xC085, // Camellia-GCM
			0xC09E, 0xC09F, 0xC0A2, 0xC0A3, // AES-CCM
			0xCCAA // ChaCha20-Poly1305
	};

	static KeyExchange keyExchange(final int cipherSuite) {
		if (Arrays.binarySearch(ECDHE_SUITES, cipherSuite) >= 0) {
			return KeyExchange.ECDHE;
		}
		if (Arrays.binarySearch(DHE_SUITES, cipherSuite) >= 0) {
			return KeyExchange.DHE;
		}
		return KeyExchange.OTHER;
	}

	private static int u8(final byte[] bytes, final int pos) {
		return bytes[pos] & 0xff;
	}

	private static int u16(final byte[] bytes, final int pos) {
		return (u8(bytes, pos) << 8) | u8(bytes, pos + 1);
	}
}

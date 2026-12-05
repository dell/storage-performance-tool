package com.dell.spt.storage.driver.coop.netty;

import static com.dell.spt.base.Constants.APP_NAME;

import com.dell.spt.base.config.CliArgUtil;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.storage.driver.coop.netty.mock.NettyStorageDriverMock;
import com.github.akurilov.commons.collection.TreeUtil;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;
import com.github.akurilov.confuse.impl.BasicConfig;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.Provider;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.zip.CRC32;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.BCSSLSocket;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;

/**
 * Loopback TLS fixtures for the PQC tests: a real TLS server on 127.0.0.1 and a real Netty client channel set up
 * by a real driver's {@code appendHandlers}, so the driver's own SSL context and named groups are what connect.
 */
final class PqcTlsLoopback {

	static final int JDK = Runtime.version().feature();
	static final List<String> DEFAULT_GROUPS = List.of("X25519MLKEM768", "x25519", "secp256r1");
	private static final String TEST_SEED = "7a42d9c483244167";
	private static final byte[] HRR_RANDOM = hex(
					"cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c");

	private PqcTlsLoopback() {}

	/** What one exchange negotiated, and which TLS stack the driver's context used. */
	record Outcome(String stack, Provider provider, String group, String protocol, String cipher) {

		@Override
		public String toString() {
			return "stack=" + stack + " group=" + group + " protocol=" + protocol + " cipher=" + cipher;
		}
	}

	/** A self-signed EC key pair from the running JDK's keytool, for a Bouncy Castle TLS server. */
	static KeyManagerFactory serverKeys(final Path dir) throws Exception {
		final var keystore = dir.resolve("server.p12");
		final var password = "loopback-pass";
		final var keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
		final var log = dir.resolve("keytool.log");
		final var process = new ProcessBuilder(keytool, "-genkeypair", "-alias", "server", "-keyalg", "EC",
						"-groupname", "secp256r1", "-dname", "CN=localhost", "-validity", "2", "-storetype", "PKCS12",
						"-keystore", keystore.toString(), "-storepass", password, "-keypass", password)
						.redirectErrorStream(true)
						.redirectOutput(log.toFile())
						.start();
		if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
			process.destroyForcibly();
			throw new IllegalStateException("keytool failed: " + Files.readString(log));
		}
		final var store = KeyStore.getInstance("PKCS12");
		try (final var in = Files.newInputStream(keystore)) {
			store.load(in, password.toCharArray());
		}
		// Bouncy Castle's key manager: the JDK's does not understand BCJSSE's "EC/secp256r1" key types
		final var keys = KeyManagerFactory.getInstance("PKIX", new BouncyCastleJsseProvider(new BouncyCastleProvider()));
		keys.init(store, password.toCharArray());
		return keys;
	}

	/**
	 * A TLS server on Bouncy Castle's JSSE over Bouncy Castle's JCE (it has the hybrid and pure ML-KEM groups on
	 * every JDK). Each connection reads an 8-byte length and that many bytes, answers with the CRC32 of what it
	 * read and {@code replyBytes} of {@link #pattern} bytes, then waits for the client to close.
	 */
	static final class Server implements AutoCloseable {

		private final SSLServerSocket socket;
		private final Thread acceptor;

		Server(final KeyManagerFactory keys, final List<String> groups, final List<String> protocols, final int replyBytes)
						throws Exception {
			final var context = SSLContext.getInstance("TLS", new BouncyCastleJsseProvider(new BouncyCastleProvider()));
			context.init(keys.getKeyManagers(), null, null);
			socket = (SSLServerSocket) context.getServerSocketFactory().createServerSocket(0, 8, InetAddress.getLoopbackAddress());
			acceptor = new Thread(() -> {
				while (!socket.isClosed()) {
					try {
						final var conn = (SSLSocket) socket.accept();
						conn.setEnabledProtocols(protocols.toArray(new String[]{}));
						final var bcConn = (BCSSLSocket) conn;
						final var parameters = bcConn.getParameters();
						parameters.setNamedGroups(groups.toArray(new String[]{}));
						bcConn.setParameters(parameters);
						final var handler = new Thread(() -> serve(conn, replyBytes), "pqc-loopback-conn");
						handler.setDaemon(true);
						handler.start();
					} catch (final Exception e) {
						// closed
					}
				}
			}, "pqc-loopback-accept");
			acceptor.setDaemon(true);
			acceptor.start();
		}

		int port() {
			return socket.getLocalPort();
		}

		private static void serve(final SSLSocket conn, final int replyBytes) {
			try (conn) {
				final var in = new DataInputStream(conn.getInputStream());
				final var out = new DataOutputStream(conn.getOutputStream());
				final long length = in.readLong();
				final var crc = new CRC32();
				final var buf = new byte[64 * 1024];
				for (long left = length; left > 0;) {
					final int n = in.read(buf, 0, (int) Math.min(buf.length, left));
					if (n < 0) {
						return;
					}
					crc.update(buf, 0, n);
					left -= n;
				}
				out.writeLong(crc.getValue());
				for (long sent = 0; sent < replyBytes;) {
					final int n = (int) Math.min(buf.length, replyBytes - sent);
					for (int i = 0; i < n; i++) {
						buf[i] = pattern(sent + i);
					}
					out.write(buf, 0, n);
					sent += n;
				}
				out.flush();
				while (in.read(buf) >= 0) {
					// until the client closes
				}
			} catch (final Exception ignored) {
				// the client went away
			}
		}

		@Override
		public void close() throws Exception {
			socket.close();
			acceptor.join(5000);
		}
	}

	static byte pattern(final long offset) {
		return (byte) ((offset * 31 + 7) >>> 3);
	}

	/**
	 * Connects to {@code server} through {@code driver}'s pipeline set-up, sends {@code sendBytes}, checks the CRC the
	 * server returns and the {@code replyBytes} it sends back, and reports the stack and the negotiated group.
	 */
	static Outcome exchange(
					final NettyStorageDriverBase<?, ?> driver,
					final NioEventLoopGroup group,
					final Server server,
					final int sendBytes,
					final int replyBytes)
					throws Exception {
		return exchange(driver, group, server, sendBytes, replyBytes, engine -> {});
	}

	/** As {@link #exchange}, and hands the client's live {@link SSLEngine} to {@code inspector} before closing. */
	static Outcome exchange(
					final NettyStorageDriverBase<?, ?> driver,
					final NioEventLoopGroup group,
					final Server server,
					final int sendBytes,
					final int replyBytes,
					final Consumer<SSLEngine> inspector)
					throws Exception {
		final var sniffer = new ServerHelloSniffer();
		final var reply = new ReplyCollector(8 + replyBytes);
		final var channel = new Bootstrap()
						.group(group)
						.channel(NioSocketChannel.class)
						.handler(new ChannelInitializer<SocketChannel>() {
							@Override
							protected void initChannel(final SocketChannel ch) {
								ch.pipeline().addLast(sniffer);
								driver.appendHandlers(ch);
								ch.pipeline().addLast(reply);
							}
						})
						.connect(InetAddress.getLoopbackAddress(), server.port())
						.sync()
						.channel();
		try {
			final var sslHandler = channel.pipeline().get(SslHandler.class);
			if (!sslHandler.handshakeFuture().await(30, TimeUnit.SECONDS)) {
				throw new IllegalStateException("handshake timed out");
			}
			if (!sslHandler.handshakeFuture().isSuccess()) {
				throw new IllegalStateException("handshake failed", sslHandler.handshakeFuture().cause());
			}
			final var crc = new CRC32();
			final var header = Unpooled.buffer(8).writeLong(sendBytes);
			channel.write(header);
			final var chunk = new byte[64 * 1024];
			for (long sent = 0; sent < sendBytes;) {
				final int n = (int) Math.min(chunk.length, sendBytes - sent);
				for (int i = 0; i < n; i++) {
					chunk[i] = pattern(sent + i);
				}
				crc.update(chunk, 0, n);
				channel.write(Unpooled.copiedBuffer(chunk, 0, n));
				sent += n;
			}
			channel.flush();
			final var bytes = reply.done.get(60, TimeUnit.SECONDS);
			final long echoedCrc = java.nio.ByteBuffer.wrap(bytes, 0, 8).getLong();
			if (echoedCrc != crc.getValue()) {
				throw new IllegalStateException("the server read other bytes than were sent");
			}
			for (int i = 0; i < replyBytes; i++) {
				if (bytes[8 + i] != pattern(i)) {
					throw new IllegalStateException("reply byte " + i + " differs");
				}
			}
			inspector.accept(sslHandler.engine());
			final var session = sslHandler.engine().getSession();
			final var provider = jsseProvider(sslContext(driver));
			return new Outcome(provider.getName(), provider, sniffer.group(), session.getProtocol(), session.getCipherSuite());
		} finally {
			channel.close().sync();
		}
	}

	static Provider jsseProvider(final SslContext sslCtx) {
		return ((JdkSslContext) sslCtx).context().getProvider();
	}

	static SslContext sslContext(final NettyStorageDriverBase<?, ?> driver) {
		try {
			final var field = NettyStorageDriverBase.class.getDeclaredField("sslCtx");
			field.setAccessible(true);
			return (SslContext) field.get(driver);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError("Test fixture cannot access TLS context", e);
		}
	}

	static NettyStorageDriverMock<Item, Operation<Item>> newDriver(final Config storageConfig) throws Exception {
		return new NettyStorageDriverMock<>(
						"pqc-loopback",
						DataInput.instance(null, TEST_SEED, new SizeInBytes("64KB"), 16, false, 0.0, true),
						storageConfig,
						false,
						1);
	}

	/**
	 * The storage config of an HTTPS driver over JDK TLS with these PQC settings, then the engine CLI arguments
	 * {@code cliArgs} applied as the engine applies them.
	 */
	static Config storageConfig(
					final String pqcMode,
					final String jsseProvider,
					final List<String> namedGroups,
					final List<String> protocols,
					final List<String> ciphers,
					final String... cliArgs) {
		try {
			final Config config = new BasicConfig("-", mergedSchema());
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
			config.val("storage-net-timeoutMilliSec", 60000);
			config.val("storage-net-ioRatio", 50);
			config.val("storage-net-transport", "nio");
			config.val("storage-net-writeSpinCount", 1);
			config.val("storage-net-node-addrs", List.of("127.0.0.1"));
			config.val("storage-net-node-port", 9020);
			config.val("storage-net-node-connAttemptsLimit", 0);
			config.val("storage-net-node-slice", false);
			config.val("storage-net-ssl-enabled", true);
			config.val("storage-net-ssl-provider", "JDK");
			config.val("storage-net-ssl-protocols", protocols);
			config.val("storage-net-ssl-ciphers", ciphers);
			config.val("storage-net-ssl-pqcMode", pqcMode);
			config.val("storage-net-ssl-jsseProvider", jsseProvider);
			config.val("storage-net-ssl-namedGroups", namedGroups);
			CliArgUtil.parseArgs(cliArgs).forEach(config::val);
			return config.configVal("storage");
		} catch (final Exception e) {
			throw new RuntimeException(e);
		}
	}

	private static Map<String, Object> mergedSchema() throws Exception {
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
	}

	/** Collects the server's reply until it has {@code expected} bytes. */
	private static final class ReplyCollector extends ChannelInboundHandlerAdapter {

		private final int expected;
		private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		final CompletableFuture<byte[]> done = new CompletableFuture<>();

		ReplyCollector(final int expected) {
			this.expected = expected;
		}

		@Override
		public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
			final var buf = (ByteBuf) msg;
			try {
				final var chunk = new byte[buf.readableBytes()];
				buf.readBytes(chunk);
				bytes.writeBytes(chunk);
				if (bytes.size() >= expected) {
					done.complete(bytes.toByteArray());
				}
			} finally {
				buf.release();
			}
		}

		@Override
		public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause) {
			done.completeExceptionally(cause);
		}

		@Override
		public void channelInactive(final ChannelHandlerContext ctx) {
			done.completeExceptionally(new IllegalStateException("closed after " + bytes.size() + " reply bytes"));
		}
	}

	/**
	 * Keeps a copy of the server's first plaintext handshake bytes and reads the negotiated group from them: the
	 * TLS 1.3 ServerHello {@code key_share} (skipping a HelloRetryRequest), or the TLS 1.2 ServerKeyExchange curve.
	 */
	static final class ServerHelloSniffer extends ChannelInboundHandlerAdapter {

		private static final int LIMIT = 256 * 1024;
		private final ByteArrayOutputStream seen = new ByteArrayOutputStream();

		@Override
		public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
			if (seen.size() < LIMIT && msg instanceof ByteBuf buf) {
				final var copy = new byte[Math.min(buf.readableBytes(), LIMIT - seen.size())];
				buf.getBytes(buf.readerIndex(), copy);
				synchronized (seen) {
					seen.writeBytes(copy);
				}
			}
			ctx.fireChannelRead(msg);
		}

		String group() {
			final byte[] stream;
			synchronized (seen) {
				stream = seen.toByteArray();
			}
			return negotiatedGroup(stream);
		}
	}

	static String negotiatedGroup(final byte[] stream) {
		final var handshake = new ByteArrayOutputStream();
		for (int pos = 0; pos + 5 <= stream.length;) {
			final int type = stream[pos] & 0xff;
			final int length = u16(stream, pos + 3);
			if (pos + 5 + length > stream.length) {
				break;
			}
			if (type == 22) {
				handshake.write(stream, pos + 5, length);
			} else if (type != 20) {
				break; // encrypted from here on
			}
			pos += 5 + length;
		}
		final var hs = handshake.toByteArray();
		for (int pos = 0; pos + 4 <= hs.length;) {
			final int type = hs[pos] & 0xff;
			final int length = (u16(hs, pos + 1) << 8) | (hs[pos + 3] & 0xff);
			final int body = pos + 4;
			if (body + length > hs.length) {
				break;
			}
			if (type == 2) {
				final var random = Arrays.copyOfRange(hs, body + 2, body + 34);
				int p = body + 34;
				p += 1 + (hs[p] & 0xff); // session id
				p += 3; // cipher suite, compression
				final int extEnd = p + 2 + u16(hs, p);
				p += 2;
				while (p + 4 <= extEnd) {
					final int extType = u16(hs, p);
					final int extLength = u16(hs, p + 2);
					if (extType == 0x0033 && !Arrays.equals(random, HRR_RANDOM)) {
						return TlsGroupSupport.groupName(u16(hs, p + 4));
					}
					p += 4 + extLength;
				}
			} else if (type == 12 && (hs[body] & 0xff) == 3) {
				return TlsGroupSupport.groupName(u16(hs, body + 1));
			}
			pos = body + length;
		}
		return "none";
	}

	private static int u16(final byte[] bytes, final int pos) {
		return ((bytes[pos] & 0xff) << 8) | (bytes[pos + 1] & 0xff);
	}

	private static byte[] hex(final String s) {
		final var out = new byte[s.length() / 2];
		for (int i = 0; i < out.length; i++) {
			out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
		}
		return out;
	}
}

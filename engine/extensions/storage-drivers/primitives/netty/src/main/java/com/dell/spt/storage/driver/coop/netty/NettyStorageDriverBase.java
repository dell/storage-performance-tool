package com.dell.spt.storage.driver.coop.netty;

import static com.dell.spt.base.Constants.KEY_CLASS_NAME;
import static com.dell.spt.base.Constants.KEY_STEP_ID;
import static com.dell.spt.base.Exceptions.throwUncheckedIfInterrupted;
import static com.dell.spt.base.item.DataItem.rangeCount;
import static com.dell.spt.base.item.op.Operation.Status.SUCC;
import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;
import static com.github.akurilov.netty.connection.pool.NonBlockingConnPool.ATTR_KEY_NODE;

import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.config.NicSetConfig;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperation;
import com.dell.spt.base.logging.LogContextThreadFactory;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.nic.EventLoopCounting;
import com.dell.spt.base.nic.EventLoopRoute;
import com.dell.spt.base.nic.EventLoops;
import com.dell.spt.base.nic.NicPathCounting;
import com.dell.spt.base.util.BinarySizeFormat;
import com.dell.spt.storage.driver.coop.CoopStorageDriverBase;
import com.dell.spt.storage.driver.coop.netty.data.DataItemFileRegion;
import com.dell.spt.storage.driver.coop.netty.data.SeekableByteChannelChunkedNioStream;
import com.github.akurilov.commons.collection.Range;
import com.github.akurilov.commons.concurrent.ThreadUtil;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.exceptions.InvalidValuePathException;
import com.github.akurilov.netty.connection.pool.MultiNodeConnPoolImpl;
import com.github.akurilov.netty.connection.pool.NonBlockingConnPool;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ConnectTimeoutException;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.kqueue.KQueue;
import io.netty.channel.pool.ChannelPoolHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.util.concurrent.Future;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.security.Provider;
import java.security.Security;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.ThreadContext;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;

/** Created by kurila on 30.09.16. */
public abstract class NettyStorageDriverBase<I extends Item, O extends Operation<I>>
				extends CoopStorageDriverBase<I, O> implements NettyStorageDriver<I, O>, ChannelPoolHandler, EventLoopCounting {

	private static final String CLS_NAME = NettyStorageDriverBase.class.getSimpleName();
	private static final String BC_JSSE_PROVIDER_NAME = "BCJSSE";
	private static final String BC_JSSE_PROVIDER_CLASS = "org.bouncycastle.jsse.provider.BouncyCastleJsseProvider";
	private static final String AUTO_JSSE_PROVIDER = "auto";
	static final String PQC_MODE_OFF = "off";
	static final String PQC_MODE_PREFER = "prefer";
	static final String PQC_MODE_REQUIRE = "require";
	private static final List<String> PQC_MODES = List.of(PQC_MODE_OFF, PQC_MODE_PREFER, PQC_MODE_REQUIRE);
	/** The post-quantum groups a {@code pqcMode=require} refusal lists. */
	private static final String PQC_GROUP_NAMES = "X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024, MLKEM512, MLKEM768, MLKEM1024";
	private static final String TLS13 = "TLSv1.3";
	/** Offered under {@code pqcMode=off} when {@code namedGroups} is empty, instead of the JDK default. */
	static final List<String> OFF_DEFAULT_GROUPS = List.of("x25519", "secp256r1", "secp384r1");
	static final String BCJSSE_COST_NOTE = " (Bouncy Castle TLS: handshakes and ChaCha20-Poly1305 records on Bouncy Castle, AES-GCM records on the JDK's AES-GCM; more client CPU than SunJSSE)";

	static final long IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS = 5;
	/** With a NIC set, the base group only serves control requests' unbound connections. */
	static final int NIC_SET_BASE_IO_WORKERS = 2;
	static final String BASE_IO_GROUP_NAME = "base";
	static {
		final java.util.logging.Logger julConnPoolLogger = java.util.logging.Logger.getLogger(MultiNodeConnPoolImpl.class.getName());
		julConnPoolLogger.setLevel(java.util.logging.Level.WARNING);
		for (final java.util.logging.Handler handler : julConnPoolLogger.getHandlers()) {
			handler.setLevel(java.util.logging.Level.WARNING);
		}
	}

	private final EventLoopGroup ioExecutor;
	private final Class<EventLoopGroup> ioExecutorCls;
	private final int ioRatio;
	// The configured storage.driver.threads, or 0 for the default.
	private final int configuredDriverThreads;
	// Groups a NIC-set subclass creates at start; always empty on the default route.
	private final List<NamedIoGroup> extraIoGroups = new CopyOnWriteArrayList<>();
	private volatile Boolean ioStoppedInTime;
	// Set first in doStop(), which closes the channels before the state becomes STOPPED
	private volatile boolean stopping;
	protected final String storageNodeAddrs[];
	protected final Bootstrap bootstrap;
	protected final int storageNodePort;
	protected final int connAttemptsLimit;
	protected final int netTimeoutMilliSec;
	private final Class<SocketChannel> socketChannelCls;
	private final NonBlockingConnPool connPool;
	private final boolean sslFlag;
	private final SslContext sslCtx;
	private final String[] sslNamedGroups;
	private final String sslPqcMode;
	private final String sslStackName;
	private final AtomicBoolean namedGroupsWarned = new AtomicBoolean(false);
	private final AtomicBoolean tlsHandshakeLogged = new AtomicBoolean(false);
	private final AtomicBoolean pqcRefusalSeen = new AtomicBoolean(false);
	private final AtomicBoolean channelFailureWarned = new AtomicBoolean(false);
	private final AtomicBoolean connectionLeaseFailureWarned = new AtomicBoolean(false);
	private final AtomicBoolean submissionFailureWarned = new AtomicBoolean(false);
	protected final ChannelFutureListener reqSentCallback = this::sendFullRequestComplete;

	@SuppressWarnings("unchecked")
	protected NettyStorageDriverBase(
					final String stepId,
					final DataInput itemDataInput,
					final Config storageConfig,
					final boolean verifyFlag,
					final int batchSize)
					throws IllegalConfigurationException, InterruptedException {

		super(stepId, itemDataInput, storageConfig, verifyFlag, batchSize);

		final var netConfig = storageConfig.configVal("net");
		final var sslConfig = netConfig.configVal("ssl");
		sslFlag = sslConfig.boolVal("enabled");
		final var pqcMode = parsePqcMode(sslStringVal(sslConfig, "pqcMode", PQC_MODE_OFF));
		if (sslFlag) {
			// null as an empty list: refused under off and require, as an empty list is
			final var protocols = List.of(trimmedNames(sslListVal(sslConfig, "protocols")));
			final var userCiphers = sslConfig.<String> listVal("ciphers");
			final var provider = parseSslProvider(sslStringVal(sslConfig, "provider", SslProvider.JDK.name()));
			sslPqcMode = pqcMode;
			final var jsseProviderName = sslStringVal(sslConfig, "jsseProvider", null);
			// Trimmed before anything reads them: a list parsed from "x25519, X25519MLKEM768" keeps the space
			final var configuredGroups = trimmedNames(sslListVal(sslConfig, "namedGroups"));
			final List<String> effectiveProtocols;
			if (PQC_MODE_REQUIRE.equals(sslPqcMode)) {
				if (!hasTls13(protocols)) {
					throw IllegalConfigurationException.publicFailure(
									"pqcMode=require needs TLSv1.3 in storage.net.ssl.protocols (configured: "
													+ String.join(", ", protocols)
													+ ")",
									"storage.net.ssl.pqcMode=require needs TLSv1.3 in storage.net.ssl.protocols",
									null);
				}
				sslNamedGroups = TlsGroupSupport.pqcGroups(configuredGroups);
				if (sslNamedGroups.length == 0) {
					throw IllegalConfigurationException.publicFailure(
									"pqcMode=require needs a post-quantum group in storage.net.ssl.namedGroups (configured: "
													+ String.join(", ", configuredGroups)
													+ "; post-quantum groups: " + PQC_GROUP_NAMES + ")",
									"storage.net.ssl.pqcMode=require needs a post-quantum group in storage.net.ssl.namedGroups"
													+ " (post-quantum groups: " + PQC_GROUP_NAMES + ")",
									null);
				}
				// TLS 1.2 key exchange (ECDHE, DHE, RSA) is classical
				effectiveProtocols = List.of(TLS13);
			} else if (PQC_MODE_OFF.equals(sslPqcMode)) {
				sslNamedGroups = offGroups(configuredGroups);
				effectiveProtocols = protocols;
			} else {
				sslNamedGroups = configuredGroups;
				effectiveProtocols = protocols;
			}
			Loggers.MSG.info("{}: SSL/TLS protocols: {}", stepId, String.join(", ", effectiveProtocols));
			Loggers.MSG.info("{}: SSL/TLS provider: {}", stepId, provider.name());
			if (sslNamedGroups.length > 0) {
				Loggers.MSG.info("{}: SSL/TLS named groups: {}", stepId, String.join(", ", sslNamedGroups));
			}
			try {
				final var sslBuilder = SslContextBuilder
								.forClient()
								.trustManager(InsecureTrustManagerFactory.INSTANCE)
								.sslProvider(provider)
								.protocols(effectiveProtocols)
								.ciphers(userCiphers);
				if (SslProvider.JDK.equals(provider) && !PQC_MODE_OFF.equals(sslPqcMode)) {
					if (isAutoJsseProvider(jsseProviderName)) {
						// Decided on the groups and protocols this mode offers: under require, TLS 1.3 and the PQC groups only
						final var jdkTlsProvider = jdkTlsProviderOfferingPqc(effectiveProtocols, sslNamedGroups);
						if (jdkTlsProvider == null) {
							useJsseProvider(sslBuilder, BC_JSSE_PROVIDER_NAME);
						} else {
							Loggers.MSG.info("{}: SSL/TLS JSSE provider: {}", stepId, jdkTlsProvider);
						}
					} else {
						useJsseProvider(sslBuilder, jsseProviderName);
					}
				}
				sslCtx = sslBuilder.build();
				sslStackName = sslCtx instanceof JdkSslContext jdkSslCtx
								? jdkSslCtx.context().getProvider().getName()
								: provider.name();
				if (!PQC_MODE_PREFER.equals(sslPqcMode)) {
					checkClientHelloGroups();
				}
				// After the check, so that a refused start does not use up the step's line
				if (StepLogOnce.first(stepId, StepLogOnce.Kind.TLS_STACK)) {
					Loggers.MSG.info("{}: SSL/TLS stack: {}{}", stepId, sslStackName,
									BC_JSSE_PROVIDER_NAME.equals(sslStackName) ? BCJSSE_COST_NOTE : "");
				}
				Loggers.MSG.info("{}: SSL/TLS cipher suites: {}", stepId, sslCtx.cipherSuites());
				Loggers.MSG.info("{}: SSL/TLS PQC mode: {}", stepId, sslPqcMode);
			} catch (final SSLException e) {
				throw new IllegalConfigurationException("Failed to build the SSL context", e);
			}
		} else {
			sslCtx = null;
			sslNamedGroups = new String[]{};
			sslPqcMode = PQC_MODE_OFF;
			sslStackName = null;
		}
		final var sto = netConfig.intVal("timeoutMilliSec");
		if (sto > 0) {
			this.netTimeoutMilliSec = sto;
		} else {
			this.netTimeoutMilliSec = Integer.MAX_VALUE;
		}
		final var nodeConfig = netConfig.configVal("node");
		storageNodePort = nodeConfig.intVal("port");
		connAttemptsLimit = nodeConfig.intVal("connAttemptsLimit");
		final String t[] = nodeConfig.<String> listVal("addrs").toArray(new String[]{});
		storageNodeAddrs = new String[t.length];
		String n;
		for (var i = 0; i < t.length; i++) {
			n = t[i];
			storageNodeAddrs[i] = n + (n.contains(":") ? "" : ":" + storageNodePort);
		}

		final int workerCount;
		final var confWorkerCount = storageConfig.intVal("driver-threads");
		configuredDriverThreads = Math.max(0, confWorkerCount);
		if (NicSetConfig.isSet(storageConfig)) {
			workerCount = NIC_SET_BASE_IO_WORKERS;
		} else if (confWorkerCount < 1) {
			workerCount = EventLoopDefaults.defaultRoute(ThreadUtil.getHardwareThreadCount());
		} else {
			workerCount = confWorkerCount;
		}

		final Transport transportKey = resolveTransport(netConfig);
		Loggers.MSG.info("{}: netty transport: {}", toString(), transportKey);

		ioRatio = netConfig.intVal("ioRatio");
		try {
			final var ioExecutorClsName = IO_EXECUTOR_IMPLS.get(transportKey);
			ioExecutorCls = (Class<EventLoopGroup>) Class.forName(ioExecutorClsName);
			ioExecutor = newIoGroup(ioExecutorCls, workerCount, "ioWorker", ioRatio);
			Loggers.MSG.info("{}: use {} I/O workers", toString(), workerCount);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError("Unable to initialize configured Netty transport", e);
		}

		final var socketChannelClsName = SOCKET_CHANNEL_IMPLS.get(transportKey);
		try {
			socketChannelCls = (Class<SocketChannel>) Class.forName(socketChannelClsName);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError("Unable to initialize configured Netty transport", e);
		}

		bootstrap = new Bootstrap().group(ioExecutor).channel(socketChannelCls);
		bootstrap.option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT);
		// bootstrap.option(ChannelOption.ALLOW_HALF_CLOSURE)
		// bootstrap.option(ChannelOption.RCVBUF_ALLOCATOR, )
		// bootstrap.option(ChannelOption.MESSAGE_SIZE_ESTIMATOR)
		// bootstrap.option(ChannelOption.AUTO_READ)
		bootstrap.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, netConfig.intVal("timeoutMilliSec"));
		bootstrap.option(ChannelOption.WRITE_SPIN_COUNT, netConfig.intVal("writeSpinCount"));
		int size = netConfig.intVal("rcvBuf");
		if (size > 0) {
			bootstrap.option(ChannelOption.SO_RCVBUF, size);
		}
		size = netConfig.intVal("sndBuf");
		if (size > 0) {
			bootstrap.option(ChannelOption.SO_SNDBUF, size);
		}
		// bootstrap.option(ChannelOption.SO_BACKLOG, netConfig.getBindBacklogSize());
		bootstrap.option(ChannelOption.SO_KEEPALIVE, netConfig.boolVal("keepAlive"));
		bootstrap.option(ChannelOption.SO_LINGER, netConfig.intVal("linger"));
		bootstrap.option(ChannelOption.SO_REUSEADDR, netConfig.boolVal("reuseAddr"));
		bootstrap.option(ChannelOption.TCP_NODELAY, netConfig.boolVal("tcpNoDelay"));
		try (final var logCtx = CloseableThreadContext.put(KEY_STEP_ID, this.stepId).put(KEY_CLASS_NAME, CLS_NAME)) {
			connPool = createConnectionPool();
		}
	}

	/** The transport {@code storage.net.transport} selects; empty picks the best one available. */
	public static Transport resolveTransport(final Config netConfig) {
		final var transportConfig = netConfig.stringVal("transport");
		if (transportConfig == null || transportConfig.isEmpty()) {
			if (Epoll.isAvailable()) {
				return Transport.EPOLL;
			} else if (KQueue.isAvailable()) {
				return Transport.KQUEUE;
			} else {
				return Transport.NIO;
			}
		}
		return Transport.valueOf(transportConfig.toUpperCase(Locale.ROOT));
	}

	private static EventLoopGroup newIoGroup(
					final Class<EventLoopGroup> groupCls, final int threads, final String threadNamePrefix, final int ioRatio)
					throws ReflectiveOperationException {
		final var group = groupCls
						.getConstructor(Integer.TYPE, ThreadFactory.class)
						.newInstance(threads, new LogContextThreadFactory(threadNamePrefix, true));
		try {
			final var setIoRatioMethod = groupCls.getMethod("setIoRatio", Integer.TYPE);
			setIoRatioMethod.invoke(group, ioRatio);
		} catch (final ReflectiveOperationException e) {
			LogUtil.exception(Level.ERROR, e, "Failed to set the I/O ratio");
		}
		return group;
	}

	/**
	 * Creates a further event-loop group with this driver's transport and I/O ratio, its threads
	 * named {@code ioWorker-<name>}. The driver owns it: {@link #doStop()} shuts it down with the
	 * base group within one budget, and {@link #shutdownExtraIoGroups()} releases it early when a
	 * start fails.
	 */
	protected final EventLoopGroup createIoGroup(final int threads, final String name) {
		final EventLoopGroup group;
		try {
			group = newIoGroup(ioExecutorCls, threads, "ioWorker-" + name, ioRatio);
		} catch (final ReflectiveOperationException e) {
			throw new LinkageError("Unable to initialize configured Netty transport", e);
		}
		extraIoGroups.add(new NamedIoGroup(name, group));
		Loggers.MSG.info("{}: use {} I/O workers for {}", toString(), threads, name);
		return group;
	}

	/** Shuts down every group {@link #createIoGroup} made, for a start that fails after making them. */
	protected final void shutdownExtraIoGroups() {
		final var groups = List.copyOf(extraIoGroups);
		extraIoGroups.removeAll(groups);
		warnLateIoGroups(shutdownIoGroups(groups));
	}

	/** Nothing has connected yet, so this needs none of the stop work of {@link #beforeIoShutdown()}. */
	@Override
	protected void releaseAfterFailedConstruction() {
		try {
			if (ioExecutor != null && !shutdownIoExecutor(ioExecutor)) {
				Loggers.ERR.warn(
								"{}: I/O workers did not stop within {} s",
								stepId,
								IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS);
			}
		} finally {
			try {
				if (connPool != null) {
					connPool.close();
				}
			} catch (final IOException e) {
				LogUtil.exception(Level.WARN, e, "{}: failed to close the connection pool", stepId);
			} finally {
				super.releaseAfterFailedConstruction();
			}
		}
	}

	/** Runs first in {@link #doStop()}, before any event-loop group shuts down. */
	protected void beforeIoShutdown() {}

	/**
	 * Whether every event-loop group terminated within the stop's budget; null until
	 * {@link #doStop()} shut them down.
	 */
	protected final Boolean ioStoppedInTime() {
		return ioStoppedInTime;
	}

	final EventLoopGroup baseIoGroup() {
		return ioExecutor;
	}

	final List<NamedIoGroup> extraIoGroups() {
		return List.copyOf(extraIoGroups);
	}

	protected NonBlockingConnPool createConnectionPool() {
		return new MultiNodeConnPoolImpl(
						storageNodeAddrs,
						bootstrap,
						this,
						storageNodePort,
						connAttemptsLimit,
						netTimeoutMilliSec,
						TimeUnit.MILLISECONDS);
	}

	final boolean shouldLogChannelFailureWarning() {
		return channelFailureWarned.compareAndSet(false, true);
	}

	@Override
	public final void adjustIoBuffers(final long avgTransferSize, final OpType opType) {
		final int size;
		try (final var logCtx = CloseableThreadContext.put(KEY_STEP_ID, stepId).put(KEY_CLASS_NAME, CLS_NAME)) {
			if (avgTransferSize < BUFF_SIZE_MIN) {
				size = BUFF_SIZE_MIN;
			} else if (BUFF_SIZE_MAX < avgTransferSize) {
				size = BUFF_SIZE_MAX;
			} else {
				size = (int) avgTransferSize;
			}
			if (OpType.CREATE.equals(opType)) {
				Loggers.MSG.info("Adjust output buffer size: {}", BinarySizeFormat.formatFixedSize(size));
				bootstrap.option(ChannelOption.SO_RCVBUF, BUFF_SIZE_MIN);
				bootstrap.option(ChannelOption.SO_SNDBUF, size);
			} else if (OpType.READ.equals(opType)) {
				Loggers.MSG.info("Adjust input buffer size: {}", BinarySizeFormat.formatFixedSize(size));
				bootstrap.option(ChannelOption.SO_RCVBUF, size);
				bootstrap.option(ChannelOption.SO_SNDBUF, BUFF_SIZE_MIN);
			} else if (OpType.NOOP.equals(opType)) {
				Loggers.MSG.info("Adjust I/O buffer sizes: {}", BinarySizeFormat.formatFixedSize(size));
				bootstrap.option(ChannelOption.SO_RCVBUF, size);
				bootstrap.option(ChannelOption.SO_SNDBUF, size);
			} else {
				bootstrap.option(ChannelOption.SO_RCVBUF, BUFF_SIZE_MIN);
				bootstrap.option(ChannelOption.SO_SNDBUF, BUFF_SIZE_MIN);
			}
		}
	}

	protected Channel getUnpooledConnection(final String storageNodeAddr, final int storageNodePort)
					throws ConnectException, InterruptedException {

		final InetSocketAddress socketAddr;
		if (storageNodeAddr.contains(":")) {
			final String addrParts[] = storageNodeAddr.split(":", 0);
			socketAddr = new InetSocketAddress(addrParts[0], Integer.parseInt(addrParts[1]));
		} else {
			socketAddr = new InetSocketAddress(storageNodeAddr, storageNodePort);
		}

		final Channel conn;
		final var connFuture = unpooledBootstrap().connect(socketAddr);
		if (netTimeoutMilliSec > 0) {
			if (connFuture.await(netTimeoutMilliSec, TimeUnit.MILLISECONDS)) {
				conn = connFuture.channel();
			} else {
				throw new ConnectTimeoutException();
			}
		} else {
			conn = connFuture.sync().channel();
		}
		return conn;
	}

	/**
	 * Starts a connection like the one {@link #getUnpooledConnection} makes, on the base event-loop
	 * group, to {@code destination}, an address already resolved, without waiting for it: the
	 * future completes on the event loop, failing after {@code connectTimeoutMillis}. The caller
	 * owns the connection once it connects, and closes it.
	 */
	protected final ChannelFuture connectUnpooled(final InetSocketAddress destination, final int connectTimeoutMillis) {
		if (destination.isUnresolved()) {
			throw new IllegalArgumentException("Not a resolved address: " + destination);
		}
		return unpooledBootstrap()
						.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMillis)
						.connect(destination);
	}

	private Bootstrap unpooledBootstrap() {
		return new Bootstrap()
						.group(ioExecutor)
						.channel(socketChannelCls)
						.handler(
										new ChannelInitializer<SocketChannel>() {
											@Override
											protected final void initChannel(final SocketChannel conn) throws Exception {
												try (final var logCtx = CloseableThreadContext.put(KEY_STEP_ID, stepId)
																.put(KEY_CLASS_NAME, CLS_NAME)) {
													appendHandlers(conn);
													Loggers.MSG.debug(
																	"{}: new unpooled connection {}, pipeline: {}",
																	stepId,
																	conn.hashCode(),
																	conn.pipeline());
												}
											}
										});
	}

	@Override
	protected void doStart() throws IllegalStateException {
		super.doStart();
		if (concurrencyLimit > 0) {
			try {
				connPool.preConnect(concurrencyLimit);
			} catch (final ConnectException e) {
				LogUtil.exception(Level.WARN, e, "Failed to pre-create the connections");
			} catch (final InterruptedException e) {
				throwUnchecked(e);
			}
		}
	}

	private Channel leaseActiveConnection() throws ConnectException {
		while (true) {
			final Channel conn = connPool.lease();
			if (conn.isActive()) {
				conn.attr(ATTR_KEY_RELEASED).set(Boolean.FALSE);
				return conn;
			}
			// An inactive connection is retired without waiting for asynchronous teardown.
			final var unusedClose = conn.close();
			connPool.release(conn);
		}
	}

	@Override
	protected boolean submit(final O op) throws IllegalStateException {

		ThreadContext.put(KEY_STEP_ID, stepId);
		ThreadContext.put(KEY_CLASS_NAME, CLS_NAME);

		Channel conn = null;
		if (!isStarted()) {
			throw new IllegalStateException();
		}
		if (concurrencyThrottle.tryAcquire()) {
			var dispatched = false;
			try {
				if (OpType.NOOP.equals(op.type())) {
					if (!beginDispatch(op)) {
						concurrencyThrottle.release();
						return false;
					}
					dispatched = true;
					op.startRequest();
					sendRequest(null, op);
					op.finishRequest();
					concurrencyThrottle.release();
					op.status(SUCC);
					op.startResponse();
					completeAfterSubmissionSafely(null, op);
				} else {
					if (!beginDispatch(op)) {
						concurrencyThrottle.release();
						return false;
					}
					dispatched = true;
					conn = leaseActiveConnection();
					conn.attr(ATTR_KEY_OPERATION).set(op);
					op.nodeAddr(conn.attr(ATTR_KEY_NODE).get());
					op.startRequest();
					sendRequest(conn, op);
				}
			} catch (final ConnectException e) {
				logConnectionLeaseFailure(e);
				if (!dispatched) {
					concurrencyThrottle.release();
					op.status(Operation.Status.FAIL_IO);
					completeAfterSubmissionSafely(null, op);
					return false;
				}
				op.status(Operation.Status.FAIL_IO);
				if (conn == null) {
					concurrencyThrottle.release();
				}
				completeAfterSubmissionSafely(conn, op);
				return false;
			} catch (final Throwable thrown) {
				throwUncheckedIfInterrupted(thrown);
				logSubmissionFailure(thrown);
				if (!dispatched) {
					if (conn == null) {
						concurrencyThrottle.release();
					} else {
						releaseUndispatchedConnection(conn, true);
					}
					return false;
				}
				op.status(Operation.Status.FAIL_UNKNOWN);
				if (conn == null) {
					concurrencyThrottle.release();
				}
				completeAfterSubmissionSafely(conn, op);
				return false;
			}
			return true;
		} else {
			return false;
		}
	}

	@Override
	@SuppressWarnings("unchecked")
	protected int submit(final List<O> ops, final int from, final int to)
					throws IllegalStateException {

		if (ops.size() == 0) {
			return 0;
		}
		final var needed = to - from;
		if (needed == 0) {
			return 0;
		}
		var permits = concurrencyThrottle.drainPermits();
		if (permits == 0) {
			return 0;
		}
		if (permits > needed) {
			concurrencyThrottle.release(permits - needed);
			permits = needed;
		}

		ThreadContext.put(KEY_STEP_ID, stepId);
		ThreadContext.put(KEY_CLASS_NAME, CLS_NAME);

		Channel conn = null;
		O nextOp = null;
		var n = 0;
		while (n < permits && isStarted() && isAdmissionOpen()) {
			conn = null; // reset so a stale channel from a prior iteration is never used
			nextOp = ops.get(from + n);
			var dispatched = false;
			try {
				if (OpType.NOOP.equals(nextOp.type())) {
					if (!beginDispatch(nextOp)) {
						break;
					}
					dispatched = true;
					nextOp.startRequest();
					sendRequest(null, nextOp);
					nextOp.finishRequest();
					concurrencyThrottle.release();
					nextOp.status(SUCC);
					nextOp.startResponse();
					completeAfterSubmissionSafely(null, nextOp);
				} else {
					if (!beginDispatch(nextOp)) {
						break;
					}
					dispatched = true;
					conn = leaseActiveConnection();
					conn.attr(ATTR_KEY_OPERATION).set(nextOp);
					nextOp.nodeAddr(conn.attr(ATTR_KEY_NODE).get());
					nextOp.startRequest();
					sendRequest(conn, nextOp);
				}
				n++;
			} catch (final ConnectException e) {
				logConnectionLeaseFailure(e);
				if (!dispatched) {
					concurrencyThrottle.release();
					nextOp.status(Operation.Status.FAIL_IO);
					completeAfterSubmissionSafely(null, nextOp);
					n++;
					break;
				}
				nextOp.status(Operation.Status.FAIL_IO);
				if (conn == null) {
					concurrencyThrottle.release();
				}
				completeAfterSubmissionSafely(conn, nextOp);
				n++;
				break;
			} catch (final Throwable thrown) {
				throwUncheckedIfInterrupted(thrown);
				logSubmissionFailure(thrown);
				if (!dispatched) {
					if (conn != null) {
						releaseUndispatchedConnection(conn, false);
					}
					break;
				}
				nextOp.status(Operation.Status.FAIL_UNKNOWN);
				if (conn == null) {
					concurrencyThrottle.release();
				}
				completeAfterSubmissionSafely(conn, nextOp);
				n++;
			}
		}
		// Shutdown or connection acquisition may stop the batch before every drained permit
		// becomes an in-flight request. Completed and asynchronous requests released or own
		// their permits; return only permits which never crossed dispatch.
		if (n < permits) {
			concurrencyThrottle.release(permits - n);
		}
		return n;
	}

	private void completeAfterSubmissionSafely(final Channel conn, final O op) {
		try {
			complete(conn, op);
		} catch (final Throwable cause) {
			throwUncheckedIfInterrupted(cause);
			// Result publication is extension-facing and may fail per operation. Completion has
			// already released transport ownership, so keep the submit loop bounded and let the
			// lifecycle deadline retain the unresolved outcome without retrying the release.
			LogUtil.exception(Level.DEBUG, cause, "Load operation result publication failure");
		}
	}

	private void logConnectionLeaseFailure(final ConnectException failure) {
		// Constructor-bypassing compatibility tests leave final fields null. Production instances
		// emit one actionable warning per driver and demote repetitive failures to DEBUG.
		if (connectionLeaseFailureWarned == null
						|| connectionLeaseFailureWarned.compareAndSet(false, true)) {
			LogUtil.exception(
							Level.WARN, failure,
							"Failed to lease the connection for a load operation; further failures are logged at DEBUG");
		} else {
			LogUtil.exception(Level.DEBUG, failure, "Failed to lease the connection for a load operation");
		}
	}

	private void logSubmissionFailure(final Throwable failure) {
		// The submission loop may encounter the same underlying failure for every operation in a
		// batch. Preserve one actionable warning per driver and retain later diagnostics at DEBUG.
		if (submissionFailureWarned == null
						|| submissionFailureWarned.compareAndSet(false, true)) {
			LogUtil.exception(
							Level.WARN, failure,
							"Failed to submit the load operations; further failures are logged at DEBUG");
		} else {
			LogUtil.exception(Level.DEBUG, failure, "Failed to submit the load operations");
		}
	}

	private void releaseUndispatchedConnection(final Channel conn, final boolean releasePermit) {
		if (conn.hasAttr(ATTR_KEY_OPERATION)) {
			conn.attr(ATTR_KEY_OPERATION).set(null);
		}
		conn.attr(ATTR_KEY_RELEASED).set(Boolean.TRUE);
		connPool.release(conn);
		if (releasePermit) {
			concurrencyThrottle.release();
		}
	}

	@Override
	protected final int submit(final List<O> ops)
					throws IllegalStateException {
		return submit(ops, 0, ops.size());
	}

	/**
	 * The event loops of this driver's base I/O group, counted from the group as created. A NIC-set
	 * driver reports it beside its per-NIC groups; it is read once per step report, not per operation.
	 */
	protected final int ioEventLoopCount() {
		var count = 0;
		for (final var ignored : ioExecutor) {
			count++;
		}
		return count;
	}

	/**
	 * The loops this driver owns, for its step's report: a NIC set's per-NIC and base groups, or the
	 * default route's group as created, with the configured {@code storage.driver.threads}.
	 */
	@Override
	public final EventLoops eventLoops() {
		if (this instanceof NicPathCounting counting) {
			final var resources = counting.nicSetResources();
			return resources == null ? null : EventLoops.of(resources);
		}
		return new EventLoops(EventLoopRoute.DEFAULT, configuredDriverThreads, ioEventLoopCount());
	}

	/**
	* Note that the particular implementation should also invoke the {@link #sendRequestData(Channel,
	* Operation)} method to send the actual payload (if any).
	*
	* @param channel the channel to send request to
	* @param op the load operation describing the item and the operation type to perform
	*/
	protected abstract void sendRequest(final Channel channel, final O op);

	// Payload writes are queued; the protocol's final write owns request-completion timing.
	// Awaiting or adding callbacks per chunk would change this established streaming contract.
	@SuppressWarnings("FutureReturnValueIgnored")
	protected final void sendRequestData(final Channel channel, final O op) throws IOException {

		final var opType = op.type();

		if (OpType.CREATE.equals(opType)) {
			final var item = op.item();
			if (item instanceof DataItem) {
				final var dataOp = (DataOperation) op;
				if (!(dataOp instanceof CompositeDataOperation)) {
					final var dataItem = (DataItem) item;
					final var srcPath = dataOp.srcPath();
					if (0 < dataItem.size() && (null == srcPath || srcPath.isEmpty())) {
						if (sslFlag) {
							channel.write(new SeekableByteChannelChunkedNioStream(dataItem));
						} else {
							channel.write(new DataItemFileRegion(dataItem));
						}
					}
					dataOp.countBytesDone(dataItem.size());
				}
			}
		} else if (OpType.UPDATE.equals(opType)) {
			final var item = op.item();
			if (item instanceof DataItem dataItem) {
				final var dataOp = (DataOperation) op;

				final var fixedRanges = (List<Range>) dataOp.fixedRanges();
				if (fixedRanges == null || fixedRanges.isEmpty()) {
					// random ranges update case
					final var updRangesMaskPair = dataOp.markedRangesMaskPair();
					final var rangeCount = rangeCount(dataItem.size());
					DataItem updatedRange;
					if (sslFlag) {
						// current layer updates first
						for (var i = 0; i < rangeCount; i++) {
							if (updRangesMaskPair[0].get(i)) {
								dataOp.currRangeIdx(i);
								updatedRange = dataOp.currRangeUpdate();
								channel.write(new SeekableByteChannelChunkedNioStream(updatedRange));
							}
						}
						// then next layer updates if any
						for (var i = 0; i < rangeCount; i++) {
							if (updRangesMaskPair[1].get(i)) {
								dataOp.currRangeIdx(i);
								updatedRange = dataOp.currRangeUpdate();
								channel.write(new SeekableByteChannelChunkedNioStream(updatedRange));
							}
						}
					} else {
						// current layer updates first
						for (var i = 0; i < rangeCount; i++) {
							if (updRangesMaskPair[0].get(i)) {
								dataOp.currRangeIdx(i);
								updatedRange = dataOp.currRangeUpdate();
								channel.write(new DataItemFileRegion(updatedRange));
							}
						}
						// then next layer updates if any
						for (var i = 0; i < rangeCount; i++) {
							if (updRangesMaskPair[1].get(i)) {
								dataOp.currRangeIdx(i);
								updatedRange = dataOp.currRangeUpdate();
								channel.write(new DataItemFileRegion(updatedRange));
							}
						}
					}
					// The item records the ranges as updated in complete(), once the UPDATE succeeds.
					dataOp.countBytesDone(dataOp.markedRangesSize());
				} else { // fixed byte ranges case
					// Overwrite and size-relative ranges address the size before the request.
					final var baseItemSize = dataItem.size();
					long appendBeg = baseItemSize;
					long bytesQueued = 0;
					long beg;
					long end;
					long size;
					if (sslFlag) {
						for (final var fixedRange : fixedRanges) {
							beg = fixedRange.getBeg();
							end = fixedRange.getEnd();
							size = fixedRange.getSize();
							if (size == -1) {
								if (beg == -1) {
									beg = baseItemSize - end;
									size = end;
								} else if (end == -1) {
									size = baseItemSize - beg;
								} else {
									size = end - beg + 1;
								}
							} else {
								// append: each one starts where the previous append of this request ended
								beg = appendBeg;
								appendBeg += size;
							}
							bytesQueued += size;
							channel.write(new SeekableByteChannelChunkedNioStream(dataItem.slice(beg, size)));
						}
					} else {
						for (final var fixedRange : fixedRanges) {
							beg = fixedRange.getBeg();
							end = fixedRange.getEnd();
							size = fixedRange.getSize();
							if (size == -1) {
								if (beg == -1) {
									beg = baseItemSize - end;
									size = end;
								} else if (end == -1) {
									size = baseItemSize - beg;
								} else {
									size = end - beg + 1;
								}
							} else {
								// append: each one starts where the previous append of this request ended
								beg = appendBeg;
								appendBeg += size;
							}
							bytesQueued += size;
							channel.write(new DataItemFileRegion(dataItem.slice(beg, size)));
						}
					}
					// The item grows by the appended bytes in complete(), once the UPDATE succeeds.
					dataOp.countBytesDone(bytesQueued);
				}
			}
		}
	}

	/**
	 * Records what a successful UPDATE that queued its body ({@code countBytesDone() > 0}, set only by
	 * {@link #sendRequestData}) changed in the item: a random-range UPDATE commits its marked ranges,
	 * and a fixed-range UPDATE grows the item by the sum of its appends. Only this success changes the
	 * item, so a failed attempt leaves it as it was and its retry sends the same ranges from the same
	 * state; a tagging UPDATE queues no body and changes nothing.
	 */
	private static void commitUpdate(final Operation<?> op) {
		if (!(op instanceof DataOperation<?> dataOp)
						|| dataOp.countBytesDone() <= 0
						|| !(op.item() instanceof DataItem dataItem)) {
			return;
		}
		final List<Range> fixedRanges = dataOp.fixedRanges();
		if (fixedRanges == null || fixedRanges.isEmpty()) {
			if (dataOp.hasMarkedRanges()) {
				dataItem.commitUpdatedRanges(dataOp.markedRangesMaskPair());
			}
			return;
		}
		long appended = 0;
		for (final var fixedRange : fixedRanges) {
			final long size = fixedRange.getSize();
			if (size != -1) {
				appended += size;
			}
		}
		if (appended > 0) {
			try {
				dataItem.size(dataItem.size() + appended);
			} catch (final IOException e) {
				throw new AssertionError(e);
			}
		}
	}

	void sendFullRequestComplete(final ChannelFuture future) {
		final Object rawOp = future.channel().attr(ATTR_KEY_OPERATION).get();
		if (rawOp != null && !(rawOp instanceof Operation)) {
			LogUtil.trace(Loggers.ERR, Level.ERROR, new ClassCastException(
							"sendFullRequestComplete: ATTR_KEY_OPERATION contains "
											+ rawOp.getClass().getName() + " instead of Operation"),
							"channel={}", future.channel());
			return;
		}
		final var op = (Operation) rawOp;
		try {
			op.finishRequest();
		} catch (final IllegalStateException e) {
			LogUtil.exception(Level.DEBUG, e, "{}", op.toString());
		}
	}

	@Override
	public void complete(final Channel channel, final O op) {

		ThreadContext.put(KEY_CLASS_NAME, CLS_NAME);
		ThreadContext.put(KEY_STEP_ID, stepId);

		try {
			if (op instanceof DeleteRequestOperation deleteOperation) {
				deleteOperation.markResponseLastByteReceived();
			} else {
				op.finishResponse();
			}
		} catch (final IllegalStateException e) {
			LogUtil.exception(Level.DEBUG, e, "{}: invalid load operation state", op.toString());
		}

		// An idle channel remains in the pipeline after it is returned to the pool.
		// Do not let a later IdleStateEvent complete this already-finished operation again.
		if (channel != null && channel.hasAttr(ATTR_KEY_OPERATION)) {
			channel.attr(ATTR_KEY_OPERATION).compareAndSet(op, null);
		}

		final boolean failed = op.status() != Operation.Status.SUCC;
		final boolean transportHeld = channel != null
						&& !channel.attr(ATTR_KEY_RELEASED).getAndSet(Boolean.TRUE);
		if (failed) {
			if (channel != null) {
				// Completion accounting must not wait for asynchronous channel teardown.
				final var unusedClose = channel.close();
			}
		} else if (transportHeld && OpType.UPDATE.equals(op.type())) {
			// Once per attempt: a second complete() finds the transport released.
			commitUpdate(op);
		}
		if (transportHeld && directDispatchEnabled()
						&& !failed
						&& channel.isActive()
						&& isDirectDispatchEligible(op)) {
			// Keep the permit and the channel across completion so the next queued operation can
			// start on this event-loop thread without a dispatcher hand-off or a pool round trip.
			var transferred = false;
			try {
				handleCompleted(op, false);
				transferred = tryDirectDispatch(channel);
			} finally {
				if (!transferred) {
					releaseTransport(channel);
				}
			}
			return;
		}
		// Release the permit and channel before reporting completion. Recycled
		// operations return through the shared LoadGenerator queue for redispatch.
		if (transportHeld) {
			releaseTransport(channel);
		}
		handleCompleted(op);
	}

	/**
	 * Netty drivers can transfer a completed operation's permit and channel to the next queued
	 * operation. Subclasses whose {@link #submit(Operation)} does per-operation preparation that
	 * {@link #sendRequest} alone does not perform must override this to return {@code false}, or
	 * directly dispatched operations would skip that preparation. A driver that can complete an
	 * operation with {@code SUCC} inside {@link #sendRequest} must return {@code false} too, or each
	 * completion would send the next operation from the same stack until it overflows.
	 */
	@Override
	protected boolean supportsDirectDispatch() {
		return true;
	}

	/**
	 * {@link #submit(Operation)} and direct dispatch call {@code startRequest()} for every request
	 * they send, a multipart upload's completion or abort included.
	 */
	@Override
	protected boolean timesUploadFinalization() {
		return true;
	}

	/**
	 * Returns a completed operation's permit and channel, once per request attempt. A driver whose
	 * attempts hold capacity beyond the permit releases it here too, then signals the dispatcher.
	 */
	protected void releaseTransport(final Channel channel) {
		concurrencyThrottle.release();
		connPool.release(channel);
		signalDispatchCapacityAvailable();
	}

	/**
	 * Sends the next plain queued operation on {@code conn}, which the caller still owns together
	 * with one concurrency permit. Returns {@code false} when no operation was taken and the caller
	 * must release both; {@code true} when ownership passed to the next operation, including a send
	 * failure which completes that operation and releases through the normal path.
	 */
	private boolean tryDirectDispatch(final Channel conn) {
		final O nextOp = pollForDirectDispatch();
		if (nextOp == null) {
			return false;
		}
		conn.attr(ATTR_KEY_RELEASED).set(Boolean.FALSE);
		try {
			conn.attr(ATTR_KEY_OPERATION).set(nextOp);
			nextOp.nodeAddr(conn.attr(ATTR_KEY_NODE).get());
			nextOp.startRequest();
			sendRequest(conn, nextOp);
		} catch (final Throwable thrown) {
			throwUncheckedIfInterrupted(thrown);
			logSubmissionFailure(thrown);
			nextOp.status(Operation.Status.FAIL_UNKNOWN);
			completeAfterSubmissionSafely(conn, nextOp);
		}
		return true;
	}

	@Override
	public final void channelReleased(final Channel channel) throws Exception {}

	@Override
	public final void channelAcquired(final Channel channel) throws Exception {}

	@Override
	public final void channelCreated(final Channel channel) throws Exception {
		try (final var ctx = CloseableThreadContext.put(KEY_STEP_ID, stepId).put(KEY_CLASS_NAME, CLS_NAME)) {
			appendHandlers(channel);
			if (Loggers.MSG.isTraceEnabled()) {
				Loggers.MSG.trace(
								"{}: new channel pipeline configured: {}", stepId, channel.pipeline().toString());
			}
		}
	}

	protected void appendHandlers(final Channel channel) {
		final var pipeline = channel.pipeline();
		if (sslFlag) {
			Loggers.MSG.debug("{}: SSL/TLS is enabled for the channel", stepId);
			// Under require, tells a refused handshake from a connect that failed before any TLS byte
			final var connectMark = PQC_MODE_REQUIRE.equals(sslPqcMode) ? new ConnectMark() : null;
			if (connectMark != null) {
				pipeline.addLast(connectMark);
			}
			// Only until the driver has logged a handshake: it removes itself, or the listener removes it
			final var groupObserver = tlsHandshakeLogged.get() ? null : new TlsHandshakeGroupObserver();
			if (groupObserver != null) {
				pipeline.addLast(groupObserver);
			}
			final var sslHandler = (SslHandler) sslCtx.newHandler(channel.alloc());
			applyNamedGroups(sslHandler.engine());
			sslHandler.handshakeFuture().addListener(future -> {
				if (groupObserver != null && pipeline.context(groupObserver) != null) {
					pipeline.remove(groupObserver);
				}
				if (connectMark != null && pipeline.context(connectMark) != null) {
					pipeline.remove(connectMark);
				}
				if (future.isSuccess()) {
					logNegotiatedTls(sslHandler, groupObserver == null ? null : groupObserver.negotiatedGroup());
				} else if (connectMark != null) {
					logPqcRefusal(connectMark.connected(), future.cause());
				}
			});
			pipeline.addLast(sslHandler);
		}
		if (netTimeoutMilliSec > 0) {
			// An inactivity timeout, not a request deadline: see NetInactivityHandler.
			pipeline.addLast(new NetInactivityHandler(netTimeoutMilliSec));
		}
	}

	void logNegotiatedTls(final SslHandler sslHandler) {
		logNegotiatedTls(sslHandler, null);
	}

	void logNegotiatedTls(final SslHandler sslHandler, final String negotiatedGroup) {
		if (!tlsHandshakeLogged.compareAndSet(false, true)) {
			return;
		}
		final var session = sslHandler.engine().getSession();
		Loggers.MSG.info(
						"{}: negotiated TLS protocol={}, cipher={}, group={}, stack={}",
						stepId,
						session.getProtocol(),
						session.getCipherSuite(),
						negotiatedGroup == null ? "unknown" : negotiatedGroup,
						sslStackName == null ? "unknown" : sslStackName);
	}

	/**
	 * Logs a handshake that failed under {@code pqcMode=require} once per step; the operation fails as for
	 * any other connection failure. Neither a connection whose TCP connect failed ({@code connected} false)
	 * nor a handshake cut short by the driver's own stop is a refusal, and neither uses up the step's ERROR.
	 */
	void logPqcRefusal(final boolean connected, final Throwable cause) {
		if (connected
						&& !stopping
						&& !isStopped()
						&& !isClosed()
						&& pqcRefusalSeen.compareAndSet(false, true)
						&& StepLogOnce.first(stepId, StepLogOnce.Kind.PQC_REQUIRE_REFUSED)) {
			Loggers.ERR.error(
							"{}: TLS handshake failed under pqcMode=require (offered groups: {}; TLSv1.3 only): {}",
							stepId,
							String.join(", ", sslNamedGroups),
							cause == null ? "unknown error" : cause.toString());
		}
	}

	void applyNamedGroups(final SSLEngine sslEngine) {
		if (sslNamedGroups.length == 0) {
			return;
		}
		try {
			final SSLParameters sslParameters = sslEngine.getSSLParameters();
			sslParameters.setNamedGroups(sslNamedGroups);
			sslEngine.setSSLParameters(sslParameters);
		} catch (final RuntimeException e) {
			if (PQC_MODE_REQUIRE.equals(sslPqcMode)) {
				throw e;
			}
			if (namedGroupsWarned.compareAndSet(false, true)) {
				LogUtil.exception(Level.WARN, e, "{}: failed to apply SSL named groups", stepId);
			}
		}
	}

	/** The {@code pqcMode} value, lower-cased; null or blank is {@code off}, and any other value is refused. */
	static String parsePqcMode(final String mode) {
		if (mode == null || mode.isBlank()) {
			return PQC_MODE_OFF;
		}
		final var normalized = mode.trim().toLowerCase(Locale.ROOT);
		if (!PQC_MODES.contains(normalized)) {
			throw IllegalConfigurationException.publicFailure(
							"Unknown storage.net.ssl.pqcMode \"" + mode + "\"; valid values: " + String.join(", ", PQC_MODES),
							"Unknown storage.net.ssl.pqcMode value; valid values: " + String.join(", ", PQC_MODES),
							null);
		}
		return normalized;
	}

	/**
	 * The Netty SSL provider for {@code storage.net.ssl.provider}: null or blank defaults to {@link SslProvider#JDK};
	 * OpenSSL providers are refused because the bundle does not ship {@code netty-tcnative}; any other value is refused.
	 */
	static SslProvider parseSslProvider(final String providerName) {
		if (providerName == null || providerName.isBlank()) {
			return SslProvider.JDK;
		}
		final var trimmed = providerName.trim();
		final var normalized = trimmed.toUpperCase(Locale.ROOT);
		if (SslProvider.JDK.name().equals(normalized)) {
			return SslProvider.JDK;
		}
		if (SslProvider.OPENSSL.name().equals(normalized) || SslProvider.OPENSSL_REFCNT.name().equals(normalized)) {
			// The public message names the provider by its upper-case name, one of a fixed set
			throw IllegalConfigurationException.publicFailure(
							"storage.net.ssl.provider="
											+ trimmed
											+ " is not supported because the bundle does not ship netty-tcnative; use storage.net.ssl.provider=JDK",
							"storage.net.ssl.provider="
											+ normalized
											+ " is not supported because the bundle does not ship netty-tcnative; use storage.net.ssl.provider=JDK",
							null);
		}
		throw IllegalConfigurationException.publicFailure(
						"Unknown storage.net.ssl.provider \"" + providerName + "\"; valid value: JDK",
						"Unknown storage.net.ssl.provider value; valid value: JDK",
						null);
	}

	/** The groups {@code pqcMode=off} offers: the configured ones without post-quantum groups. */
	static String[] offGroups(final String[] configuredGroups) {
		final var classical = TlsGroupSupport.classicalGroups(configuredGroups);
		if (classical.length > 0) {
			return classical;
		}
		if (TlsGroupSupport.pqcGroups(configuredGroups).length > 0) {
			throw IllegalConfigurationException.publicFailure(
							"pqcMode=off offers no post-quantum group, but storage.net.ssl.namedGroups has only post-quantum groups ("
											+ String.join(", ", configuredGroups)
											+ "); add a classical group or use pqcMode=prefer",
							"storage.net.ssl.pqcMode=off offers no post-quantum group, but storage.net.ssl.namedGroups has only"
											+ " post-quantum groups; add a classical group or use storage.net.ssl.pqcMode=prefer",
							null);
		}
		// An empty list would leave the choice to the JDK, whose default may offer a post-quantum group
		return OFF_DEFAULT_GROUPS.toArray(new String[0]);
	}

	/**
	 * Writes one ClientHello from the built context with the groups a connection gets, and checks its
	 * {@code supported_groups}: under {@code require} it must offer a post-quantum group, under {@code off} it
	 * must not. Neither SunJSSE nor BCJSSE refuses a group it cannot offer, so the ClientHello is the record.
	 */
	private void checkClientHelloGroups() {
		final List<String> offered;
		try {
			final var engine = sslCtx.newEngine(ByteBufAllocator.DEFAULT);
			applyNamedGroups(engine);
			offered = TlsGroupSupport.offeredGroups(engine);
		} catch (final SSLException | RuntimeException e) {
			throw new IllegalConfigurationException(
							"pqcMode=" + sslPqcMode + ": the TLS stack " + sslStackName + " cannot write a ClientHello", e);
		}
		final var problem = clientHelloProblem(sslPqcMode, sslStackName, sslNamedGroups, offered);
		if (problem != null) {
			throw new IllegalConfigurationException(problem);
		}
	}

	/**
	 * Why the groups a ClientHello {@code offered} break {@code pqcMode}, or {@code null} when they do not:
	 * {@code require} needs a post-quantum group, and {@code off} must have none.
	 */
	static String clientHelloProblem(
					final String pqcMode, final String stack, final String[] namedGroups, final List<String> offered) {
		final boolean pqcOffered = TlsGroupSupport.offersPqcGroup(offered);
		if (PQC_MODE_REQUIRE.equals(pqcMode) && !pqcOffered) {
			return "pqcMode=require: the TLS stack "
							+ stack
							+ " offers no post-quantum group of "
							+ String.join(", ", namedGroups)
							+ " (offered: "
							+ String.join(", ", offered)
							+ ")";
		}
		if (PQC_MODE_OFF.equals(pqcMode) && pqcOffered) {
			return "pqcMode=off: the TLS stack "
							+ stack
							+ " offers a post-quantum group although storage.net.ssl.namedGroups is "
							+ String.join(", ", namedGroups)
							+ " (offered: "
							+ String.join(", ", offered)
							+ "); check -Djdk.tls.namedGroups";
		}
		return null;
	}

	private void useJsseProvider(final SslContextBuilder sslBuilder, final String jsseProviderName)
					throws IllegalConfigurationException {
		final var jsseProvider = resolveJsseProvider(jsseProviderName);
		if (jsseProvider == null) {
			if (PQC_MODE_REQUIRE.equals(sslPqcMode)) {
				throw IllegalConfigurationException.publicFailure(
								"PQC TLS provider \"" + jsseProviderName + "\" is unavailable in require mode",
								"the TLS provider storage.net.ssl.jsseProvider names is unavailable, and storage.net.ssl.pqcMode=require"
												+ " needs it",
								null);
			}
			Loggers.MSG.warn(
							"{}: PQC TLS provider \"{}\" is unavailable; falling back to default JSSE provider",
							stepId,
							jsseProviderName);
		} else {
			sslBuilder.sslContextProvider(jsseProvider);
			Loggers.MSG.info("{}: SSL/TLS JSSE provider: {}", stepId, jsseProvider.getName());
		}
	}

	/** Whether {@code jsseProvider} asks SPT to pick the TLS stack: {@code auto}, or unset. */
	static boolean isAutoJsseProvider(final String jsseProvider) {
		return jsseProvider == null || jsseProvider.isBlank() || AUTO_JSSE_PROVIDER.equalsIgnoreCase(jsseProvider.trim());
	}

	/**
	 * The name of the JDK's default TLS provider (for example {@code SunJSSE}) when it can serve the configured
	 * groups' post-quantum key exchange, or {@code null} when SPT needs Bouncy Castle's TLS for it.
	 *
	 * <p>It can when the configured groups hold no post-quantum group, when the configured protocols lack TLS 1.3
	 * (no stack offers a post-quantum group over TLS 1.2), or when its ClientHello offers one of the configured
	 * post-quantum groups. Only the ClientHello tells: the JDK accepts group names it does not
	 * offer (JDK 21 drops the hybrid groups), and its default list omits groups it can offer. A probe that
	 * fails counts as no offer.
	 */
	static String jdkTlsProviderOfferingPqc(final List<String> protocols, final String[] namedGroups) {
		final SSLContext jdkContext;
		try {
			jdkContext = SSLContext.getInstance("TLS");
			jdkContext.init(null, null, null);
		} catch (final GeneralSecurityException e) {
			return null;
		}
		final var jdkProviderName = jdkContext.getProvider().getName();
		if (!TlsGroupSupport.hasPqcGroup(namedGroups) || !hasTls13(protocols)) {
			// The post-quantum groups are TLS 1.3 only: no TLS stack offers one over TLS 1.2
			return jdkProviderName;
		}
		final List<String> offered;
		try {
			final var engine = jdkContext.createSSLEngine();
			engine.setUseClientMode(true);
			engine.setEnabledProtocols(protocols.toArray(new String[]{}));
			final var sslParameters = engine.getSSLParameters();
			sslParameters.setNamedGroups(namedGroups);
			engine.setSSLParameters(sslParameters);
			offered = TlsGroupSupport.offeredGroups(engine);
		} catch (final SSLException | RuntimeException e) {
			return null;
		}
		final var configuredPqc = new HashSet<String>();
		for (final var group : TlsGroupSupport.pqcGroups(namedGroups)) {
			configuredPqc.add(group.toLowerCase(Locale.ROOT));
		}
		for (final var group : offered) {
			if (configuredPqc.contains(group.toLowerCase(Locale.ROOT))) {
				return jdkProviderName;
			}
		}
		return null;
	}

	private static Provider resolveJsseProvider(final String providerName) {
		if (providerName == null || providerName.isBlank()) {
			return null;
		}
		final var normalizedName = providerName.trim();
		// BCJSSE is always SPT's own, with the JDK's AEAD ciphers, even when a BCJSSE is registered JVM-wide
		if (BC_JSSE_PROVIDER_NAME.equalsIgnoreCase(normalizedName) || BC_JSSE_PROVIDER_CLASS.equals(normalizedName)) {
			return newBouncyCastleJsseProvider();
		}
		final var provider = Security.getProvider(normalizedName);
		if (provider != null) {
			return provider;
		}
		return instantiateProviderClass(normalizedName);
	}

	private static boolean hasTls13(final List<String> protocols) {
		for (final var protocol : protocols) {
			if (protocol != null && TLS13.equalsIgnoreCase(protocol.trim())) {
				return true;
			}
		}
		return false;
	}

	/**
	 * The configured group or protocol names, trimmed and without blanks: a list parsed from
	 * {@code "x25519, X25519MLKEM768"} keeps the space, and the TLS stacks drop or refuse a name they do not recognise.
	 */
	static String[] trimmedNames(final List<String> names) {
		final var trimmed = new ArrayList<String>(names.size());
		for (final var name : names) {
			if (name != null && !name.isBlank()) {
				trimmed.add(name.trim());
			}
		}
		return trimmed.toArray(new String[]{});
	}

	private static Provider instantiateProviderClass(final String providerClassName) {
		try {
			final var providerClass = Class.forName(providerClassName);
			if (Provider.class.isAssignableFrom(providerClass)) {
				return (Provider) providerClass.getDeclaredConstructor().newInstance();
			}
		} catch (final ReflectiveOperationException ignored) {
			// Optional provider lookup: the caller selects the configured fallback.
		}
		return null;
	}

	private static Provider newBouncyCastleJsseProvider() {
		try {
			return BouncyCastleJsseFactory.newSplitAeadProvider();
		} catch (final LinkageError ignored) {
			// The Bouncy Castle classes are absent: the caller applies the configured fallback
			return null;
		}
	}

	private static String sslStringVal(final Config sslConfig, final String key, final String fallback) {
		try {
			final var value = sslConfig.stringVal(key);
			return value == null ? fallback : value;
		} catch (final InvalidValuePathException | NoSuchElementException ignored) {
			return fallback;
		}
	}

	private static List<String> sslListVal(final Config sslConfig, final String key) {
		try {
			final var value = sslConfig.<String> listVal(key);
			return value == null ? List.of() : value;
		} catch (final InvalidValuePathException | NoSuchElementException ignored) {
			return List.of();
		}
	}

	@Override
	protected final void doStop() throws IllegalStateException {
		// close() always stops first, so this covers every path that closes the channels
		stopping = true;
		try (final var ctx = CloseableThreadContext.put(KEY_STEP_ID, stepId).put(KEY_CLASS_NAME, CLS_NAME)) {
			beforeIoShutdown();
			Loggers.MSG.debug("{}: shutdown the I/O executor", toString());
			if (!extraIoGroups.isEmpty()) {
				final var groups = new ArrayList<NamedIoGroup>(1 + extraIoGroups.size());
				groups.add(new NamedIoGroup(BASE_IO_GROUP_NAME, ioExecutor));
				groups.addAll(extraIoGroups);
				final var late = shutdownIoGroups(groups);
				ioStoppedInTime = late.isEmpty();
				warnLateIoGroups(late);
			} else if (shutdownIoExecutor(ioExecutor)) {
				ioStoppedInTime = true;
				Loggers.MSG.debug("{}: I/O workers stopped in time", toString());
			} else {
				ioStoppedInTime = false;
				Loggers.ERR.warn(
								"{}: I/O workers did not stop within {} s",
								toString(),
								IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS);
			}
		}

	}

	static boolean shutdownIoExecutor(final EventLoopGroup ioExecutor) {
		return ioExecutor
						.shutdownGracefully(0, 0, TimeUnit.NANOSECONDS)
						.awaitUninterruptibly(IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
	}

	/**
	 * Starts every group's shutdown, then waits for all of them within one
	 * {@link #IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS} budget.
	 *
	 * @return the names of the groups that did not stop in time
	 */
	static List<String> shutdownIoGroups(final List<NamedIoGroup> groups) {
		final var terminations = new ArrayList<Future<?>>(groups.size());
		for (final var group : groups) {
			terminations.add(group.group().shutdownGracefully(0, 0, TimeUnit.NANOSECONDS));
		}
		final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS);
		final var late = new ArrayList<String>();
		for (int i = 0; i < groups.size(); i++) {
			final long left = Math.max(0, deadline - System.nanoTime());
			if (!terminations.get(i).awaitUninterruptibly(left, TimeUnit.NANOSECONDS)) {
				late.add(groups.get(i).name());
			}
		}
		return late;
	}

	private void warnLateIoGroups(final List<String> late) {
		for (final var name : late) {
			Loggers.ERR.warn(
							"{}: I/O workers of {} did not stop within {} s",
							toString(),
							name,
							IO_WORKER_SHUTDOWN_TIMEOUT_SECONDS);
		}
	}

	record NamedIoGroup(String name, EventLoopGroup group) {}

	/**
	 * Records that a connection's TCP connect succeeded: {@code channelActive} fired, or the channel was
	 * already active when the handler was added. It leaves the pipeline at {@code channelActive}.
	 */
	static final class ConnectMark extends ChannelInboundHandlerAdapter {

		private volatile boolean connected;

		boolean connected() {
			return connected;
		}

		@Override
		public void handlerAdded(final ChannelHandlerContext ctx) {
			if (ctx.channel().isActive()) {
				connected = true;
			}
		}

		@Override
		public void channelActive(final ChannelHandlerContext ctx) {
			connected = true;
			ctx.fireChannelActive();
			if (ctx.pipeline().context(this) != null) {
				ctx.pipeline().remove(this);
			}
		}
	}

	@Override
	protected void doClose() throws IllegalStateException, IOException {
		try {
			connPool.close();
		} catch (final IOException e) {
			LogUtil.exception(Level.WARN, e, "{}: failed to close the connection pool", toString());
		}
		super.doClose();
	}
}

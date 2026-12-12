package com.dell.spt.storage.driver.coop.netty.http.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.data.SeedDataInput;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.data.range.RangeReadAttempt;
import com.dell.spt.base.item.op.data.range.RangeReadOperation;
import com.dell.spt.base.item.op.data.range.RangeReadPolicy;
import com.dell.spt.base.load.generator.LoadGenerator;
import com.dell.spt.base.load.step.local.context.range.RangeReadRuntime;
import com.dell.spt.base.nic.Ipv4;
import com.dell.spt.base.nic.Ipv4Prefix;
import com.dell.spt.base.nic.NicInventory;
import com.dell.spt.base.nic.NicPathCounting;
import com.dell.spt.base.nic.NicPathRows;
import com.dell.spt.base.storage.driver.nic.NicSetDriverFactory;
import com.dell.spt.storage.driver.coop.netty.nic.NicBinding;
import com.dell.spt.storage.driver.coop.netty.nic.NicSetConnectionPool;
import com.dell.spt.storage.driver.coop.netty.nic.NicSetSettings;
import com.dell.spt.storage.driver.coop.netty.nic.NicSetSupport;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.StandardSocketOptions;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

/**
 * Loopback NICs and an in-memory S3 stub for tests of the real S3 drivers with a NIC set. Four
 * loopback addresses stand in for four NICs: the fixture inventory gives each its own address and
 * port, and the source-address binding replaces the device binding, which loopback cannot show.
 * The stub records each request's source address, keeps the objects written to it and can hold
 * requests before it answers them.
 */
final class NicSetLoopback implements AutoCloseable {

	static final List<String> NICS = List.of("lo-a", "lo-b", "lo-c", "lo-d");
	static final List<String> ADDRESSES = List.of("127.0.0.2", "127.0.0.3", "127.0.0.4", "127.0.0.5");
	static final String KERNEL_SOURCE = "127.0.0.1";
	/** The fixture resolver answers it with the listeners' address. */
	static final String HOSTNAME = "s3-b.example";
	static final String BUCKET = "/bucket";
	private static final long HOLD_SECONDS = 30;
	private static final ThreadLocal<Runnable> REPLY_STARTED = new ThreadLocal<>();
	private static final Pattern KEY = Pattern.compile("<Key>([^<]*)</Key>");

	private static final NicInventory.Sysctls SYSCTLS = new NicInventory.Sysctls(1, 2, 2);
	private static final NicInventory INVENTORY = new NicInventory(
					List.of(nic(0), nic(1), nic(2), nic(3)),
					List.of(),
					NICS.stream().map(NicSetLoopback::route).toList(),
					SYSCTLS);
	static final NicSetSupport.Environment ENVIRONMENT = new NicSetSupport.Environment(
					() -> INVENTORY,
					host -> HOSTNAME.equals(host) ? Ipv4.parse(KERNEL_SOURCE) : Ipv4.parse(host),
					NicBinding.SOURCE_ADDRESS);

	/** One request as the stub received it; {@code source} and {@code port} name its connection. */
	record Request(int listener, String method, String path, String query, String host, String source, int port, String range) {

		/** A request on an object key in any bucket; the bucket check and listings are on the bucket itself. */
		boolean isObjectRequest() {
			return path.indexOf('/', 1) > 0;
		}

		/** A multipart upload's part. */
		boolean isPart() {
			return "PUT".equals(method) && query != null && query.contains("partNumber=");
		}
	}

	private final List<HttpServer> servers = new ArrayList<>();
	private final ExecutorService serverThreads = Executors.newCachedThreadPool();
	private final List<Request> requests = new CopyOnWriteArrayList<>();
	/** The integrity digest header of each multipart initiation, in arrival order. */
	private final List<String> initiationDigests = new CopyOnWriteArrayList<>();
	private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
	/** Each upload's parts by number; parts of one upload arrive on several listeners at once. */
	private final Map<String, Map<Integer, byte[]>> uploads = new ConcurrentHashMap<>();
	private final Map<String, String> tags = new ConcurrentHashMap<>();
	private final AtomicInteger uploadIds = new AtomicInteger();
	private final AtomicInteger peakOpenUploads = new AtomicInteger();
	private final Map<String, AtomicInteger> active = new ConcurrentHashMap<>();
	private final Map<String, AtomicInteger> peaks = new ConcurrentHashMap<>();
	private final AtomicInteger objectRequestCount = new AtomicInteger();
	private volatile CountDownLatch gate;
	/** The size the stub gives an object nobody wrote, whose reads return zeros. */
	volatile long absentObjectSize = EndpointSelectionTestSupport.ITEM_SIZE;
	/** Which listeners drop every object request without answering, after accepting its connection. */
	volatile IntPredicate dropOnListener = listener -> false;
	/** Which object requests, counted from 1, the stub answers with 503. */
	volatile IntPredicate failObjectRequest = n -> false;
	/** Which object requests, counted from 1, the stub drops without answering: the connection closes. */
	volatile IntPredicate dropObjectRequest = n -> false;
	/** Which listeners' object requests {@link #hold()} holds; every listener's by default. */
	volatile IntPredicate holdOnListener = listener -> true;
	/** Whether the stub answers every part upload with 503, whatever its count. */
	volatile boolean failParts;
	/** Which object requests the stub answers with 503, chosen by the request itself. */
	volatile Predicate<Request> failRequest = request -> false;
	/** The status of the replies that fail requests chosen above: 503 unless a test sets another. */
	volatile int failureStatus = 503;
	/** How long the stub waits before it takes a multipart abort; the upload stays open meanwhile. */
	volatile long abortDelayMillis;
	/** Whether the stub never answers a multipart abort: it holds the request until {@link #close()}. */
	volatile boolean abortsUnanswered;
	/** How long the stub holds each handler after its reply, a test of the counter's end; 0 by default. */
	volatile long lingerAfterReplyMillis;
	private final CountDownLatch closed = new CountDownLatch(1);
	/** The body of the replies that fail requests chosen above. */
	volatile String failureBody = "error";
	/**
	 * Which multipart completions the stub answers 200 with {@link #completionErrorBody}, as S3 answers
	 * a completion that failed after its status line: the upload stays open.
	 */
	volatile Predicate<Request> failCompletionWithErrorBody = request -> false;
	/**
	 * The body of those answers, sent chunked: its leading whitespace, as S3's keep-alive, goes in a
	 * chunk of its own before the rest.
	 */
	volatile String completionErrorBody = "<Error><Code>InternalError</Code></Error>";
	/** How long the stub waits before it answers each object request, chosen by the request itself; none by default. */
	volatile ToLongFunction<Request> answerDelayMillis = request -> 0;
	/**
	 * The upload ID each 200 initiation reply carries, given the one the stub opened; {@code null}
	 * answers with no body at all. The opened one by default.
	 */
	volatile UnaryOperator<String> initiationUploadId = uploadId -> uploadId;
	/**
	 * Which copies (a PUT with {@code x-amz-copy-source}) the stub answers 200 with {@link
	 * #copyErrorBody}, as S3 may answer a copy that fails after its status line; such a copy writes
	 * nothing. Every other copy copies its source and is answered with a {@code <CopyObjectResult>}.
	 */
	volatile Predicate<Request> failCopyWithErrorBody = request -> false;
	volatile String copyErrorBody = "<Error><Code>InternalError</Code></Error>";
	/** The {@code ETag} header of the 200 reply to each part, chosen by the part's request; {@code null} sends none. */
	volatile Function<Request, String> partETag = request -> "\"etag-" + requests.size() + "\"";
	/** The body of the 200 reply to each part, as a proxy may send one; none by default. */
	volatile String partReplyBody;
	/** The body of each multipart completion request the stub completed, in order. */
	final List<String> completionBodies = new CopyOnWriteArrayList<>();

	/** The storage configuration of a driver with these endpoints and NICs. */
	static Config storage(final List<String> endpoints, final List<String> interfaces, final int concurrency) {
		return root(endpoints, interfaces, concurrency).configVal("storage");
	}

	/** The whole configuration around {@link #storage}, for engine scenarios. */
	static Config root(final List<String> endpoints, final List<String> interfaces, final int concurrency) {
		final Config root = S3StorageDriverTest.baseConfig(false, 4, false, null, KERNEL_SOURCE);
		root.val("storage-net-transport", "epoll");
		root.val("storage-net-interfaces", interfaces);
		root.val("storage-net-node-addrs", endpoints);
		root.val("storage-net-timeoutMilliSec", 2_000);
		root.val("storage-net-http-headers", Map.of());
		root.val("storage-driver-limit-concurrency", concurrency);
		root.val("storage-driver-threads", 1);
		return root;
	}

	/** A plain-driver test run: the driver and the results it published. */
	record Run(S3NicSetDriver<DataItem, Operation<DataItem>> driver, EndpointSelectionTestSupport.Results results) {

		Operation<?> execute(final Operation<DataItem> op) throws Exception {
			assertTrue(driver.put(op));
			return results.await();
		}

		/**
		 * Runs the operation and waits for its attempt to end, for tests of the NIC rotation. The result
		 * comes first, and an operation queued before the attempt ends continues on its connection.
		 */
		Operation<?> executeAlone(final Operation<DataItem> op) throws Exception {
			final var result = execute(op);
			final var admission = pool().admission();
			waitFor(() -> IntStream.range(0, admission.size()).allMatch(nic -> admission.count(nic) == 0), "the attempt ended");
			return result;
		}

		NicSetConnectionPool pool() {
			return driver.connectionPool();
		}
	}

	/** A plain driver on the fixture environment; the caller starts and closes it. */
	static S3NicSetDriver<DataItem, Operation<DataItem>> driver(final Config storage, final boolean verify) throws Exception {
		return S3NicSetDriver.create("nic-set-test", new SeedDataInput(1, EndpointSelectionTestSupport.ITEM_SIZE, 1, true),
						storage, verify, 16, NicSetSettings.fromStorage(storage).orElseThrow(), ENVIRONMENT);
	}

	/** Starts {@code driver} with a result collector. */
	static Run started(final S3NicSetDriver<DataItem, Operation<DataItem>> driver) {
		final var results = new EndpointSelectionTestSupport.Results();
		driver.operationResultOutput(results);
		driver.start();
		return new Run(driver, results);
	}

	/** The driver type of {@link Factory}. */
	static final String DRIVER_TYPE = "s3-nic-loopback";

	/**
	 * The {@code s3} NIC-set drivers on the fixture environment, for engine scenarios, in which the
	 * shipped factory would resolve its NICs on the host. It keeps every driver it creates.
	 */
	static final class Factory
					implements NicSetDriverFactory<DataItem, Operation<DataItem>, S3NicSetDriver<DataItem, Operation<DataItem>>> {

		final List<S3NicSetDriver<DataItem, Operation<DataItem>>> drivers = new CopyOnWriteArrayList<>();

		@Override
		public String id() {
			return DRIVER_TYPE;
		}

		@Override
		public S3NicSetDriver<DataItem, Operation<DataItem>> create(final String stepId, final DataInput dataInput,
						final Config storageConfig, final boolean verifyFlag, final int batchSize)
						throws IllegalConfigurationException, InterruptedException {
			final S3NicSetDriver<DataItem, Operation<DataItem>> driver = S3NicSetDriver.create(stepId, dataInput, storageConfig,
							verifyFlag, batchSize, NicSetSettings.fromStorage(storageConfig).orElseThrow(), ENVIRONMENT);
			drivers.add(driver);
			return driver;
		}

		/** The S3 extension on the class path brings the schema and the defaults. */
		@Override
		public Config defaults(final Path appHomePath) {
			return null;
		}

		@Override
		public SchemaProvider schemaProvider() {
			return null;
		}

		@Override
		public void install(final Path dstPath) {}
	}

	/** Drives the range driver through its runtime, as the range endpoint-selection tests do. */
	static final class RangeRun implements AutoCloseable {

		final S3RangeNicSetDriver driver;
		final RangeReadRuntime<DataItem> runtime;
		private final RangeReadPolicy policy;
		private final long objectSize;
		private final ScheduledExecutorService retryThread = Executors.newSingleThreadScheduledExecutor();
		private final BlockingQueue<Operation.Status> terminal = new LinkedBlockingQueue<>();
		private final BlockingQueue<RangeReadOperation<DataItem>> results = new LinkedBlockingQueue<>();
		/** Runs before a failed attempt's retry is queued, on the thread that settled the attempt. */
		volatile Runnable beforeRetry = () -> {};
		private boolean closed;

		RangeRun(final Config storage, final RangeReadPolicy policy, final long objectSize) throws Exception {
			this(storage, policy, objectSize, false);
		}

		/** With {@code retry}, a failed attempt is retried once, as the range step's retry limit allows. */
		@SuppressWarnings("unchecked")
		RangeRun(final Config storage, final RangeReadPolicy policy, final long objectSize, final boolean retry) throws Exception {
			this.policy = policy;
			this.objectSize = objectSize;
			driver = S3RangeNicSetDriver.create("nic-set-range", new SeedDataInput(1, EndpointSelectionTestSupport.ITEM_SIZE, 1, true),
							storage, 4, policy, NicSetSettings.fromStorage(storage).orElseThrow(), ENVIRONMENT);
			runtime = driver.rangeReadRuntime();
			final LoadGenerator<DataItem, RangeReadOperation<DataItem>> generator = mock(LoadGenerator.class);
			when(generator.supportsRangeRetry()).thenReturn(true);
			when(generator.retryRange(any(), any())).thenAnswer(call -> {
				final RangeReadOperation<DataItem> op = call.getArgument(0);
				final RangeReadAttempt attempt = call.getArgument(1);
				beforeRetry.run();
				return op.circulation().claimRetryQueue(attempt) && runtime.admission().put(op);
			});
			driver.operationResultOutput(runtime.bind(generator, driver.operationLifecycle(), retry, 1,
							(delay, task) -> retryThread.schedule(task, delay, TimeUnit.MILLISECONDS),
							op -> terminal.add(op.status()), results::add));
			driver.start();
		}

		RangeReadOperation<DataItem> read(final String name) {
			final var op = new RangeReadOperation<DataItem>(0, new DataItemImpl(name, 0, objectSize), BUCKET, BUCKET, null, policy);
			assertTrue(runtime.tracker().generatorBuffered(op));
			assertTrue(runtime.admission().put(op));
			return op;
		}

		RangeReadOperation<DataItem> outcome() throws InterruptedException {
			final var status = terminal.poll(EndpointSelectionTestSupport.RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertNotNull(status, () -> "No terminal result: " + runtime.snapshot());
			final var result = results.poll(EndpointSelectionTestSupport.RESULT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			assertNotNull(result, "Every determinate outcome reaches the trace callback");
			assertEquals(status, result.status());
			return result;
		}

		/** The next terminal status within {@code millis}, or null. */
		Operation.Status pollTerminal(final long millis) throws InterruptedException {
			return terminal.poll(millis, TimeUnit.MILLISECONDS);
		}

		NicSetConnectionPool pool() {
			return driver.connectionPool();
		}

		@Override
		public void close() throws Exception {
			if (closed) {
				return;
			}
			closed = true;
			try {
				runtime.closeAdmission();
				driver.closeAdmission();
				driver.close();
				runtime.close();
				assertEquals(0, driver.activeRangeTransports());
				assertNull(driver.terminalFailure());
				assertNull(runtime.failure());
			} finally {
				retryThread.shutdownNow();
			}
		}
	}

	/** The first {@code count} NICs. */
	static List<String> nics(final int count) {
		return NICS.subList(0, count);
	}

	/** The source address of NIC {@code name}. */
	static String address(final String name) {
		return ADDRESSES.get(NICS.indexOf(name));
	}

	/** Starts {@code count} listeners and returns their endpoints, in order. */
	List<String> listeners(final int count) throws IOException {
		final List<String> endpoints = new ArrayList<>();
		for (var i = 0; i < count; i++) {
			final var index = servers.size();
			final var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
			server.createContext("/", exchange -> handle(index, exchange));
			server.setExecutor(serverThreads);
			server.start();
			servers.add(server);
			endpoints.add(KERNEL_SOURCE + ":" + server.getAddress().getPort());
		}
		return endpoints;
	}

	/** Stops listener {@code index}; its connections close. */
	void stop(final int index) {
		servers.get(index).stop(0);
	}

	/** Whether this host drops a SYN that finds the accept queue full, which {@link #blackhole} needs, rather than resetting it. */
	static boolean dropsSynsOnAFullAcceptQueue() {
		try {
			return "0".equals(Files.readString(Path.of("/proc/sys/net/ipv4/tcp_abort_on_overflow")).trim());
		} catch (final IOException e) {
			return false;
		}
	}

	/** A silent port, from {@link #blackhole}. Closing it frees the port. */
	interface Blackhole extends AutoCloseable {

		/**
		 * Lets the port accept connects again, without a moment in which it is closed and a SYN would
		 * be reset: the connections that filled its accept queue are closed and taken off it, so a
		 * pending connect's next SYN retransmit is accepted.
		 *
		 * @return the port's listener, non-blocking, whose accept queue then holds only connects made
		 *     to the port after this
		 */
		ServerSocketChannel admit() throws IOException;
	}

	/**
	 * Stops listener {@code index} and leaves its port silent: a listening socket whose accept queue
	 * is full, so the kernel drops each new SYN and a connect waits for its timeout. Closing the
	 * result frees the port.
	 */
	Blackhole blackhole(final int index) throws IOException, InterruptedException {
		final var address = servers.get(index).getAddress();
		servers.get(index).stop(0);
		final var listener = ServerSocketChannel.open();
		final List<SocketChannel> queued = new ArrayList<>();
		final Blackhole silence = new Blackhole() {
			@Override
			public ServerSocketChannel admit() throws IOException {
				for (final var channel : queued) {
					channel.close();
				}
				queued.clear();
				listener.configureBlocking(false);
				for (var filler = listener.accept(); filler != null; filler = listener.accept()) {
					filler.close();
				}
				return listener;
			}

			@Override
			public void close() throws IOException {
				for (final var channel : queued) {
					channel.close();
				}
				listener.close();
			}
		};
		try {
			listener.setOption(StandardSocketOptions.SO_REUSEADDR, true);
			final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while (true) {
				try {
					// A backlog of 1 queues two connections; the kernel drops the SYNs of any more.
					listener.bind(address, 1);
					break;
				} catch (final BindException e) {
					// The stopped server closes its socket on its own thread.
					if (System.nanoTime() > deadline) {
						throw e;
					}
					Thread.sleep(10);
				}
			}
			while (queued.size() < 8) {
				final var channel = SocketChannel.open();
				queued.add(channel);
				channel.configureBlocking(false);
				if (!channel.connect(address) && !finishesWithin(channel, 200)) {
					return silence;
				}
			}
			throw new IOException("the accept queue of " + address + " never filled");
		} catch (final IOException | InterruptedException | RuntimeException e) {
			try {
				silence.close();
			} catch (final Exception closing) {
				e.addSuppressed(closing);
			}
			throw e;
		}
	}

	private static boolean finishesWithin(final SocketChannel channel, final long millis)
					throws IOException, InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
		while (System.nanoTime() < deadline) {
			if (channel.finishConnect()) {
				return true;
			}
			Thread.sleep(5);
		}
		return false;
	}

	List<Request> requests() {
		return List.copyOf(requests);
	}

	List<String> initiationDigests() {
		return List.copyOf(initiationDigests);
	}

	/** The requests on object keys; the bucket check and listings are on the bucket itself. */
	List<Request> objectRequests() {
		return requests.stream().filter(Request::isObjectRequest).toList();
	}

	/** The stored object itself, not a copy, so a test can corrupt it in place. */
	byte[] object(final String path) {
		return objects.get(path);
	}

	/** The multipart uploads started and neither completed nor aborted. */
	int openUploads() {
		return uploads.size();
	}

	/** The most multipart uploads open at once. */
	int peakOpenUploads() {
		return peakOpenUploads.get();
	}

	/** The tagging document last written to {@code path}. */
	String tags(final String path) {
		return tags.get(path);
	}

	/**
	 * From now on, every object request waits after it is recorded until {@link #release()}. Bucket
	 * requests, the first-use check among them, are answered at once.
	 */
	void hold() {
		gate = new CountDownLatch(1);
	}

	/** Answers the held requests, and every later one at once. */
	void release() {
		final var held = gate;
		gate = null;
		if (held != null) {
			held.countDown();
		}
	}

	/** The most requests from {@code source} the stub had not yet started answering. */
	int peakConcurrency(final String source) {
		final var peak = peaks.get(source);
		return peak == null ? 0 : peak.get();
	}

	@Override
	public void close() {
		closed.countDown();
		release();
		servers.forEach(server -> server.stop(0));
		serverThreads.shutdownNow();
	}

	private Runnable countUntilReply(final String source) {
		final var counting = new AtomicBoolean(true);
		final Runnable stop = () -> {
			if (counting.compareAndSet(true, false)) {
				active.get(source).decrementAndGet();
			}
		};
		REPLY_STARTED.set(stop);
		return stop;
	}

	private void lingerAfterReply() {
		if (lingerAfterReplyMillis > 0) {
			try {
				TimeUnit.MILLISECONDS.sleep(lingerAfterReplyMillis);
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
	}

	private static void sendReply(final HttpExchange exchange, final int status, final long length) throws IOException {
		final var stop = REPLY_STARTED.get();
		if (stop != null) {
			stop.run();
		}
		exchange.sendResponseHeaders(status, length);
	}

	private static void dropExchange(final HttpExchange exchange) {
		final var stop = REPLY_STARTED.get();
		if (stop != null) {
			stop.run();
		}
		exchange.close();
	}

	private void handle(final int listener, final HttpExchange exchange) throws IOException {
		try (exchange) {
			final var body = exchange.getRequestBody().readAllBytes();
			final var uri = exchange.getRequestURI();
			final var remote = exchange.getRemoteAddress();
			final var source = remote.getAddress().getHostAddress();
			final var request = new Request(listener, exchange.getRequestMethod(), uri.getRawPath(), uri.getRawQuery(),
							exchange.getRequestHeaders().getFirst("Host"), source, remote.getPort(),
							exchange.getRequestHeaders().getFirst("Range"));
			final var concurrent = active.computeIfAbsent(source, unused -> new AtomicInteger()).incrementAndGet();
			peaks.computeIfAbsent(source, unused -> new AtomicInteger()).accumulateAndGet(concurrent, Math::max);
			final var stopCounting = countUntilReply(source);
			try {
				requests.add(request);
				if ("POST".equals(request.method()) && request.query() != null && request.query().contains("uploads")) {
					final var digest = exchange.getRequestHeaders().getFirst("x-amz-meta-spt-integrity-digest");
					if (digest != null) {
						initiationDigests.add(digest);
					}
				}
				final var objectRequest = request.isObjectRequest() ? objectRequestCount.incrementAndGet() : 0;
				if (objectRequest > 0 && dropOnListener.test(listener)) {
					dropExchange(exchange);
					return;
				}
				if (objectRequest > 0 && dropObjectRequest.test(objectRequest)) {
					dropExchange(exchange);
					return;
				}
				if (objectRequest > 0 && (failObjectRequest.test(objectRequest) || (failParts && request.isPart())
								|| failRequest.test(request))) {
					final var error = failureBody.getBytes(StandardCharsets.UTF_8);
					sendReply(exchange, failureStatus, error.length);
					exchange.getResponseBody().write(error);
					return;
				}
				if (isAbort(request) && abortsUnanswered) {
					closed.await();
					return;
				}
				if (isAbort(request) && abortDelayMillis > 0) {
					Thread.sleep(abortDelayMillis);
				}
				final long delayMillis = objectRequest > 0 ? answerDelayMillis.applyAsLong(request) : 0;
				if (delayMillis > 0) {
					TimeUnit.MILLISECONDS.sleep(delayMillis);
				}
				final var held = gate;
				if (held != null && request.isObjectRequest() && holdOnListener.test(listener)
								&& !held.await(HOLD_SECONDS, TimeUnit.SECONDS)) {
					sendReply(exchange, 503, -1);
					return;
				}
				answer(request, body, exchange);
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
			} finally {
				lingerAfterReply();
				stopCounting.run();
				REPLY_STARTED.remove();
			}
		}
	}

	private void answer(final Request request, final byte[] body, final HttpExchange exchange) throws IOException {
		final var query = request.query() == null ? "" : request.query();
		final var path = request.path();
		switch (request.method()) {
		case "PUT" -> {
			if ("tagging".equals(query)) {
				tags.put(path, new String(body, StandardCharsets.UTF_8));
			} else if (query.contains("partNumber=")) {
				// A part sent after its upload was aborted finds no upload, as on S3.
				final var parts = uploads.get(param(query, "uploadId"));
				if (parts == null) {
					sendReply(exchange, 404, -1);
					return;
				}
				parts.put(Integer.parseInt(param(query, "partNumber")), body);
				final var eTag = partETag.apply(request);
				if (eTag != null) {
					exchange.getResponseHeaders().set("ETag", eTag);
				}
				final var reply = partReplyBody;
				if (reply == null) {
					sendReply(exchange, 200, -1);
				} else {
					respond(exchange, 200, reply);
				}
				return;
			} else if (exchange.getRequestHeaders().containsKey("x-amz-copy-source")) {
				if (failCopyWithErrorBody.test(request)) {
					respondInTwoChunks(exchange, copyErrorBody);
					return;
				}
				final var source = objects.get(exchange.getRequestHeaders().getFirst("x-amz-copy-source"));
				if (source == null) {
					respond(exchange, 404, "<Error><Code>NoSuchKey</Code></Error>");
					return;
				}
				objects.put(path, source);
				respond(exchange, 200, "<CopyObjectResult><ETag>\"copied\"</ETag></CopyObjectResult>");
				return;
			} else {
				objects.put(path, body);
			}
			exchange.getResponseHeaders().set("ETag", "\"etag-" + requests.size() + "\"");
			sendReply(exchange, 200, -1);
		}
		case "POST" -> {
			if ("delete".equals(query)) {
				respond(exchange, 200, deleteObjects(path, new String(body, StandardCharsets.UTF_8)));
			} else if (query.contains("uploads")) {
				final var uploadId = "upload-" + uploadIds.incrementAndGet();
				uploads.put(uploadId, new ConcurrentSkipListMap<>());
				peakOpenUploads.accumulateAndGet(uploads.size(), Math::max);
				final var sentId = initiationUploadId.apply(uploadId);
				if (sentId == null) {
					sendReply(exchange, 200, -1);
					return;
				}
				respond(exchange, 200, "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>k</Key><UploadId>"
								+ sentId + "</UploadId></InitiateMultipartUploadResult>");
			} else if (uploads.containsKey(param(query, "uploadId")) && failCompletionWithErrorBody.test(request)) {
				respondInTwoChunks(exchange, completionErrorBody);
			} else {
				final var parts = uploads.remove(param(query, "uploadId"));
				if (parts == null) {
					sendReply(exchange, 404, -1);
					return;
				}
				completionBodies.add(new String(body, StandardCharsets.UTF_8));
				final var whole = new ByteArrayOutputStream();
				parts.values().forEach(whole::writeBytes);
				objects.put(path, whole.toByteArray());
				respond(exchange, 200, "<CompleteMultipartUploadResult><ETag>\"done\"</ETag></CompleteMultipartUploadResult>");
			}
		}
		case "DELETE" -> {
			if (query.contains("uploadId=")) {
				uploads.remove(param(query, "uploadId"));
			} else {
				objects.remove(path);
			}
			sendReply(exchange, 204, -1);
		}
		case "HEAD" -> {
			final var object = objects.get(path);
			if (request.isObjectRequest() && object == null) {
				sendReply(exchange, 404, -1);
			} else {
				exchange.getResponseHeaders().set("Content-Length", String.valueOf(object == null ? 0 : object.length));
				sendReply(exchange, 200, -1);
			}
		}
		case "GET" -> {
			if (!request.isObjectRequest()) {
				respond(exchange, 200, listing(path));
				return;
			}
			final var object = objects.get(path);
			final var size = object == null ? absentObjectSize : object.length;
			if (request.range() != null) {
				final var bounds = request.range().substring("bytes=".length()).split("-", -1);
				final var first = Integer.parseInt(bounds[0]);
				final var last = Integer.parseInt(bounds[1]);
				exchange.getResponseHeaders().set("Content-Range", "bytes " + first + "-" + last + "/" + size);
				sendReply(exchange, 206, last - first + 1);
				exchange.getResponseBody().write(object == null ? new byte[last - first + 1] : Arrays.copyOfRange(object, first, last + 1));
				return;
			}
			final var content = object == null ? new byte[(int) size] : object;
			sendReply(exchange, 200, content.length == 0 ? -1 : content.length);
			exchange.getResponseBody().write(content);
		}
		default -> sendReply(exchange, 405, -1);
		}
	}

	/** Answers a multi-object delete: removes each listed key and reports it deleted. */
	private String deleteObjects(final String bucket, final String body) {
		final var xml = new StringBuilder("<DeleteResult>");
		final var keys = KEY.matcher(body);
		while (keys.find()) {
			objects.remove(bucket + "/" + keys.group(1));
			xml.append("<Deleted><Key>").append(keys.group(1)).append("</Key></Deleted>");
		}
		return xml.append("</DeleteResult>").toString();
	}

	private String listing(final String bucket) {
		final var xml = new StringBuilder("<ListBucketResult><IsTruncated>false</IsTruncated>");
		objects.forEach((path, content) -> {
			if (path.startsWith(bucket + "/")) {
				xml.append("<Contents><Key>").append(path.substring(bucket.length() + 1)).append("</Key><Size>")
								.append(content.length).append("</Size></Contents>");
			}
		});
		return xml.append("</ListBucketResult>").toString();
	}

	private static void respond(final HttpExchange exchange, final int status, final String xml) throws IOException {
		final var bytes = xml.getBytes(StandardCharsets.UTF_8);
		sendReply(exchange, status, bytes.length);
		exchange.getResponseBody().write(bytes);
	}

	/** A multipart upload's abort. */
	static boolean isAbort(final Request request) {
		return "DELETE".equals(request.method()) && request.query() != null && request.query().contains("uploadId=");
	}

	/** Answers 200 with a chunked body: its leading whitespace first, flushed, then the rest. */
	private static void respondInTwoChunks(final HttpExchange exchange, final String xml) throws IOException {
		final var trimmed = xml.stripLeading();
		final var whitespace = xml.substring(0, xml.length() - trimmed.length());
		sendReply(exchange, 200, 0);
		final var out = exchange.getResponseBody();
		if (!whitespace.isEmpty()) {
			out.write(whitespace.getBytes(StandardCharsets.UTF_8));
			out.flush();
			try {
				Thread.sleep(50);
			} catch (final InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
		out.write(trimmed.getBytes(StandardCharsets.UTF_8));
	}

	static String param(final String query, final String name) {
		for (final var pair : query.split("&", -1)) {
			if (pair.startsWith(name + "=")) {
				return pair.substring(name.length() + 1);
			}
		}
		throw new IllegalArgumentException("no " + name + " in " + query);
	}

	static int port(final String endpoint) {
		return Integer.parseInt(endpoint.substring(endpoint.lastIndexOf(':') + 1));
	}

	static int unusedPort() throws IOException {
		try (final var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
			return socket.getLocalPort();
		}
	}

	/** A stopped listener's port can accept briefly after the close; wait until it refuses. */
	static void awaitRefused(final String endpoint) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (System.nanoTime() < deadline) {
			try (final var socket = new Socket()) {
				socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port(endpoint)), 1_000);
			} catch (final ConnectException e) {
				return;
			} catch (final IOException e) {
				// retry
			}
			Thread.sleep(10);
		}
		fail(endpoint + " still accepts connections");
	}

	/**
	 * The most trials a failing NIC can take in {@code elapsedMillis}: each waits out an interval from
	 * the failure before it, 100 ms doubling to 5 s (NETWORK_INTERFACES.md).
	 */
	static int trialsWithin(final long elapsedMillis) {
		var trials = 0;
		var interval = 100L;
		for (var due = interval; due <= elapsedMillis; due += interval) {
			trials++;
			interval = Math.min(interval * 2, 5_000);
		}
		return trials;
	}

	static void waitFor(final BooleanSupplier condition, final String what) throws InterruptedException {
		waitFor(condition, what, 5);
	}

	/** As above, for up to {@code seconds}. */
	static void waitFor(final BooleanSupplier condition, final String what, final int seconds) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
		while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertTrue(condition.getAsBoolean(), what);
	}

	static List<String> nicIoThreads(final String nic) {
		return Thread.getAllStackTraces().keySet().stream()
						.filter(Thread::isAlive)
						.map(Thread::getName)
						.filter(name -> name.startsWith("ioWorker-" + nic))
						.toList();
	}

	static void awaitNoNicIoThreads() throws InterruptedException {
		waitFor(() -> NICS.stream().allMatch(nic -> nicIoThreads(nic).isEmpty()),
						"the NICs' event loops stopped: " + NICS.stream().flatMap(nic -> nicIoThreads(nic).stream()).toList());
	}

	/** The terminal rows {@code driver} gives once {@code stop} has closed it. */
	static NicPathRows stoppedRows(final NicPathCounting driver, final AutoCloseable stop) throws Exception {
		stop.close();
		final var rows = driver.nicPathRows();
		assertNotNull(rows, "a stopped NIC-set driver gives its rows");
		assertTrue(rows.complete(), "every update had stopped");
		return rows;
	}

	/** The sums over {@code rows}: attempts, succeeded, failed, interrupted, unresolved and bytes. */
	static List<Long> totals(final NicPathRows rows) {
		final var sums = new long[6];
		for (final var row : rows.rows()) {
			sums[0] += row.attempts();
			sums[1] += row.succeeded();
			sums[2] += row.failed();
			sums[3] += row.interrupted();
			sums[4] += row.unresolved();
			sums[5] += row.bytes();
		}
		return Arrays.stream(sums).boxed().toList();
	}

	/** The rows of kind {@code kind}. */
	static List<NicPathRows.Row> rowsOf(final NicPathRows rows, final NicPathRows.Kind kind) {
		return rows.rows().stream().filter(row -> row.kind() == kind).toList();
	}

	private static NicInventory.Nic nic(final int index) {
		return new NicInventory.Nic(NICS.get(index), NicInventory.Kind.PHYSICAL, null, true,
						List.of(Ipv4Prefix.parse(ADDRESSES.get(index) + "/8")), 25_000, 1_500, 0, "0000:01:00." + index, List.of(),
						null, null, null, List.of(), SYSCTLS);
	}

	private static NicInventory.Route route(final String nic) {
		return new NicInventory.Route(nic, Ipv4.parse("127.0.0.0"), Ipv4.mask(8), 0, false);
	}
}

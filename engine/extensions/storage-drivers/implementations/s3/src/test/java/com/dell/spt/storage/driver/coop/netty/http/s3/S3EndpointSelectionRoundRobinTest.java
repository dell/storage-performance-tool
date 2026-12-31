package com.dell.spt.storage.driver.coop.netty.http.s3;

import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.CREDENTIAL;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.HOSTNAME;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.ITEM_SIZE;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.RESULT_TIMEOUT_SECONDS;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.dataOp;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.dell.spt.base.data.SeedDataInput;
import com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.ClientHelloListener;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.github.akurilov.confuse.Config;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.LogManager;
import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.logging.Loggers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Real-driver round-robin selection against loopback listeners that record every request. */
@Timeout(60)
final class S3EndpointSelectionRoundRobinTest {

	private final List<HttpServer> servers = new ArrayList<>();
	private final ExecutorService serverThreads = Executors.newCachedThreadPool();
	private final List<Captured> requests = new CopyOnWriteArrayList<>();
	private final List<AutoCloseable> resources = new ArrayList<>();
	private volatile boolean failFirstPart;
	private volatile boolean failEveryFirstPart;
	private volatile boolean dropFirstPart;
	/** Answers a range starting at this byte with {@link #failedRangeStatus}, or drops it if that is 0. */
	private volatile long failedRangeStart = -1;
	private volatile int failedRangeStatus;
	private volatile int completeStatus = 200;

	private record Captured(int listener, String method, String path, String query, String host, int clientPort) {}

	@AfterEach
	void stop() throws Exception {
		for (var i = resources.size() - 1; i >= 0; i--) {
			resources.get(i).close();
		}
		servers.forEach(server -> server.stop(0));
		serverThreads.shutdownNow();
	}

	@Test
	void operationsRotateFromTheFirstEndpointAndRecordTheSelectedAddress() throws Exception {
		final var endpoints = listeners(3);
		final var run = driver(endpoints, null, 1);
		// The first operation's bucket check is a helper request; it takes the first turn.

		final List<String> selected = new ArrayList<>();
		for (var i = 0; i < 7; i++) {
			final var result = run.execute(dataOp(OpType.CREATE, "object-" + i));
			assertEquals(Operation.Status.SUCC, result.status());
			selected.add(result.nodeAddr());
		}

		final List<String> expected = new ArrayList<>();
		for (var turn = 1; turn <= 7; turn++) {
			expected.add(endpoints.get(turn % 3));
		}
		assertEquals(expected, selected);
		assertEquals(List.of(0, 1, 2, 0, 1, 2, 0, 1), listenerSequence());
		// Without a logical hostname, Host is the selected address as before.
		for (final var request : requests.subList(1, requests.size())) {
			assertEquals(endpoints.get(request.listener()), request.host());
		}

		// Counters reconcile with what the listeners received: the helper's own connection plus one
		// pooled connection per destination, reused for the remaining requests.
		final var counters = run.driver().counters().snapshot();
		for (var listener = 0; listener < 3; listener++) {
			final var index = listener;
			assertEquals(requests.stream().filter(r -> r.listener() == index).count(),
							counters.selections().get(endpoints.get(listener)));
		}
		assertEquals(4, counters.connectsNew());
		assertEquals(4, counters.connectsReused());
		assertEquals(0, counters.connectsFailed());
		assertEquals(0, counters.lookups());
	}

	@Test
	void requestKindsAndHelpersShareOneRotationWithTheLogicalHostname() throws Exception {
		final var endpoints = listeners(3);
		final var run = driver(endpoints, HOSTNAME, 1);

		assertEquals(Operation.Status.SUCC, run.execute(dataOp(OpType.CREATE, "kinds")).status());
		run.driver().requestNewPath("/other");
		assertEquals(Operation.Status.SUCC, run.execute(dataOp(OpType.READ, "kinds")).status());
		assertEquals(Operation.Status.SUCC, run.execute(dataOp(OpType.DELETE, "kinds")).status());

		assertEquals(List.of("HEAD", "PUT", "HEAD", "GET", "DELETE"), requests.stream().map(Captured::method).toList());
		assertEquals(List.of(0, 1, 2, 0, 1), listenerSequence());
		for (final var request : requests) {
			final var port = endpoints.get(request.listener()).split(":", -1)[1];
			if ("HEAD".equals(request.method())) {
				// Helpers sign before a connection exists, so their Host carries the first endpoint's port.
				assertEquals(HOSTNAME + ":" + endpoints.get(0).split(":", -1)[1], request.host());
			} else {
				assertEquals(HOSTNAME + ":" + port, request.host());
			}
		}
	}

	@Test
	void multipartUploadPhasesTakeSuccessiveTurns() throws Exception {
		final var endpoints = listeners(3);
		final var run = driver(endpoints, HOSTNAME, 1);
		final var item = new DataItemImpl("multipart", 7, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));
		final var result = awaitMultipart(run);

		assertEquals(Operation.Status.SUCC, result.status());
		final var phases = requests.stream()
						.map(r -> r.method() + (r.query() == null ? ""
										: r.query().contains("uploads") ? " init"
														: r.query().contains("partNumber") ? " part" : " complete"))
						.toList();
		assertEquals(List.of("HEAD", "POST init", "PUT part", "PUT part", "PUT part", "POST complete"), phases);
		assertEquals(List.of(0, 1, 2, 0, 1, 2), listenerSequence());
	}

	@Test
	void idleConnectionsAreReusedPerDestination() throws Exception {
		final var endpoints = listeners(3);
		final var run = driver(endpoints, null, 1);

		for (var i = 0; i < 9; i++) {
			assertEquals(Operation.Status.SUCC, run.execute(dataOp(OpType.CREATE, "reuse-" + i)).status());
		}

		for (var listener = 0; listener < 3; listener++) {
			final var index = listener;
			final var clientPorts = requests.stream().filter(r -> "PUT".equals(r.method()) && r.listener() == index)
							.map(Captured::clientPort).distinct().count();
			assertEquals(1, clientPorts, "listener " + listener + " saw more than one connection");
		}
		assertEquals(3, run.driver().connectionPool().openChannelCount());
	}

	@Test
	void refusedEndpointFailsItsTurnsWithoutSkipping() throws Exception {
		final var live = listeners(2);
		final var refused = "127.0.0.1:" + unusedPort();
		final var run = driver(List.of(live.get(0), refused, live.get(1)), null, 1);

		final List<Operation.Status> statuses = new ArrayList<>();
		for (var i = 0; i < 6; i++) {
			statuses.add(run.execute(dataOp(OpType.CREATE, "refused-" + i)).status());
		}

		final var ok = Operation.Status.SUCC;
		final var failed = Operation.Status.FAIL_IO;
		// Turns 1..6 select refused, live 1, live 0, refused, live 1, live 0.
		assertEquals(List.of(failed, ok, ok, failed, ok, ok), statuses);
		assertEquals(List.of(0, 1, 0, 1, 0), listenerSequence());
		assertEquals(0, run.driver().activeOpCount());
	}

	@Test
	void slowConnectDoesNotBlockRequestsToOtherDestinations() throws Exception {
		final var live = listeners(1);
		// TEST-NET-1 address: connects stall until the timeout, or fail at once when unroutable.
		final var blackhole = "192.0.2.1:9020";
		final var run = driver(List.of(live.get(0), blackhole), null, 4);

		final var started = System.nanoTime();
		for (var i = 0; i < 4; i++) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "blackhole-" + i)));
		}
		final List<Operation<?>> results = new ArrayList<>();
		long liveDoneMillis = 0;
		for (var i = 0; i < 4; i++) {
			final var result = run.results().await();
			results.add(result);
			if (result.status() == Operation.Status.SUCC) {
				liveDoneMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
			}
		}

		final var liveResults = results.stream().filter(r -> r.status() == Operation.Status.SUCC).toList();
		assertEquals(2, liveResults.size());
		assertTrue(liveResults.stream().allMatch(r -> live.get(0).equals(r.nodeAddr())));
		assertEquals(2, results.stream().filter(r -> r.status() == Operation.Status.FAIL_IO).count());
		// Both live requests finish before the stalled connects' 1 s timeout could release the dispatcher.
		assertTrue(liveDoneMillis < 800, "live requests took " + liveDoneMillis + " ms");
		assertEquals(3, requests.size());
		assertEquals(0, run.driver().activeOpCount());
	}

	@Test
	void closeReleasesEveryConnection() throws Exception {
		final var endpoints = listeners(2);
		final var run = driver(endpoints, null, 2);
		for (var i = 0; i < 4; i++) {
			assertEquals(Operation.Status.SUCC, run.execute(dataOp(OpType.CREATE, "close-" + i)).status());
		}
		final var pool = run.driver().connectionPool();
		assertEquals(2, pool.openChannelCount());

		run.driver().close();

		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (pool.openChannelCount() > 0 && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(0, pool.openChannelCount());
		assertEquals(0, pool.idleChannelCount());
	}

	@Test
	void tlsCarriesTheLogicalHostnameAsSniForJdkProviders() throws Exception {
		for (final var pqcMode : List.of("off", "prefer")) {
			try (final var hello = new ClientHelloListener()) {
				final var run = driver(List.of("127.0.0.1:" + hello.port()), HOSTNAME, 1, config -> {
					config.val("storage-net-ssl-enabled", true);
					config.val("storage-net-ssl-protocols", List.of("TLSv1.3", "TLSv1.2"));
					config.val("storage-net-ssl-provider", "JDK");
					config.val("storage-net-ssl-pqcMode", pqcMode);
					config.val("storage-net-ssl-jsseProvider", "BCJSSE");
				});

				final var result = run.execute(dataOp(OpType.CREATE, "tls-" + pqcMode));

				assertTrue(result.status() != Operation.Status.SUCC);
				assertEquals(HOSTNAME, hello.serverName(), "pqcMode " + pqcMode);
			}
		}
	}

	@Test
	void tlsWithoutLogicalHostnameSendsNoSni() throws Exception {
		try (final var hello = new ClientHelloListener()) {
			final var run = driver(List.of("127.0.0.1:" + hello.port()), null, 1, config -> {
				config.val("storage-net-ssl-enabled", true);
				config.val("storage-net-ssl-protocols", List.of("TLSv1.3", "TLSv1.2"));
				config.val("storage-net-ssl-provider", "JDK");
				config.val("storage-net-ssl-pqcMode", "off");
			});

			run.execute(dataOp(OpType.CREATE, "tls-no-sni"));

			assertTrue(hello.helloReceived());
			assertNull(hello.serverName());
		}
	}

	@Test
	void compositeReadRangeRequestsTakeTurnsWithoutSyntheticPasses() throws Exception {
		final var endpoints = listeners(3);
		final var run = driver(endpoints, null, 1);
		final var item = new DataItemImpl("ranged", 9, 3L * ITEM_SIZE);
		final var read = new CompositeDataOperationImpl<DataItem>(
						0, OpType.READ, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(read));
		awaitRequests(4);
		final var result = awaitComposite(run);

		assertEquals(Operation.Status.SUCC, result.status());
		assertEquals(List.of("HEAD", "GET", "GET", "GET"), requests.stream().map(Captured::method).toList());
		assertEquals(List.of(0, 1, 2, 0), listenerSequence());
	}

	@Test
	void aCompositeReadWhoseLastRangeLosesEveryConnectionFails() throws Exception {
		assertEquals(Operation.Status.FAIL_IO, compositeReadWithAFailedRange(2 * ITEM_SIZE, 0).status());
	}

	@Test
	void aCompositeReadWhoseFirstRangeLosesEveryConnectionFails() throws Exception {
		assertEquals(Operation.Status.FAIL_IO, compositeReadWithAFailedRange(0, 0).status());
	}

	@Test
	void aCompositeReadWhoseRangeAlwaysGetsAnErrorFails() throws Exception {
		assertEquals(Operation.Status.RESP_FAIL_SVC, compositeReadWithAFailedRange(2 * ITEM_SIZE, 500).status());
	}

	/** Other ranges are in flight when one runs out of retries: they finish, and then the read fails, once. */
	@Test
	void aCompositeReadFailsOnceItsOtherRangesEnd() throws Exception {
		failedRangeStart = 0;
		final var run = driver(listeners(3), null, 4);
		final var item = new DataItemImpl("ranged", 9, 12L * ITEM_SIZE);
		assertTrue(run.driver().put(new CompositeDataOperationImpl<DataItem>(
						0, OpType.READ, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE)));

		assertEquals(Operation.Status.FAIL_IO, awaitComposite(run).status());
		assertEquals(15, requests.stream().filter(r -> "GET".equals(r.method())).count(), "four tries of one range, and the other 11");
		assertEquals(0, run.driver().activeOpCount());
	}

	private Operation<?> compositeReadWithAFailedRange(final long start, final int status) throws Exception {
		failedRangeStart = start;
		failedRangeStatus = status;
		final var run = driver(listeners(3), null, 1);
		final var item = new DataItemImpl("ranged", 9, 3L * ITEM_SIZE);
		assertTrue(run.driver().put(new CompositeDataOperationImpl<DataItem>(
						0, OpType.READ, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE)));
		return awaitComposite(run);
	}

	@Test
	void retriedPartTakesALaterTurn() throws Exception {
		failFirstPart = true;
		final var endpoints = listeners(3);
		final var run = driver(endpoints, null, 1);
		final var item = new DataItemImpl("retried", 7, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));
		final var result = awaitMultipart(run);

		assertEquals(Operation.Status.SUCC, result.status());
		final var parts = requests.stream().filter(r -> r.query() != null && r.query().contains("partNumber="))
						.map(r -> r.query().replaceAll(".*partNumber=(\\d+).*", "$1")).toList();
		// Parts are released one at a time here, so the retry precedes parts 2 and 3.
		assertEquals(List.of("1", "1", "2", "3"), parts);
		// HEAD, INIT, part 1 (fails), part 1 retry on the next turn, part 2, part 3, complete.
		assertEquals(List.of(0, 1, 2, 0, 1, 2, 0), listenerSequence());
	}

	/**
	 * A part loses its connection before any response and its retry succeeds. Nothing had settled it when
	 * the retry undid the settlement, so the upload's count never reached zero: every part arrived, but no
	 * completion or abort was sent, nothing was active and the step never counted the upload.
	 */
	@Test
	void aPartDroppedBeforeAnyResponseStillCompletesItsUpload() throws Exception {
		dropFirstPart = true;
		final var run = driver(listeners(3), null, 1);
		final var item = new DataItemImpl("dropped", 7, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));
		final var result = awaitMultipart(run);

		assertEquals(Operation.Status.SUCC, result.status());
		final var parts = requests.stream().filter(r -> r.query() != null && r.query().contains("partNumber="))
						.map(r -> r.query().replaceAll(".*partNumber=(\\d+).*", "$1")).toList();
		assertEquals(List.of("1", "1", "2", "3"), parts);
	}

	@Test
	void abortAfterFailedCompletionFollowsTheRotation() throws Exception {
		completeStatus = 500;
		final var endpoints = listeners(3);
		final var run = driver(endpoints, HOSTNAME, 1);
		final var item = new DataItemImpl("aborted", 5, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));
		awaitRequests(7);

		final var abort = requests.get(6);
		assertEquals("DELETE", abort.method());
		assertTrue(abort.query().contains("uploadId=upload-1"), abort.query());
		// HEAD, INIT, three parts, failed complete, abort on the next turn.
		assertEquals(List.of(0, 1, 2, 0, 1, 2, 0), listenerSequence());
		assertEquals(HOSTNAME + ":" + endpoints.get(0).split(":", -1)[1], abort.host());
	}

	/**
	 * A completion that never connects sent nothing, so its upload is still open: it is aborted all the
	 * same, once, and recorded aborted.
	 */
	@Test
	void aCompletionThatCannotConnectStillAbortsItsUpload() throws Exception {
		final var endpoints = new ArrayList<>(listeners(5));
		endpoints.add("127.0.0.1:" + unusedPort());
		final var run = driver(endpoints, null, 1, S3EndpointSelectionRoundRobinTest::metadataMode);
		// A key of its own: the lifecycle file keeps the records of earlier runs in this directory.
		final var key = "unsent-" + System.nanoTime();
		final var item = new DataItemImpl(key, 5, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));
		awaitRequests(6);

		final var abort = requests.get(5);
		assertEquals("DELETE", abort.method());
		assertTrue(abort.query().contains("uploadId=upload-1"), abort.query());
		// HEAD, INIT, three parts; the completion's turn is the refused endpoint; the abort takes the next.
		assertEquals(List.of(0, 1, 2, 3, 4, 0), listenerSequence());
		assertEquals(Operation.Status.FAIL_IO, awaitComposite(run).status());
		final var records = awaitLifecycle(key);
		assertEquals(1, records.size(), records::toString);
		assertTrue(records.get(0).contains("failed_aborted"), records::toString);
		assertNoMoreRequests(6);
	}

	/**
	 * A part runs out of retries and its upload's abort never connects: nothing was sent, so the upload
	 * stays open and is recorded orphaned, and the operation ends with the part's failure, as after an
	 * answered abort.
	 */
	@Test
	void anAbortThatCannotConnectRecordsItsUploadOrphaned() throws Exception {
		failEveryFirstPart = true;
		final var endpoints = new ArrayList<>(listeners(6));
		endpoints.add("127.0.0.1:" + unusedPort());
		final var run = driver(endpoints, null, 1, S3EndpointSelectionRoundRobinTest::metadataMode);
		final var key = "unaborted-" + System.nanoTime();
		final var item = new DataItemImpl(key, 5, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));
		final var records = awaitLifecycle(key);

		assertEquals(1, records.size(), records::toString);
		assertTrue(records.get(0).contains("failed_orphaned"), records::toString);
		assertTrue(records.get(0).contains("abort failed: FAIL_IO"), records::toString);
		// HEAD, INIT, part 1 and its three retries; the abort's turn is the refused endpoint.
		assertEquals(List.of(0, 1, 2, 3, 4, 5), listenerSequence());
		// The part's 500.
		assertEquals(Operation.Status.RESP_FAIL_SVC, awaitFailedUpload(run, key).status());
		assertNoMoreRequests(6);
		awaitNoActiveOperation(run);
	}

	/** An initiate that never connects has no upload to abort, so nothing more is sent. */
	@Test
	void anInitiateThatCannotConnectSendsNothingMore() throws Exception {
		final var endpoints = new ArrayList<>(listeners(1));
		endpoints.add("127.0.0.1:" + unusedPort());
		final var run = driver(endpoints, null, 1, S3EndpointSelectionRoundRobinTest::metadataMode);
		final var key = "uninitiated-" + System.nanoTime();
		final var item = new DataItemImpl(key, 5, 3L * ITEM_SIZE);
		final var upload = new CompositeDataOperationImpl<DataItem>(
						0, OpType.CREATE, item, null, "/bucket", CREDENTIAL, null, 0, ITEM_SIZE);

		assertTrue(run.driver().put(upload));

		// The HEAD took the live endpoint; the initiate's turn is the refused one.
		assertEquals(Operation.Status.FAIL_IO, run.results().await().status());
		assertEquals("HEAD", requests.get(0).method());
		assertNoMoreRequests(1);
		awaitNoActiveOperation(run);
		// No upload began, so there is no lifecycle record to write.
		assertEquals(List.of(), lifecycle(key));
	}

	@Test
	void everyDriverInstanceStartsAtTheFirstEndpoint() throws Exception {
		final var endpoints = listeners(3);
		final var first = driver(endpoints, null, 1);
		final var second = driver(endpoints, null, 1);

		assertEquals(Operation.Status.SUCC, first.execute(dataOp(OpType.CREATE, "first")).status());
		assertEquals(Operation.Status.SUCC, second.execute(dataOp(OpType.CREATE, "second")).status());

		assertEquals(List.of(0, 1, 0, 1), listenerSequence());
	}

	@Test
	void stopDuringPendingConnectFailsTheOperationOnceAndClosesConnections() throws Exception {
		final var live = listeners(1);
		final var run = driver(List.of(live.get(0), "192.0.2.1:9020"), null, 1);
		// The bucket check takes the live turn; the operation's connect to the blackhole stays pending.
		assertTrue(run.driver().put(dataOp(OpType.CREATE, "pending")));
		Thread.sleep(100);
		final var pool = run.driver().connectionPool();

		run.driver().close();

		// Like an in-flight request interrupted during shutdown, the pending setup fails once.
		final var result = run.results().poll(1_500);
		assertNotNull(result);
		assertEquals(Operation.Status.FAIL_IO, result.status());
		assertNull(run.results().poll(500));
		assertEquals(0, pool.openChannelCount());
		assertEquals(0, pool.pendingAcquisitionCount());
		assertEquals(0, run.driver().activeOpCount());
		assertEquals(List.of(0), listenerSequence());
	}

	// ---------- fixtures ----------

	private interface ConfigTweak {
		void apply(Config config);
	}

	@Test
	void onlyAStartedDriverLogsItsConfigurationAndSummary() throws Exception {
		final var endpoints = listeners(2);
		final List<String> messages = new CopyOnWriteArrayList<>();
		final var capture = new AbstractAppender("endpoint-selection-capture", null, null, true, Property.EMPTY_ARRAY) {
			@Override
			public void append(final LogEvent event) {
				final var message = event.getMessage().getFormattedMessage();
				if (message.contains("endpoint selection")) {
					messages.add(message);
				}
			}
		};
		capture.start();
		final var logger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(Loggers.MSG.getName());
		logger.addAppender(capture);
		try {
			final Config config = S3StorageDriverTest.baseConfig(false, 4, false, null, "127.0.0.1");
			config.val("storage-net-node-addrs", endpoints);
			config.val("storage-net-endpoint-selection", "round-robin");
			config.val("storage-net-endpoint-connect-timeoutMilliSec", 1_000);
			try (final var unstarted = new S3StorageDriverExtension<>().create(
							"never-started", new SeedDataInput(1, ITEM_SIZE, 1, true), config.configVal("storage"), false, 16)) {
				assertInstanceOf(S3EndpointSelectionDriver.class, unstarted);
			}
			final var run = driver(endpoints, null, 1);
			run.execute(dataOp(OpType.CREATE, "logged"));
			run.driver().close();

			final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while (messages.size() < 2 && System.nanoTime() < deadline) {
				Thread.sleep(10);
			}
			Thread.sleep(100);
			assertEquals(2, messages.size(), messages::toString);
			assertTrue(messages.get(0).startsWith("round-robin-test: endpoint selection round-robin over 2"), messages::toString);
			assertTrue(messages.get(1).startsWith("round-robin-test: endpoint selection round-robin summary"), messages::toString);
			assertTrue(messages.stream().noneMatch(message -> message.startsWith("never-started")), messages::toString);
		} finally {
			logger.removeAppender(capture);
			capture.stop();
		}
	}

	private record Run(S3EndpointSelectionDriver<DataItem, Operation<DataItem>> driver,
					EndpointSelectionTestSupport.Results results) {
		Operation<?> execute(final Operation<DataItem> op) throws Exception {
			assertTrue(driver.put(op));
			return results.await();
		}

	}

	private Run driver(final List<String> endpoints, final String hostname, final int concurrency) throws Exception {
		return driver(endpoints, hostname, concurrency, config -> {});
	}

	@SuppressWarnings({"rawtypes", "unchecked"
	})
	private Run driver(final List<String> endpoints, final String hostname, final int concurrency,
					final ConfigTweak tweak) throws Exception {
		final Config config = S3StorageDriverTest.baseConfig(false, 4, false, null, "127.0.0.1");
		config.val("storage-driver-limit-concurrency", concurrency);
		config.val("storage-net-timeoutMilliSec", 5_000);
		config.val("storage-net-node-addrs", endpoints);
		config.val("storage-net-endpoint-selection", "round-robin");
		config.val("storage-net-endpoint-connect-timeoutMilliSec", 1_000);
		if (hostname != null) {
			config.val("storage-net-endpoint-hostname", hostname);
		}
		tweak.apply(config);
		final var created = new S3StorageDriverExtension().create(
						"round-robin-test", new SeedDataInput(1, ITEM_SIZE, 1, true), config.configVal("storage"), false, 16);
		final var driver = assertInstanceOf(S3EndpointSelectionDriver.class, created);
		resources.add(driver);
		final var results = new EndpointSelectionTestSupport.Results();
		driver.operationResultOutput(results);
		driver.start();
		return new Run(driver, results);
	}

	private List<String> listeners(final int count) throws IOException {
		final List<String> endpoints = new ArrayList<>();
		for (var i = 0; i < count; i++) {
			final var index = i;
			final var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
			server.createContext("/", exchange -> handle(index, exchange));
			server.setExecutor(serverThreads);
			server.start();
			servers.add(server);
			endpoints.add("127.0.0.1:" + server.getAddress().getPort());
		}
		return endpoints;
	}

	private void handle(final int listener, final HttpExchange exchange) throws IOException {
		try (exchange) {
			exchange.getRequestBody().readAllBytes();
			final var uri = exchange.getRequestURI();
			final var method = exchange.getRequestMethod();
			final var query = uri.getRawQuery();
			requests.add(new Captured(listener, method, uri.getRawPath(), query,
							exchange.getRequestHeaders().getFirst("Host"), exchange.getRemoteAddress().getPort()));
			byte[] body = new byte[0];
			final var range = exchange.getRequestHeaders().getFirst("Range");
			if ("GET".equals(method) && range != null && range.startsWith("bytes=" + failedRangeStart + "-")) {
				if (failedRangeStatus != 0) {
					exchange.sendResponseHeaders(failedRangeStatus, -1);
				}
				return;
			}
			if ("PUT".equals(method) && query != null && query.contains("partNumber=1&") && dropFirstPart) {
				// Closing the exchange unanswered closes the connection.
				dropFirstPart = false;
				return;
			}
			if ("PUT".equals(method) && query != null && query.contains("partNumber=1&") && failFirstPart) {
				failFirstPart = false;
				exchange.sendResponseHeaders(500, -1);
				return;
			}
			if ("PUT".equals(method) && query != null && query.contains("partNumber=1&") && failEveryFirstPart) {
				exchange.sendResponseHeaders(500, -1);
				return;
			}
			if ("POST".equals(method) && query != null && !query.contains("uploads") && completeStatus != 200) {
				exchange.sendResponseHeaders(completeStatus, -1);
				return;
			}
			if ("GET".equals(method) && range != null) {
				final var bounds = range.substring("bytes=".length()).split("-", -1);
				final var first = Long.parseLong(bounds[0]);
				final var last = Long.parseLong(bounds[1]);
				exchange.getResponseHeaders().set("Content-Range", "bytes " + first + "-" + last + "/" + 3 * ITEM_SIZE);
				exchange.sendResponseHeaders(206, last - first + 1);
				exchange.getResponseBody().write(new byte[(int) (last - first + 1)]);
				return;
			}
			if ("POST".equals(method) && query != null && query.contains("uploads")) {
				body = ("<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>k</Key>"
								+ "<UploadId>upload-1</UploadId></InitiateMultipartUploadResult>").getBytes(StandardCharsets.UTF_8);
			} else if ("POST".equals(method)) {
				body = "<CompleteMultipartUploadResult><ETag>\"done\"</ETag></CompleteMultipartUploadResult>"
								.getBytes(StandardCharsets.UTF_8);
			} else if ("GET".equals(method)) {
				body = new byte[ITEM_SIZE];
			}
			if ("PUT".equals(method)) {
				exchange.getResponseHeaders().set("ETag", "\"etag-" + requests.size() + "\"");
			}
			final var status = "DELETE".equals(method) ? 204 : 200;
			exchange.sendResponseHeaders(status, "HEAD".equals(method) || body.length == 0 ? -1 : body.length);
			if (body.length > 0 && !"HEAD".equals(method)) {
				exchange.getResponseBody().write(body);
			}
		}
	}

	/**
	 * Composite operations publish intermediate snapshots; the finished operation is the last composite
	 * result, once nothing is in flight. It need not be the last result: a part that ended on another
	 * event loop can still be published after it.
	 */
	private Operation<?> awaitComposite(final Run run) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		CompositeDataOperationImpl<?> last = null;
		while (System.nanoTime() < deadline) {
			final var result = run.results().poll();
			if (result instanceof CompositeDataOperationImpl<?> composite) {
				last = composite;
			} else if (result == null && last != null && last.allSubOperationsDone() && run.driver().activeOpCount() == 0) {
				return last;
			}
		}
		throw new AssertionError("composite operation did not finish: " + requests);
	}

	private void awaitRequests(final int count) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		while (requests.size() < count && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(count, requests.size(), () -> "requests: " + requests);
	}

	private Operation<?> awaitMultipart(final Run run) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		while (System.nanoTime() < deadline) {
			final var result = run.results().poll();
			final var completed = requests.stream()
							.anyMatch(r -> "POST".equals(r.method()) && r.query() != null && !r.query().contains("uploads"));
			if (result != null && completed) {
				return result;
			}
		}
		throw new AssertionError("multipart upload did not finish: " + requests);
	}

	/** Nothing more arrives after the {@code count} requests already recorded. */
	private void assertNoMoreRequests(final int count) throws InterruptedException {
		Thread.sleep(500);
		assertEquals(count, requests.size(), () -> "requests: " + requests);
	}

	private static void awaitNoActiveOperation(final Run run) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		while (run.driver().activeOpCount() != 0 && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(0, run.driver().activeOpCount());
	}

	private static void metadataMode(final Config config) {
		// Metadata mode writes the multipart lifecycle records.
		config.val("storage-integrity-mode", "metadata");
	}

	/** The multipart lifecycle records of {@code key}'s upload, once there is one. */
	private static List<String> awaitLifecycle(final String key) throws IOException, InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		List<String> records = List.of();
		while (records.isEmpty() && System.nanoTime() < deadline) {
			Thread.sleep(10);
			records = lifecycle(key);
		}
		return records;
	}

	/** The multipart lifecycle records of {@code key}'s upload so far. */
	private static List<String> lifecycle(final String key) throws IOException {
		final var file = Path.of(FileManager.INSTANCE.logFileName(Loggers.MULTIPART_LIFECYCLE.getName(), "round-robin-test"));
		try {
			return Files.exists(file)
							? Files.readAllLines(file).stream().filter(line -> line.contains("," + key + ",")).toList()
							: List.of();
		} catch (final IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/** The first failed result of {@code key}'s upload (its name carries the path): its initiate succeeded, so this is its end. */
	private static Operation<?> awaitFailedUpload(final Run run, final String key) throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		while (System.nanoTime() < deadline) {
			final var result = run.results().poll();
			if (result instanceof CompositeDataOperationImpl<?> && result.item().name().endsWith("/" + key)
							&& result.status() != Operation.Status.SUCC) {
				return result;
			}
		}
		throw new AssertionError("the upload of " + key + " did not fail");
	}

	private List<Integer> listenerSequence() {
		return requests.stream().map(Captured::listener).toList();
	}

	private static int unusedPort() throws IOException {
		try (final var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
			return socket.getLocalPort();
		}
	}
}

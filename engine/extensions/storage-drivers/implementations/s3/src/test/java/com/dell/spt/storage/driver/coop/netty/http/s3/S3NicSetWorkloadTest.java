package com.dell.spt.storage.driver.coop.netty.http.s3;

import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.CREDENTIAL;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.ITEM_SIZE;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.RESULT_TIMEOUT_SECONDS;
import static com.dell.spt.storage.driver.coop.netty.http.s3.EndpointSelectionTestSupport.dataOp;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.KERNEL_SOURCE;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.address;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.awaitRefused;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.awaitNoNicIoThreads;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.nics;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.port;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.rowsOf;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.stoppedRows;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.storage;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.totals;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.trialsWithin;
import static com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.concurrent.ServiceTaskExecutor;
import com.dell.spt.base.config.BundledDefaultsProvider;
import com.dell.spt.base.config.ConfigUtil;
import com.dell.spt.base.control.run.RunImpl;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.ItemFactory;
import com.dell.spt.base.item.ItemType;
import com.dell.spt.base.item.PathItemImpl;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperationImpl;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.item.op.data.range.RangeReadPolicy;
import com.dell.spt.base.item.op.deletion.DeleteRequest;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperation;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperationImpl;
import com.dell.spt.base.item.op.deletion.DeleteTarget;
import com.dell.spt.base.item.op.list.ListOperation;
import com.dell.spt.base.item.op.list.ListOperationImpl;
import com.dell.spt.base.load.lifecycle.OperationLifecycleState;
import com.dell.spt.base.load.step.ScenarioUtil;
import com.dell.spt.base.load.step.file.FileManager;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManagerImpl;
import com.dell.spt.base.metrics.context.DistributedMetricsContext;
import com.dell.spt.base.metrics.context.MetricsContext;
import com.dell.spt.base.nic.EventLoopsArtifact;
import com.dell.spt.base.nic.NicPathRows;
import com.dell.spt.base.nic.NicPathsArtifact;
import com.dell.spt.storage.driver.coop.netty.EventLoopDefaults;
import com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.RangeRun;
import com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.Request;
import com.dell.spt.storage.driver.coop.netty.http.s3.NicSetLoopback.Run;
import com.dell.spt.storage.driver.coop.netty.nic.NicSetConnectionPool;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.akurilov.commons.concurrent.ThreadUtil;
import com.github.akurilov.confuse.Config;
import io.netty.channel.epoll.Epoll;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

/**
 * Workload canaries of the NIC-set route (item 19, K2): each workload that ticket 03's matrix
 * carries on {@code s3} succeeds through the real drivers on {@link NicSetLoopback}'s loopback
 * NICs. Each test checks the payloads, that every attempt used a Path of its NIC (the endpoint
 * paired with it, from its NIC's address, with the configured endpoint as Host) and that the
 * connections are back in their pools at the end. Control requests keep the kernel route.
 */
@Timeout(60)
final class S3NicSetWorkloadTest {

	private static final Operation.Status SUCC = Operation.Status.SUCC;
	private static final long OBJECT_SIZE = 10;
	private static final ObjectMapper MAPPER = new ObjectMapper();

	private final NicSetLoopback stub = new NicSetLoopback();
	private final List<AutoCloseable> resources = new ArrayList<>();

	@BeforeEach
	void requireEpoll() {
		assumeTrue(Epoll.isAvailable(), "a NIC set needs the epoll transport");
	}

	@AfterEach
	void stop() throws Exception {
		for (var i = resources.size() - 1; i >= 0; i--) {
			resources.get(i).close();
		}
		stub.close();
		awaitNoNicIoThreads();
	}

	@Test
	void getsAndPutsSpreadByShareAndReuseEachPathsConnections() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 4, false);

		final var puts = execute(run, ops(OpType.CREATE, "obj-", 16));
		final var gets = execute(run, ops(OpType.READ, "obj-", 16));

		puts.forEach(result -> assertEquals(SUCC, result.status(), result::toString));
		for (final var result : gets) {
			assertEquals(SUCC, result.status(), result::toString);
			assertEquals(ITEM_SIZE, ((DataOperation<?>) result).countBytesDone());
		}
		IntStream.range(0, 16).forEach(i -> assertEquals(ITEM_SIZE, stub.object("/bucket/obj-" + i).length));
		final var requests = stub.objectRequests();
		assertEquals(32, requests.size(), () -> "requests: " + requests);
		assertOnPaths(run.pool(), endpoints, requests);
		for (final var nic : nics(2)) {
			final var source = address(nic);
			assertTrue(count(requests, source, "PUT") > 0 && count(requests, source, "GET") > 0, () -> nic + " carried both");
			assertTrue(stub.peakConcurrency(source) <= 2, () -> nic + " stayed within its share: " + stub.peakConcurrency(source));
			final var connections = connections(requests, source);
			assertTrue(connections.size() <= 2, () -> nic + " reused its share of connections: " + connections);
		}
		assertReleased(run);

		// Each attempt counted once, on the Path that carried it, with the plan's columns.
		final var rows = stoppedRows(run.driver(), run.driver());
		assertEquals(List.of(32L, 32L, 0L, 0L, 0L, 32L * ITEM_SIZE), totals(rows), rows::toString);
		for (final var row : rowsOf(rows, NicPathRows.Kind.PATH)) {
			final var nic = row.nic();
			final var endpoint = row.endpoint();
			assertEquals(address(nic.iface()), nic.ipv4());
			assertEquals(0, nic.numaNode());
			assertEquals("2", nic.permitShare(), "P/N of the concurrency limit");
			assertEquals(port(endpoint.endpoint()), endpoint.port());
			assertEquals(requests.stream().filter(request -> request.source().equals(nic.ipv4())
							&& request.host().equals(endpoint.endpoint())).count(), row.attempts(), row::toString);
		}
		assertEquals(2, rowsOf(rows, NicPathRows.Kind.NIC).size());
		assertEquals(1, rowsOf(rows, NicPathRows.Kind.NONE).size());
		for (final var row : rows.rows()) {
			if (row.kind() != NicPathRows.Kind.PATH) {
				assertEquals(0, row.attempts(), row::toString);
			}
		}
	}

	@Test
	void integrityVerifiedGetsPassOnEveryPathAndACorruptedObjectFails() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 2, true);

		execute(run, ops(OpType.CREATE, "verified-", 4)).forEach(result -> assertEquals(SUCC, result.status()));
		execute(run, ops(OpType.READ, "verified-", 4)).forEach(result -> assertEquals(SUCC, result.status(), result::toString));

		final var gets = stub.objectRequests().stream().filter(request -> "GET".equals(request.method())).toList();
		assertEquals(Set.of(0, 1), gets.stream().map(Request::listener).collect(Collectors.toSet()), "verified on both Paths");
		stub.object("/bucket/verified-0")[0] ^= 1;
		assertEquals(Operation.Status.RESP_FAIL_CORRUPT, run.execute(dataOp(OpType.READ, "verified-0")).status(),
						"the verification ran");
		assertOnPaths(run.pool(), endpoints, stub.objectRequests());
		assertReleased(run);
		final var rows = stoppedRows(run.driver(), run.driver());
		assertEquals(List.of(9L, 8L, 1L, 0L, 0L, 8L * ITEM_SIZE), totals(rows), "the corrupted GET failed with no bytes: " + rows);
	}

	@Test
	void rangeReadsReceiveTheBytesOfEachRangeAtAFixedAndAtChosenOffsets() throws Exception {
		stub.absentObjectSize = OBJECT_SIZE;
		final var endpoints = stub.listeners(2);

		final var fixed = rangeRun(endpoints, new RangeReadPolicy(3, 2L, 1));
		final var fixedRanges = readRanges(fixed, "fixed-", 4);
		assertEquals(List.of(4L, 4L, 0L, 0L, 0L, 12L), totals(stoppedRows(fixed.driver, fixed)), "each range's bytes");
		final var chosen = rangeRun(endpoints, new RangeReadPolicy(3, null, 1));
		final var chosenRanges = readRanges(chosen, "chosen-", 8);
		assertEquals(List.of(8L, 8L, 0L, 0L, 0L, 24L), totals(stoppedRows(chosen.driver, chosen)));

		assertEquals(Set.of("bytes=2-4"), Set.copyOf(fixedRanges));
		assertTrue(Set.copyOf(chosenRanges).size() > 1, () -> "the offsets vary: " + chosenRanges);
		final var requests = stub.objectRequests();
		assertEquals(12, requests.size(), () -> "requests: " + requests);
		for (final var request : requests) {
			assertEquals(address(nics(2).get(request.listener())), request.source(), request::toString);
			assertEquals(endpoints.get(request.listener()), request.host());
		}
		assertEquals(Set.of(0, 1), requests.stream().map(Request::listener).collect(Collectors.toSet()));
		for (final var run : List.of(fixed, chosen)) {
			assertTrue(run.runtime.snapshot().reconciled(), () -> "reconciled: " + run.runtime.snapshot());
			assertEquals(0, run.pool().pendingCount());
		}
	}

	@Test
	void multipartUploadsSendEveryRequestOnAPathAndAbortOnTheKernelRoute() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 2, false);

		final var upload = multipart("uploaded", 5);
		assertTrue(run.driver().put(upload));
		assertEquals(SUCC, awaitUpload(run, upload).status());

		assertEquals(5L * ITEM_SIZE, stub.object("/bucket/uploaded").length);
		final var requests = stub.objectRequests();
		assertEquals(List.of("POST init", "PUT part", "PUT part", "PUT part", "PUT part", "PUT part", "POST complete"),
						requests.stream().map(S3NicSetWorkloadTest::phase).toList());
		assertOnPaths(run.pool(), endpoints, requests);
		assertEquals(Set.of(0, 1), requests.stream().filter(request -> request.query().contains("partNumber="))
						.map(Request::listener).collect(Collectors.toSet()), "the parts went over both NICs");

		// The second upload's completion fails; the abort that follows is a control request.
		final int completion = requests.size() + 7;
		stub.failObjectRequest = n -> n == completion;
		final var failing = multipart("aborted", 5);
		assertTrue(run.driver().put(failing));
		assertNotEquals(SUCC, awaitUpload(run, failing).status());
		waitFor(() -> stub.requests().stream().anyMatch(S3NicSetWorkloadTest::isAbort), "the failed upload was aborted");
		final var abort = stub.requests().stream().filter(S3NicSetWorkloadTest::isAbort).findFirst().orElseThrow();
		assertEquals(KERNEL_SOURCE, abort.source(), "the abort keeps the kernel route");
		assertEquals("/bucket/aborted", abort.path());
		final var attempts = stub.objectRequests().stream().filter(request -> !isAbort(request)).toList();
		assertEquals(14, attempts.size(), () -> "requests: " + attempts);
		assertOnPaths(run.pool(), endpoints, attempts);
		assertReleased(run);
		// Initiations and completions carry no payload; the failed completion fails; the abort is not counted.
		final var rows = stoppedRows(run.driver(), run.driver());
		assertEquals(List.of(14L, 13L, 1L, 0L, 0L, 10L * ITEM_SIZE), totals(rows), rows::toString);
	}

	/**
	 * D87: once the only Path of a NIC refuses connections, NIC choice gives that NIC one trial at a
	 * time and none while its Path backs off, so the other NIC carries the writes and a part's retry
	 * finds a working NIC. Before the fix, the rotation sent about half of every attempt to the dead NIC.
	 */
	@Test
	void aNicWhosePathRefusesTakesOnlyTrialsAndTheOtherNicCarriesTheWrites() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 4, false);
		assertEquals(SUCC, run.execute(dataOp(OpType.CREATE, "before")).status());
		stub.stop(1);
		awaitRefused(endpoints.get(1));
		waitFor(() -> run.pool().state().get(1).open() == 0, "the dead NIC's idle connections are dropped");

		final int writes = 100;
		final int window = 8;
		var submitted = 0;
		var succeeded = 0;
		for (; submitted < window; submitted++) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "single-" + submitted)));
		}
		for (var done = 0; done < writes; done++) {
			if (run.results().await().status() == SUCC) {
				succeeded++;
			}
			if (submitted < writes) {
				assertTrue(run.driver().put(dataOp(OpType.CREATE, "single-" + submitted++)));
			}
		}
		final int uploads = 10;
		var uploaded = 0;
		for (var i = 0; i < uploads; i++) {
			final var upload = multipart("upload-" + i, 5);
			assertTrue(run.driver().put(upload));
			if (awaitUploadOutcome(run, upload).status() == SUCC) {
				assertEquals(5L * ITEM_SIZE, stub.object("/bucket/upload-" + i).length);
				uploaded++;
			}
		}
		assertTrue(run.pool().admission().isFailing(1));
		assertFalse(run.pool().admission().isFailing(0));

		final var rows = stoppedRows(run.driver(), run.driver());
		final long dead = rows.rows().stream().filter(row -> row.nic() != null && row.nic().iface().equals(nics(2).get(1)))
						.mapToLong(NicPathRows.Row::attempts).sum();
		// Its share in flight when it failed, then a trial per back-off interval of at least 100 ms.
		assertTrue(dead >= 1 && dead <= 16, () -> "attempts on the dead NIC: " + dead + ", rows: " + rows);
		// A trial fails a write, or an upload's initiation or completion, which are not retried; a
		// failed part is retried on the working NIC.
		final int failed = writes - succeeded + uploads - uploaded;
		assertTrue(failed <= dead, () -> "failed writes and uploads: " + failed + ", rows: " + rows);
	}

	/** The same for range reads: the dead NIC gets trials only, so nearly every read succeeds on the other. */
	@Test
	void aNicWhosePathRefusesTakesOnlyTrialRangeReads() throws Exception {
		final var endpoints = stub.listeners(2);
		stub.absentObjectSize = OBJECT_SIZE;
		final var run = rangeRun(endpoints, new RangeReadPolicy(3, 2L, 1));
		run.read("before");
		assertEquals(SUCC, run.outcome().status());
		stub.stop(1);
		awaitRefused(endpoints.get(1));
		waitFor(() -> run.pool().state().get(1).open() == 0, "the dead NIC's idle connections are dropped");

		final int reads = 40;
		var succeeded = 0;
		for (var i = 0; i < reads; i++) {
			run.read("read-" + i);
			if (run.outcome().status() == SUCC) {
				succeeded++;
			}
		}
		assertTrue(run.pool().admission().isFailing(1));

		final var rows = stoppedRows(run.driver, run);
		final long dead = rows.rows().stream().filter(row -> row.nic() != null && row.nic().iface().equals(nics(2).get(1)))
						.mapToLong(NicPathRows.Row::attempts).sum();
		assertTrue(dead >= 1 && dead <= 12, () -> "attempts on the dead NIC: " + dead + ", rows: " + rows);
		final int failed = reads - succeeded;
		assertTrue(failed <= dead, () -> "failed reads: " + failed + ", rows: " + rows);
	}

	/**
	 * D87 for range reads: a NIC whose ranges get no response takes trials only, each ending as its
	 * flight's connection is released, until one gets a response.
	 */
	@Test
	void aNicWhoseRangeReadsGetNoResponseTakesTrialsUntilOneGetsAResponse() throws Exception {
		final var endpoints = stub.listeners(2);
		stub.absentObjectSize = OBJECT_SIZE;
		final var run = rangeRun(endpoints, new RangeReadPolicy(3, 2L, 1));
		run.read("before");
		assertEquals(SUCC, run.outcome().status());
		final var admission = run.pool().admission();
		stub.dropOnListener = listener -> listener == 1;
		for (var i = 0; !admission.isFailing(1); i++) {
			assertTrue(i < 20, "NIC 1 never failed");
			run.read("dropped-" + i);
			run.outcome();
		}
		// Two trials that get no response: the first one's end lets the second start.
		final long failedWith = requestsOn(1);
		final var trials = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		for (var i = 0; requestsOn(1) < failedWith + 2; i++) {
			assertTrue(System.nanoTime() < trials, "no second trial range read on the failing NIC");
			run.read("trial-" + i);
			run.outcome();
			Thread.sleep(10);
		}
		assertTrue(admission.isFailing(1));
		stub.dropOnListener = listener -> false;
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		for (var i = 0; admission.isFailing(1); i++) {
			assertTrue(System.nanoTime() < deadline, "no trial range read on the recovered NIC got a response");
			run.read("recovering-" + i);
			assertEquals(SUCC, run.outcome().status());
			Thread.sleep(10);
		}
		assertFalse(admission.trialRunning(1));
	}

	/**
	 * D87: a NIC whose connections open but whose requests get no response is failing too, so it
	 * takes only paced trials; once a trial gets a response, it carries its full share again.
	 */
	@Test
	void aNicWhoseRequestsGetNoResponseTakesOnlyTrialsAndThenItsShareAgain() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 4, false);
		assertEquals(SUCC, run.execute(dataOp(OpType.CREATE, "before")).status());
		final var admission = run.pool().admission();
		final long earlier = stub.objectRequests().stream().filter(request -> request.listener() == 1).count();
		stub.dropOnListener = listener -> listener == 1;

		final int writes = 40;
		final int window = 4;
		final var start = System.nanoTime();
		var submitted = 0;
		for (; submitted < window; submitted++) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "dropped-" + submitted)));
		}
		var failed = 0;
		for (var done = 0; done < writes; done++) {
			final var result = run.results().await();
			if (result.status() != SUCC) {
				assertEquals(Operation.Status.FAIL_IO, result.status(), result::toString);
				failed++;
			}
			if (submitted < writes) {
				assertTrue(run.driver().put(dataOp(OpType.CREATE, "dropped-" + submitted++)));
			}
		}
		final var elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
		assertTrue(admission.isFailing(1));
		assertFalse(admission.isFailing(0));
		final long dropped = stub.objectRequests().stream().filter(request -> request.listener() == 1).count() - earlier;
		// Its share in flight when it failed, then paced trials only; the rotation alone would send it half.
		final int bound = admission.limit(1) + trialsWithin(elapsedMillis);
		assertTrue(dropped >= 1 && dropped <= bound, () -> dropped + " requests on the failing NIC in " + elapsedMillis + " ms");
		assertEquals(dropped, failed, "each request without a response failed its write, and only those");

		stub.dropOnListener = listener -> false;
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		for (var i = 0; admission.isFailing(1); i++) {
			assertTrue(System.nanoTime() < deadline, "no trial on the recovered NIC got a response");
			assertEquals(SUCC, run.execute(dataOp(OpType.CREATE, "recovering-" + i)).status());
			Thread.sleep(10);
		}
		stub.hold();
		for (var i = 0; i < 4; i++) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "shared-" + i)));
		}
		waitFor(() -> admission.count(0) == 2 && admission.count(1) == 2, "each NIC carries its share of 4 at once");
		stub.release();
		for (var i = 0; i < 4; i++) {
			assertEquals(SUCC, run.results().await().status());
		}
	}

	/**
	 * D87: with the working NIC full of held requests, so nothing completes, and a queue no put
	 * signals any more, only the admission's re-check wakes the dispatch task when the failing NIC's
	 * trial becomes due: well before the held requests' 2 s timeout would.
	 */
	@Test
	void aFailingNicsTrialStartsWhileTheWorkingNicIsHeldAndNothingCompletes() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 4, false);
		assertEquals(SUCC, run.execute(dataOp(OpType.CREATE, "before")).status());
		final var admission = run.pool().admission();
		final long earlier = requestsOn(1);
		stub.dropOnListener = listener -> listener == 1;
		stub.hold();
		final int writes = 8;
		for (var i = 0; i < writes; i++) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "held-" + i)));
		}
		waitFor(() -> admission.isFailing(1) && admission.count(0) == admission.limit(0) && !admission.trialRunning(1),
						"NIC 0 is full of held writes and NIC 1 failed");
		final long failedFirst = requestsOn(1) - earlier;
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
		while (requestsOn(1) - earlier == failedFirst) {
			assertTrue(System.nanoTime() < deadline, "no trial on NIC 1 within 1 s while NIC 0 is held and nothing completes");
			Thread.sleep(10);
		}
		assertEquals(admission.limit(0), admission.count(0), "NIC 0 still holds its share");

		stub.release();
		var failed = 0;
		for (var i = 0; i < writes; i++) {
			final var result = run.results().await();
			if (endpoints.get(1).equals(result.nodeAddr())) {
				assertEquals(Operation.Status.FAIL_IO, result.status(), result::toString);
				failed++;
			} else {
				assertEquals(SUCC, result.status(), result::toString);
			}
		}
		assertEquals(requestsOn(1) - earlier, failed, "each request on the failing NIC failed its write, and only those");
	}

	/**
	 * D87, without a concurrency limit: an attempt admitted on NIC 1 before it failed is still in
	 * flight when NIC 1's trial starts, as a NIC counts no attempt past its connection here. That
	 * older attempt's end, a request timeout, is not the trial's, so it lets no second trial start
	 * while the first one runs. Only NIC 1's requests are held, so NIC 0 keeps working.
	 */
	@Test
	void withoutALimitAnOlderAttemptsEndLetsNoSecondTrialStart() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 0, false);
		// One write on each NIC: a connection's 2 s timeout counts from its last read, so NIC 1's
		// connection must have read a response just before the older write uses it.
		final long warm1 = requestsOn(1);
		for (var i = 0; requestsOn(1) == warm1; i++) {
			assertTrue(i < 4, "no warm-up write reached NIC 1");
			assertEquals(SUCC, run.execute(dataOp(OpType.CREATE, "before-" + i)).status());
		}
		final var admission = run.pool().admission();
		stub.holdOnListener = listener -> listener == 1;
		stub.hold();
		final long earlier0 = requestsOn(0);
		final long earlier1 = requestsOn(1);
		var submitted = 0;
		for (; submitted < 2; submitted++) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "older-" + submitted)));
		}
		waitFor(() -> requestsOn(0) - earlier0 == 1 && requestsOn(1) - earlier1 == 1, "one write on each NIC, NIC 1's held");
		// The held write times out about 2 s after it started; the trial starts at least 1 s after it.
		Thread.sleep(1_000);

		final var dropped = new AtomicBoolean();
		stub.dropOnListener = listener -> listener == 1 && dropped.compareAndSet(false, true);
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (!admission.isFailing(1)) {
			assertTrue(System.nanoTime() < deadline, "NIC 1 never failed");
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "failing-" + submitted++)));
			Thread.sleep(20);
		}
		assertTrue(dropped.get(), "the drop failed NIC 1, not the older write's timeout before it");
		final long beforeTrial = requestsOn(1);
		while (requestsOn(1) == beforeTrial) {
			assertTrue(System.nanoTime() < deadline, "no trial on NIC 1");
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "trial-" + submitted++)));
			Thread.sleep(20);
		}
		assertTrue(admission.trialRunning(1), "NIC 1's trial runs, held");

		final Predicate<Operation<?>> olderOnNic1 = result -> result.item().name().startsWith("/bucket/older-")
						&& endpoints.get(1).equals(result.nodeAddr());
		var consumed = 0;
		for (Operation<?> result; (result = run.results().poll(0)) != null; consumed++) {
			assertFalse(olderOnNic1.test(result), "the older write ended before the trial started");
		}
		Operation<?> older = null;
		while (older == null) {
			final var result = run.results().await();
			consumed++;
			if (olderOnNic1.test(result)) {
				older = result;
			}
		}
		assertEquals(Operation.Status.FAIL_IO, older.status(), older::toString);
		final long trialOnly = requestsOn(1);
		final var window = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
		while (System.nanoTime() < window) {
			assertTrue(run.driver().put(dataOp(OpType.CREATE, "after-" + submitted++)));
			Thread.sleep(20);
		}
		assertEquals(trialOnly, requestsOn(1), "no second trial on NIC 1 while its trial runs");
		assertTrue(admission.trialRunning(1), "the trial still holds NIC 1");

		stub.release();
		waitFor(() -> !admission.isFailing(1), "the trial's response ends NIC 1's failing");
		for (; consumed < submitted; consumed++) {
			run.results().await();
		}
	}

	private long requestsOn(final int listener) {
		return stub.objectRequests().stream().filter(request -> request.listener() == listener).count();
	}

	/**
	 * A part loses its connection before any response and its retry succeeds. Nothing had settled it when
	 * the retry undid the settlement, so the upload's count never reached zero: every part arrived, but no
	 * completion or abort was sent, nothing was active and the step never counted the upload.
	 */
	@Test
	void aPartDroppedBeforeAnyResponseStillCompletesItsUpload() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 2, false);
		// Object request 1 starts the upload and 2 is its first part.
		stub.dropObjectRequest = n -> n == 2;

		final var upload = multipart("dropped", 5);
		assertTrue(run.driver().put(upload));

		assertEquals(SUCC, awaitUpload(run, upload).status());
		assertEquals(5L * ITEM_SIZE, stub.object("/bucket/dropped").length);
		assertEquals(List.of("POST init", "PUT part", "PUT part", "PUT part", "PUT part", "PUT part", "PUT part", "POST complete"),
						stub.objectRequests().stream().map(S3NicSetWorkloadTest::phase).toList());
	}

	/** The same in a step, without a NIC set and with one: the step counts the upload and ends. */
	@Test
	void aStepWithADroppedPartCountsItsUploadAndEnds() throws Exception {
		assertAStepWithADroppedPartEnds(null);
	}

	@Test
	void aStepOnANicSetWithADroppedPartCountsItsUploadAndEnds() throws Exception {
		assertAStepWithADroppedPartEnds(new NicSetLoopback.Factory());
	}

	private void assertAStepWithADroppedPartEnds(final NicSetLoopback.Factory factory) throws Exception {
		stub.dropObjectRequest = n -> n == 2;
		final var outcomes = runScenario(stub.listeners(1), factory, "nic-set-dropped-" + System.nanoTime(), """
						Load.config({
							"load": {"step": {"limit": {"time": "30s"}}, "op": {"limit": {"count": 4}}},
							"item": {"data": {"size": "5KB", "ranges": {"threshold": "1KB"}}}
						}).run();
						""");

		// The failed attempt is part accounting, not an operation: it takes no count-limit slot, so every upload ends.
		assertEquals(List.of(4L, 0L), outcomes.get("CREATE-1"), outcomes::toString);
		final var completions = stub.objectRequests().stream().filter(request -> phase(request).equals("POST complete")).count();
		assertEquals(4, completions, () -> completions + " uploads completed: " + outcomes);
		assertEquals(0, stub.openUploads(), "no upload stays open");
	}

	@Test
	void aMixedStepsGetsPutsDeletesAndHeadsStayWithinTheShares() throws Exception {
		mixedStepsStayWithinTheShares(0);
	}

	@Test
	void aMixedStepWithLingeringRepliesStaysWithinTheShares() throws Exception {
		mixedStepsStayWithinTheShares(20);
	}

	private void mixedStepsStayWithinTheShares(final long lingerAfterReplyMillis) throws Exception {
		stub.lingerAfterReplyMillis = lingerAfterReplyMillis;
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 4, false);
		execute(run, ops(OpType.CREATE, "mixed-", 8)).forEach(result -> assertEquals(SUCC, result.status()));

		final List<DataOperation<DataItem>> mixed = new ArrayList<>();
		for (var i = 0; i < 2; i++) {
			mixed.add(dataOp(OpType.READ, "mixed-" + i));
			mixed.add(dataOp(OpType.CREATE, "added-" + i));
			mixed.add(dataOp(OpType.STAT, "mixed-" + (2 + i)));
			mixed.add(dataOp(OpType.DELETE, "mixed-" + (4 + i)));
		}
		final var results = execute(run, mixed);

		final Map<OpType, Integer> succeeded = new HashMap<>();
		for (final var result : results) {
			assertEquals(SUCC, result.status(), result::toString);
			succeeded.merge(result.type(), 1, Integer::sum);
		}
		assertEquals(Map.of(OpType.READ, 2, OpType.CREATE, 2, OpType.STAT, 2, OpType.DELETE, 2), succeeded);
		assertEquals(ITEM_SIZE, stub.object("/bucket/added-1").length);
		assertEquals(null, stub.object("/bucket/mixed-4"));
		final var requests = stub.objectRequests();
		assertEquals(Map.of("PUT", 10L, "GET", 2L, "HEAD", 2L, "DELETE", 2L),
						requests.stream().collect(Collectors.groupingBy(Request::method, Collectors.counting())));
		assertOnPaths(run.pool(), endpoints, requests);
		for (final var nic : nics(2)) {
			assertTrue(stub.peakConcurrency(address(nic)) <= 2, () -> nic + " stayed within its share");
		}
		assertReleased(run);
	}

	@Test
	@SuppressWarnings({"rawtypes", "unchecked"
	})
	void batchDeletesAndListOperationsGoOnPaths() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 2, false);
		execute(run, ops(OpType.CREATE, "batch-", 4)).forEach(result -> assertEquals(SUCC, result.status()));

		final var batches = List.of(batchDelete("batch-0", "batch-1"), batchDelete("batch-2", "batch-3"));
		final var list = new ListOperationImpl<>(0, OpType.LIST, new PathItemImpl("batch-"), CREDENTIAL);
		list.srcPath("/bucket");
		final List<Operation<?>> ops = new ArrayList<>(batches);
		ops.add(list);
		final List<Operation<?>> results = execute(run, (List) ops);

		results.forEach(result -> assertEquals(SUCC, result.status(), result::toString));
		IntStream.range(0, 4).forEach(i -> assertEquals(null, stub.object("/bucket/batch-" + i)));
		final var listed = results.stream().filter(ListOperation.class::isInstance).findFirst().orElseThrow();
		assertNotNull(listed);
		// Both the batch deletes and the LIST operation address the bucket itself.
		final var bucketRequests = stub.requests().stream().filter(request -> !request.isObjectRequest())
						.filter(request -> !KERNEL_SOURCE.equals(request.source())).toList();
		assertEquals(List.of("GET list", "POST delete", "POST delete"), bucketRequests.stream()
						.map(request -> request.method() + (request.query().contains("list-type") ? " list" : " " + request.query()))
						.sorted().toList());
		assertOnPaths(run.pool(), endpoints, bucketRequests);
		assertOnPaths(run.pool(), endpoints, stub.objectRequests());
		assertReleased(run);
	}

	@Test
	void taggingUpdatesGoOnPaths() throws Exception {
		final var endpoints = stub.listeners(2);
		final var storage = storage(endpoints, nics(2), 2);
		storage.val("object-tagging-enabled", true);
		storage.val("object-tagging-tags", Map.of("canary", "nic-set"));
		final var driver = NicSetLoopback.driver(storage, false);
		resources.add(driver);
		final var run = NicSetLoopback.started(driver);

		execute(run, ops(OpType.UPDATE, "tagged-", 4)).forEach(result -> assertEquals(SUCC, result.status(), result::toString));

		final var requests = stub.objectRequests();
		assertEquals(4, requests.size(), () -> "requests: " + requests);
		requests.forEach(request -> assertEquals("PUT tagging", request.method() + " " + request.query()));
		IntStream.range(0, 4).forEach(i -> assertTrue(stub.tags("/bucket/tagged-" + i).contains("<Key>canary</Key>")));
		assertOnPaths(run.pool(), endpoints, requests);
		assertEquals(Set.of(0, 1), requests.stream().map(Request::listener).collect(Collectors.toSet()));
		assertReleased(run);
	}

	@Test
	void targetBucketsChooseTheBucketNotTheConnection() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 2, false);

		final List<DataOperation<DataItem>> ops = new ArrayList<>();
		for (var i = 0; i < 8; i++) {
			ops.add(new DataOperationImpl<>(0, OpType.CREATE, new DataItemImpl("spread-" + i, i, ITEM_SIZE), null,
							"/bucket-" + (i % 2), CREDENTIAL, null, 0));
		}
		execute(run, ops).forEach(result -> assertEquals(SUCC, result.status(), result::toString));

		IntStream.range(0, 8).forEach(i -> assertEquals(ITEM_SIZE, stub.object("/bucket-" + (i % 2) + "/spread-" + i).length));
		final var requests = stub.objectRequests();
		assertEquals(8, requests.size());
		assertOnPaths(run.pool(), endpoints, requests);
		assertEquals(Set.of(0, 1), requests.stream().map(Request::listener).collect(Collectors.toSet()));
		assertReleased(run);
	}

	@Test
	void seedAndCleanupInTheSharedModeUseEveryNicAndListOnTheKernelRoute() throws Exception {
		final var endpoints = stub.listeners(4);
		final var run = started(endpoints, nics(4), 1, false);

		// The listing parses each key as a generated id, so the seeded names are numbers.
		execute(run, ops(OpType.CREATE, "", 8)).forEach(result -> assertEquals(SUCC, result.status()));
		@SuppressWarnings("unchecked")
		final var items = (ItemFactory<DataItem>) ItemType.getItemFactory(ItemType.DATA);
		// A complete listing ends with a null.
		final var listed = run.driver().list(items, "/bucket", null, 10, null, 100).stream().filter(Objects::nonNull).toList();
		final List<DataOperation<DataItem>> deletes = listed.stream()
						.map(item -> (DataOperation<DataItem>) new DataOperationImpl<>(0, OpType.DELETE, item, null, "/bucket",
										CREDENTIAL, null, 0))
						.toList();
		execute(run, deletes).forEach(result -> assertEquals(SUCC, result.status(), result::toString));

		assertEquals(8, listed.size(), () -> "listed: " + listed);
		IntStream.range(0, 8).forEach(i -> assertEquals(null, stub.object("/bucket/" + i)));
		final var listing = stub.requests().stream()
						.filter(request -> "GET".equals(request.method()) && !request.isObjectRequest()).toList();
		assertEquals(1, listing.size(), () -> "requests: " + stub.requests());
		assertEquals(KERNEL_SOURCE, listing.get(0).source(), "the listing keeps the kernel route");
		final var requests = stub.objectRequests();
		assertEquals(16, requests.size());
		assertOnPaths(run.pool(), endpoints, requests);
		for (final var method : List.of("PUT", "DELETE")) {
			assertEquals(Set.copyOf(NicSetLoopback.ADDRESSES), requests.stream().filter(request -> method.equals(request.method()))
							.map(Request::source).collect(Collectors.toSet()), method + " used every NIC");
		}
		NicSetLoopback.ADDRESSES.forEach(source -> assertEquals(1, stub.peakConcurrency(source), source));
		assertReleased(run);
	}

	/**
	 * A pipeline step as an engine scenario: each of its two contexts gets its own driver, Path Pools
	 * and permits, on different NICs and with different limits.
	 *
	 * <p>The reading context's operations are not asserted: its generator can take the handoff empty,
	 * before the first write ends, and then ends with no reads on either route. The weighted canary
	 * below has two contexts carry traffic at once.
	 */
	@Test
	void aPipelineStepsContextsGetTheirOwnDriversPathPoolsAndPermits() throws Exception {
		final var endpoints = stub.listeners(2);
		final var factory = new NicSetLoopback.Factory();
		final var stepId = "nic-set-pipeline-" + System.nanoTime();
		final var outcomes = runScenario(endpoints, factory, stepId, """
						PipelineLoad
							.config({"load": {"step": {"limit": {"time": "30s"}}}})
							.append({"storage": {"net": {"interfaces": "lo-a,lo-b"}, "driver": {"limit": {"concurrency": 2}}}})
							.append({
								"load": {"op": {"type": "read"}},
								"item": {"data": {"verify": true}},
								"storage": {"net": {"interfaces": "lo-c,lo-d"}, "driver": {"limit": {"concurrency": 4}}}
							})
							.run();
						""");

		assertEquals(List.of(8L, 0L), outcomes.get("CREATE-2"), () -> "outcomes: " + outcomes);
		assertEquals(0L, outcomes.get("READ-4").get(1), () -> "outcomes: " + outcomes);
		final var pools = stepPools(factory);
		assertEquals(2, pools.size(), "one started driver per context");
		final var writer = pools.get(0);
		final var reader = pools.get(1);
		assertSeparate(writer, List.of("lo-a", "lo-b"), List.of(1, 1), reader, List.of("lo-c", "lo-d"), List.of(2, 2));
		reader.state().forEach(nic -> assertTrue(nic.paths().stream().allMatch(path -> path.connectsStarted() > 0),
						() -> "the reader pre-opened its own connections: " + nic));
		final var puts = stub.objectRequests().stream().filter(request -> "PUT".equals(request.method())).toList();
		assertEquals(8, puts.size(), () -> "requests: " + stub.objectRequests());
		assertOnPaths(writer, endpoints, puts);
		assertEquals(Set.of(address("lo-a"), address("lo-b")), puts.stream().map(Request::source).collect(Collectors.toSet()));
		final var gets = stub.objectRequests().stream().filter(request -> "GET".equals(request.method())).toList();
		if (!gets.isEmpty()) {
			assertOnPaths(reader, endpoints, gets);
		}
		List.of("lo-a", "lo-b").forEach(nic -> assertTrue(stub.peakConcurrency(address(nic)) <= 1, nic));
		List.of("lo-c", "lo-d").forEach(nic -> assertTrue(stub.peakConcurrency(address(nic)) <= 2, nic));

		// One file for the step: each context's rows on its own NICs, then the end record.
		final var file = nicPathsFile(stepId);
		final var rows = csv(file);
		final var end = rows.get(rows.size() - 1);
		assertEquals("end", end.get("row"));
		assertEquals("true", end.get("complete"));
		assertEquals("", end.get("missing_contexts"));
		assertEquals("0", end.get("unresolved"));
		final var body = rows.subList(0, rows.size() - 1);
		assertTrue(body.stream().allMatch(row -> stepId.equals(row.get("step_id")) && "2".equals(row.get("schema_version"))));
		// Schema 2's RDMA and pool columns are empty for s3, which a reader tells by the driver.
		for (final var column : List.of("rdma_succeeded", "http_succeeded", "pool_created", "pool_hits", "pool_exhausted", "pool_unpooled", "pool_prewarmed")) {
			assertTrue(rows.stream().allMatch(row -> row.get(column).isEmpty()), column);
		}
		assertEquals(Map.of("0", Set.of("lo-a", "lo-b"), "1", Set.of("lo-c", "lo-d")), body.stream()
						.filter(row -> !"none".equals(row.get("row")))
						.collect(Collectors.groupingBy(row -> row.get("context_index"),
										Collectors.mapping(row -> row.get("interface"), Collectors.toSet()))));
		assertEquals(8L, sum(body, "0", "succeeded"));
		assertEquals(8L * 1024, sum(body, "0", "bytes"));
		assertEquals(outcomes.get("READ-4").get(0), sum(body, "1", "succeeded"));
		Files.delete(file);

		// And one report: the two drivers agree on their threads, not on their NICs (D64).
		final var setFile = nicSetFile(stepId);
		final var report = MAPPER.readTree(setFile.toFile());
		assertEquals(1, report.get("schema_version").asInt());
		assertEquals(stepId, report.get("step_id").asText());
		assertEquals(1, report.get("driver_threads").asInt());
		assertEquals(1, report.get("event_loops_per_nic").asInt());
		assertFalse(report.has("nics"), () -> "report: " + report);
		assertEquals(4, report.get("event_loops").asInt());
		final var contexts = report.get("contexts");
		assertEquals(2, contexts.size(), () -> "report: " + report);
		assertEquals(List.of("lo-a", "lo-b"), names(contexts.get(0).get("nics")));
		assertEquals(List.of("lo-c", "lo-d"), names(contexts.get(1).get("nics")));
		assertEquals(1, contexts.get(1).get("context_index").asInt());
		assertEquals(2, contexts.get(1).get("event_loops").asInt());
		Files.delete(setFile);
	}

	/** The report's event-loop counts cover the NIC-set drivers, and it says how many drivers they leave out. */
	@Test
	void aPipelineContextWithoutANicSetIsCountedAsLeftOutOfTheReport() throws Exception {
		final var endpoints = stub.listeners(1);
		final var stepId = "nic-set-other-context-" + System.nanoTime();
		runScenario(endpoints, new NicSetLoopback.Factory(), List.of(), stepId, """
						PipelineLoad
							.config({"load": {"step": {"limit": {"time": "30s"}}}})
							.append({"storage": {"net": {"interfaces": "lo-a,lo-b"}, "driver": {"limit": {"concurrency": 2}}}})
							.append({
								"load": {"op": {"type": "read"}},
								"storage": {"driver": {"type": "s3", "limit": {"concurrency": 2}}}
							})
							.run();
						""", null, null);

		final var setFile = nicSetFile(stepId);
		final var report = MAPPER.readTree(setFile.toFile());
		assertEquals(1, report.get("contexts_without_nic_set").asInt(), () -> "report: " + report);
		assertEquals(List.of("lo-a", "lo-b"), names(report.get("nics")), "one NIC-set driver reports at the top level");
		assertEquals(2, report.get("event_loops").asInt(), () -> "report: " + report);
		assertFalse(report.has("contexts"), () -> "report: " + report);
		// The event-loop report counts both drivers: the NIC set's every loop, and the default route's group.
		final var loopsFile = eventLoopsFile(stepId);
		final var loops = MAPPER.readTree(loopsFile.toFile());
		assertEquals(stepId, loops.get("step_id").asText());
		final var loopContexts = loops.get("contexts");
		assertEquals(2, loopContexts.size(), () -> "report: " + loops);
		assertEquals("nic_set", loopContexts.get(0).get("route").asText());
		assertEquals(report.get("total_event_loops").asInt(), loopContexts.get(0).get("event_loops").asInt());
		assertEquals("default", loopContexts.get(1).get("route").asText());
		assertEquals(1, loopContexts.get(1).get("context_index").asInt());
		assertEquals(loopContexts.get(0).get("event_loops").asInt() + loopContexts.get(1).get("event_loops").asInt(),
						loops.get("event_loops").asInt());
		Files.delete(loopsFile);
		Files.delete(setFile);
		Files.delete(nicPathsFile(stepId));
	}

	/** An empty array in a sub-load turns off the NIC set it inherits from the step's config. */
	@Test
	void anEmptyArrayTurnsOffAnInheritedNicSet() throws Exception {
		final var endpoints = stub.listeners(1);
		final var stepId = "nic-set-empty-array-" + System.nanoTime();
		runScenario(endpoints, new NicSetLoopback.Factory(), stepId, """
						PipelineLoad
							.config({"load": {"step": {"limit": {"time": "30s"}}}})
							.append({"storage": {"driver": {"limit": {"concurrency": 2}}}})
							.append({
								"load": {"op": {"type": "read"}},
								"storage": {"net": {"interfaces": []}, "driver": {"type": "s3", "limit": {"concurrency": 2}}}
							})
							.run();
						""");

		final var setFile = nicSetFile(stepId);
		final var report = MAPPER.readTree(setFile.toFile());
		assertEquals(1, report.get("contexts_without_nic_set").asInt(), () -> "report: " + report);
		assertEquals(nics(2), names(report.get("nics")), "the first sub-load keeps the inherited NIC set");
		Files.delete(setFile);
		Files.delete(nicPathsFile(stepId));
	}

	/**
	 * A step whose NIC set cannot be planned still writes its file: the end record alone, naming the
	 * context that never handed over its counts (item 18).
	 */
	@Test
	void aStepThatFailsToResolveAnEndpointWritesOnlyTheEndRecord() throws Exception {
		final var stepId = "nic-set-unresolved-" + System.nanoTime();
		final var failure = assertThrows(RunTerminalException.class, () -> runScenario(
						List.of(stub.listeners(1).get(0), "nic-paths.invalid:9000"),
						new NicSetLoopback.Factory(), stepId, """
										Load.config({"load": {"step": {"limit": {"time": "30s"}}}}).run();
										"""));
		assertEquals(
						"Step " + stepId + " did not start: 1 of 1 engines failed preparation — entry: storage.net.interfaces=lo-a,lo-b "
										+ "has no plan on this host: endpoint nic-paths.invalid:9000 has no IPv4 address",
						failure.getMessage());

		assertTrue(stub.objectRequests().isEmpty(), () -> "requests: " + stub.objectRequests());
		final var file = nicPathsFile(stepId);
		final var rows = csv(file);
		assertEquals(1, rows.size(), () -> "rows: " + rows);
		final var end = rows.get(0);
		assertEquals("end", end.get("row"));
		assertEquals("false", end.get("complete"));
		assertEquals("0", end.get("missing_contexts"));
		assertEquals("0", end.get("attempts"));
		Files.delete(file);

		final var setFile = nicSetFile(stepId);
		final var report = MAPPER.readTree(setFile.toFile());
		assertEquals(1, report.get("driver_threads").asInt());
		assertEquals(List.of(), names(report.get("nics")), "a NIC set that never opened has no NICs");
		assertEquals(0, report.get("event_loops").asInt());
		assertFalse(report.has("contexts"));
		Files.delete(setFile);

		// The failed start still writes its event-loop report at close: a NIC set that never opened
		// owns only its base group of two loops.
		final var loopsFile = eventLoopsFile(stepId);
		final var loops = MAPPER.readTree(loopsFile.toFile());
		assertEquals(stepId, loops.get("step_id").asText());
		assertEquals(1, loops.get("contexts").size(), () -> "report: " + loops);
		final var context = loops.get("contexts").get(0);
		assertEquals("nic_set", context.get("route").asText());
		assertEquals(1, context.get("driver_threads").asInt());
		assertEquals("storage.driver.threads", context.get("source").asText());
		assertEquals(2, context.get("event_loops").asInt());
		assertEquals(2, loops.get("event_loops").asInt());
		Files.delete(loopsFile);
	}

	/**
	 * A step's start removes the event-loop report and node copies an earlier step with its id left,
	 * so a step that never writes its own has none, and keeps another step's.
	 */
	@Test
	void aStepStartRemovesTheEventLoopReportsAnEarlierStepWithItsIdLeft() throws Exception {
		final var stepId = "event-loops-earlier-" + System.nanoTime();
		final var earlier = eventLoopsFile(stepId);
		final var dir = earlier.toAbsolutePath().getParent();
		Files.createDirectories(dir);
		final var copy = dir.resolve("event.loops.node-002.json");
		final var wideCopy = dir.resolve("event.loops.node-1000.json");
		final var other = dir.resolve("event.loops.node-2.json");
		final var nicCopy = dir.resolve("nic.set.node-002.json");
		for (final var file : List.of(earlier, copy, wideCopy, other, nicCopy)) {
			Files.writeString(file, "earlier\n");
		}

		EventLoopsArtifact.discardEarlier(stepId);
		EventLoopsArtifact.discardEarlier(stepId);

		assertFalse(Files.exists(earlier));
		assertFalse(Files.exists(copy));
		assertFalse(Files.exists(wideCopy));
		assertTrue(Files.exists(other), "only node-NNN copies of the report are removed");
		assertTrue(Files.exists(nicCopy), "the NIC files keep their own rule");
		Files.delete(other);
		Files.delete(nicCopy);
	}

	/** A report that cannot be removed fails the discard, which the step's start warns about. */
	@Test
	void anEarlierReportThatCannotBeRemovedFailsTheDiscard() throws Exception {
		final var stepId = "event-loops-stuck-" + System.nanoTime();
		final var stuck = eventLoopsFile(stepId);
		Files.createDirectories(stuck.resolve("entry"));

		assertThrows(IllegalStateException.class, () -> EventLoopsArtifact.discardEarlier(stepId));

		Files.delete(stuck.resolve("entry"));
		Files.delete(stuck);
	}

	/**
	 * A step without a NIC set writes no per-path file (item 18), and its event-loop report replaces
	 * one an earlier step with the same id left.
	 */
	@Test
	void aStepWithoutANicSetWritesNoNicPathsFile() throws Exception {
		final var stepId = "nic-set-none-" + System.nanoTime();
		final var earlier = eventLoopsFile(stepId);
		Files.createDirectories(earlier.toAbsolutePath().getParent());
		Files.writeString(earlier, "earlier\n");
		// Only the step's start removes a node copy: a single engine publishes none.
		final var earlierCopy = earlier.resolveSibling("event.loops.node-001.json");
		Files.writeString(earlierCopy, "earlier\n");
		final var outcomes = runScenario(stub.listeners(1), null, stepId, """
						Load.config({"load": {"step": {"limit": {"time": "30s"}}}}).run();
						""");

		assertEquals(Map.of("CREATE-1", List.of(8L, 0L)), outcomes);
		assertFalse(Files.exists(nicPathsFile(stepId)));
		assertFalse(Files.exists(nicSetFile(stepId)));
		// It still reports its default-route loops, as built.
		final var loopsFile = eventLoopsFile(stepId);
		final var loops = MAPPER.readTree(loopsFile.toFile());
		assertEquals(778L, loops.get("engine_run_id").asLong(), "the CLI refuses a report from another run");
		assertFalse(Files.exists(earlierCopy), "the step's start removed the earlier node copy");
		assertEquals(ThreadUtil.getHardwareThreadCount(), loops.get("hardware_threads").asInt());
		final var context = loops.get("contexts").get(0);
		assertEquals("default", context.get("route").asText());
		final var threads = context.get("driver_threads").asInt();
		assertEquals(threads > 0 ? "storage.driver.threads" : "default", context.get("source").asText());
		assertEquals(threads > 0 ? threads : EventLoopDefaults.defaultRoute(ThreadUtil.getHardwareThreadCount()),
						context.get("event_loops").asInt());
		assertEquals(context.get("event_loops").asInt(), loops.get("event_loops").asInt());
		Files.delete(loopsFile);
	}

	/**
	 * A weighted step's two contexts write at once, each through its own driver's Path Pools on its
	 * own NICs and within its own permits.
	 */
	@Test
	void aWeightedStepsContextsWriteAtOnceThroughTheirOwnPathPoolsAndPermits() throws Exception {
		final var endpoints = stub.listeners(2);
		final var factory = new NicSetLoopback.Factory();
		final var outcomes = runScenario(endpoints, factory, """
						WeightedLoad
							.config({"load": {"step": {"limit": {"time": "30s"}}}})
							.append({"storage": {"net": {"interfaces": "lo-a,lo-b"}, "driver": {"limit": {"concurrency": 2}}}})
							.append({"storage": {"net": {"interfaces": "lo-c,lo-d"}, "driver": {"limit": {"concurrency": 4}}}})
							.run();
						""");

		assertEquals(Map.of("CREATE-2", List.of(8L, 0L), "CREATE-4", List.of(8L, 0L)), outcomes);
		final var pools = stepPools(factory);
		assertEquals(2, pools.size(), "one started driver per context");
		final var first = pools.get(0);
		final var second = pools.get(1);
		assertSeparate(first, List.of("lo-a", "lo-b"), List.of(1, 1), second, List.of("lo-c", "lo-d"), List.of(2, 2));
		final var requests = stub.objectRequests();
		assertEquals(16, requests.size(), () -> "requests: " + requests);
		final var firstPuts = requests.stream().filter(request -> Set.of(address("lo-a"), address("lo-b"))
						.contains(request.source())).toList();
		final var secondPuts = requests.stream().filter(request -> !firstPuts.contains(request)).toList();
		assertEquals(8, firstPuts.size(), () -> "requests: " + requests);
		assertOnPaths(first, endpoints, firstPuts);
		assertOnPaths(second, endpoints, secondPuts);
		NicSetLoopback.ADDRESSES.forEach(source -> assertTrue(requests.stream().anyMatch(request -> source.equals(request.source())),
						() -> source + " carried writes"));
		List.of("lo-a", "lo-b").forEach(nic -> assertTrue(stub.peakConcurrency(address(nic)) <= 1, nic));
		List.of("lo-c", "lo-d").forEach(nic -> assertTrue(stub.peakConcurrency(address(nic)) <= 2, nic));
	}

	/**
	 * Every part fails and NIC 1's endpoint refuses connections. The abort after a part runs out of
	 * retries goes out on the kernel route, so it reaches the target whichever NIC is dead (D87),
	 * and the upload is not left open there. It counts on no NIC or Path row.
	 */
	@Test
	void anAbortAfterAPartRunsOutOfRetriesTakesTheKernelRoutePastADeadNic() throws Exception {
		final var endpoints = stub.listeners(2);
		final var run = started(endpoints, nics(2), 2, false);
		stub.stop(1);
		stub.failParts = true;

		// One part, so the upload's result is the last one.
		final var upload = multipart("dead-nic", 1);
		assertTrue(run.driver().put(upload));
		final var result = awaitUpload(run, upload);
		assertNotEquals(SUCC, result.status());

		final var aborts = stub.requests().stream().filter(S3NicSetWorkloadTest::isAbort).toList();
		assertEquals(1, aborts.size(), () -> "requests: " + stub.requests());
		final var abort = aborts.get(0);
		assertEquals(KERNEL_SOURCE, abort.source(), "the abort takes the kernel route");
		assertEquals(0, abort.listener(), "to the first endpoint");
		assertEquals(endpoints.get(0), abort.host());
		assertEquals("/bucket/dead-nic", abort.path());
		assertEquals(endpoints.get(0), result.nodeAddr(), "the upload's last request was the abort");
		assertEquals(0, stub.openUploads(), "the target has no open upload");
		final var attempts = stub.objectRequests().stream().filter(request -> !isAbort(request)).toList();
		assertTrue(attempts.stream().noneMatch(request -> KERNEL_SOURCE.equals(request.source())),
						"only the abort took the kernel route");
		assertReleased(run);
		// NIC 0's rows count each request the stub received but the abort; NIC 1's, the refused attempts.
		final var rows = stoppedRows(run.driver(), run.driver());
		assertEquals(attempts.size(), attempts(rows, 0), rows::toString);
		assertEquals(attempts(rows, 1), rows.rows().stream().filter(row -> onNic(row, 1)).mapToLong(NicPathRows.Row::failed).sum(),
						rows::toString);
		assertEquals(attempts(rows, 0) + attempts(rows, 1), totals(rows).get(0), "no row without a NIC: " + rows);
	}

	/**
	 * The abort's kernel route refuses it: the first endpoint stopped once the upload began. The
	 * upload fails at the first endpoint with its part's failure, as after an answered abort, nothing
	 * is sent, the lifecycle record names it orphaned with the abort's {@code FAIL_IO}, and the abort
	 * gives its permit back.
	 */
	@Test
	void anAbortWhoseKernelRouteRefusesFailsTheUploadAndGivesBackItsPermit() throws Exception {
		final var endpoints = stub.listeners(2);
		final var storage = storage(endpoints, nics(2), 1);
		// Metadata mode writes the multipart lifecycle records.
		storage.val("integrity-mode", "metadata");
		final var driver = NicSetLoopback.driver(storage, false);
		resources.add(driver);
		final var run = NicSetLoopback.started(driver);
		// The rotation then starts the upload on NIC 1, so its init went to the second endpoint.
		assertEquals(SUCC, run.executeAlone(dataOp(OpType.CREATE, "warm-up")).status());
		// Object request 2 starts the upload; the first part's request stops endpoint 0 and fails.
		stub.failParts = true;
		stub.failObjectRequest = n -> {
			if (n == 3) {
				onAnotherThread(() -> stub.stop(0));
			}
			return false;
		};

		// A key of its own: the lifecycle file keeps the records of earlier runs in this directory.
		final var key = "refused-" + System.nanoTime();
		final var upload = multipart(key, 1);
		assertTrue(run.driver().put(upload));
		final var result = awaitUpload(run, upload);
		// The part's 503.
		assertEquals(Operation.Status.RESP_FAIL_SVC, result.status());

		final var init = stub.objectRequests().get(1);
		assertEquals("POST init", phase(init));
		assertEquals(1, init.listener(), () -> "the init went to the second endpoint: " + init);
		assertEquals(endpoints.get(0), result.nodeAddr(), "the failed abort names the kernel route's endpoint");
		assertTrue(stub.requests().stream().noneMatch(S3NicSetWorkloadTest::isAbort), () -> "requests: " + stub.requests());
		assertEquals(1, stub.openUploads(), "the upload stays open");
		final var lifecycle = Path.of(FileManager.INSTANCE.logFileName(Loggers.MULTIPART_LIFECYCLE.getName(), "nic-set-test"));
		waitFor(() -> orphaned(lifecycle, key).size() == 1, "one lifecycle record for the upload");
		assertTrue(orphaned(lifecycle, key).get(0).contains("abort failed: FAIL_IO"), () -> orphaned(lifecycle, key).toString());
		assertReleased(run);
		// The one permit came back: the next request goes out, on NIC 1, whose endpoint still answers.
		stub.failParts = false;
		stub.failObjectRequest = n -> false;
		Operation<?> later = null;
		for (var attempt = 0; attempt < 4 && (later == null || later.status() != SUCC); attempt++) {
			later = run.execute(dataOp(OpType.CREATE, "later"));
		}
		assertEquals(SUCC, later.status(), "a write after the abort");
	}

	/**
	 * The abort's kernel route is silent: the first endpoint stops answering once the upload began,
	 * and its port drops every connect. The step's stop settles the pending connect at once: its
	 * permit comes back without waiting for the connect timeout, nothing reaches the target, and the
	 * upload, which the unsent abort leaves open, is unresolved at once.
	 */
	@Test
	void aStopSettlesAnAbortWhoseKernelRouteConnectIsPending() throws Exception {
		final var pending = abortWithAPendingKernelRouteConnect();
		final var run = pending.run();

		run.driver().closeAdmission();

		assertEquals(0, run.driver().kernelRouteAbortsPending(), "the stop settled the connect");
		assertEquals(0, run.driver().activeOpCount(), "its permit came back before the connect timeout");
		assertAbortSettledUnsent(pending);
	}

	/**
	 * As {@link #aStopSettlesAnAbortWhoseKernelRouteConnectIsPending}, with the abort's connect
	 * established while the stop has closed admission but not yet the kernel route, as while it waits
	 * for the dispatch task to stop: the connection arrives, the abort's claim is refused, and the
	 * connection closes unused.
	 */
	@Test
	void anAbortWhoseKernelRouteConnectsWhileTheStopClosesAdmissionIsSettledUnsent() throws Exception {
		checkKernelRouteConnectEndingInTheStop(true);
	}

	/** As {@link #anAbortWhoseKernelRouteConnectsWhileTheStopClosesAdmissionIsSettledUnsent}, with the connect refused. */
	@Test
	void anAbortWhoseKernelRouteConnectFailsWhileTheStopClosesAdmissionIsSettledUnsent() throws Exception {
		checkKernelRouteConnectEndingInTheStop(false);
	}

	private void checkKernelRouteConnectEndingInTheStop(final boolean connects) throws Exception {
		// A connect that must still be pending when the port admits it spans several SYN retransmits
		// (about 1, 3 and 7 s on Linux), not only the first, so a stalled test thread does not fail it.
		final var pending = abortWithAPendingKernelRouteConnect(connects ? SPANNING_CONNECT_TIMEOUT_MILLIS : FIXTURE_CONNECT_TIMEOUT_MILLIS);
		final var run = pending.run();
		S3NicSetAdmissionTest.closeAdmissionFlagOnly(run.driver());
		ServerSocketChannel listener = null;
		if (connects) {
			// The connect's next SYN retransmit finds room on the port; the kernel completes the handshake.
			listener = pending.blackhole().admit();
		} else {
			// The connect's next SYN retransmit finds the port closed, and is reset.
			pending.blackhole().close();
		}

		waitFor(() -> run.driver().kernelRouteAbortsPending() == 0, "the abort's connect ended", 15);
		waitFor(() -> run.driver().activeOpCount() == 0, "the abort gave back its permit");
		if (listener != null) {
			// The connected branch ran, not the failed one: the connection arrived and was closed unused.
			final var accepted = listener.accept();
			assertNotNull(accepted, "the abort's connect was established");
			resources.add(accepted);
			accepted.configureBlocking(true);
			accepted.socket().setSoTimeout(5_000);
			assertEquals(-1, accepted.socket().getInputStream().read(), "the connection closed with nothing sent");
		}
		assertAbortSettledUnsent(pending);
		run.driver().closeAdmission();
		assertAbortSettledUnsent(pending);
	}

	/** The network timeout {@link NicSetLoopback#root} gives every driver. */
	private static final int FIXTURE_CONNECT_TIMEOUT_MILLIS = 2_000;
	/**
	 * A connect timeout that spans the kernel's SYN retransmits at about 1, 3 and 7 s. The NIC Paths
	 * share it, so the part retries to the silent port before the abort take as long.
	 */
	private static final int SPANNING_CONNECT_TIMEOUT_MILLIS = 8_000;

	/** A one-part upload whose abort waits on its kernel route's connect, to a silent port. */
	private record PendingAbort(Run run, CompositeDataOperation<DataItem> upload, NicSetLoopback.Blackhole blackhole) {}

	private PendingAbort abortWithAPendingKernelRouteConnect() throws Exception {
		return abortWithAPendingKernelRouteConnect(FIXTURE_CONNECT_TIMEOUT_MILLIS);
	}

	/** As {@link #abortWithAPendingKernelRouteConnect()}, with the driver's network timeout, its connect timeout, set. */
	private PendingAbort abortWithAPendingKernelRouteConnect(final int connectTimeoutMillis) throws Exception {
		assumeTrue(NicSetLoopback.dropsSynsOnAFullAcceptQueue(), "the blackhole needs tcp_abort_on_overflow at 0");
		final var endpoints = stub.listeners(2);
		final var storage = storage(endpoints, nics(2), 2);
		storage.val("net-timeoutMilliSec", connectTimeoutMillis);
		final var driver = NicSetLoopback.driver(storage, false);
		resources.add(driver);
		final var run = NicSetLoopback.started(driver);
		final var blackhole = new AtomicReference<NicSetLoopback.Blackhole>();
		stub.failParts = true;
		stub.failObjectRequest = n -> {
			if (n == 2) {
				onAnotherThread(() -> {
					final var silence = stub.blackhole(0);
					resources.add(silence);
					blackhole.set(silence);
				});
			}
			return false;
		};

		final var upload = multipart("pending", 1);
		assertTrue(run.driver().put(upload));
		// The part's retries run out first, each after its back-off.
		waitFor(() -> run.driver().kernelRouteAbortsPending() == 1, "the abort's connect is pending", 15);
		assertEquals(1, run.driver().activeOpCount(), "the abort holds its permit");
		// The init's and the part attempts' results are out; the upload's own would follow the abort.
		while (run.results().poll() != null) {
			// drained
		}
		assertNotNull(blackhole.get(), "the first endpoint is silent");
		return new PendingAbort(run, upload, blackhole.get());
	}

	private void assertAbortSettledUnsent(final PendingAbort pending) throws Exception {
		final var lifecycle = pending.run().driver().operationLifecycle();
		assertTrue(stub.requests().stream().noneMatch(S3NicSetWorkloadTest::isAbort), () -> "requests: " + stub.requests());
		assertEquals(1, stub.openUploads(), "nothing aborted the upload");
		assertEquals(OperationLifecycleState.UNRESOLVED, lifecycle.stateOf(pending.upload()), () -> "the upload: " + lifecycle.snapshot());
		assertEquals(0, lifecycle.snapshot().inFlight(), () -> "nothing holds the drain: " + lifecycle.snapshot());
		assertNull(pending.run().results().poll(300), "the settled upload publishes no result");
	}

	/**
	 * Runs {@code scenario} as the engine runs one, with 8 operations of 1 KB per context on the
	 * fixture's driver type, and returns each local context's successes and failures by operation
	 * type and concurrency limit, such as {@code CREATE-2}. A step keeps one terminal entry, of the
	 * context that ended last, so the counts are taken as each context unregisters.
	 */
	private static Map<String, List<Long>> runScenario(final List<String> endpoints, final NicSetLoopback.Factory factory,
					final String scenario) throws Exception {
		return runScenario(endpoints, factory, "nic-set-scenario-" + System.nanoTime(), scenario);
	}

	/** As above with step id {@code stepId}; without a {@code factory}, on the shipped {@code s3} driver and no NIC set. */
	static Map<String, List<Long>> runScenario(final List<String> endpoints, final NicSetLoopback.Factory factory,
					final String stepId, final String scenario) throws Exception {
		return runScenario(endpoints, factory, factory == null ? List.of() : nics(2), stepId, scenario, null, null);
	}

	/**
	 * As above on the shipped {@code s3} driver with no NIC set; each step context's own elapsed time,
	 * from its last metrics snapshot, by the same key as its counts, goes to {@code elapsedMillis}.
	 */
	static Map<String, List<Long>> runScenarioTimed(final List<String> endpoints, final String stepId, final String scenario,
					final Map<String, Long> elapsedMillis) throws Exception {
		return runScenario(endpoints, null, List.of(), stepId, scenario, null, elapsedMillis);
	}

	/** As above in the run {@code runId}: a new run id starts its step sequence at 0, so its salt is the one from the step id. */
	static Map<String, List<Long>> runScenarioTimed(final List<String> endpoints, final String stepId, final String scenario,
					final Map<String, Long> elapsedMillis, final long runId) throws Exception {
		return runScenario(endpoints, null, List.of(), stepId, scenario, null, elapsedMillis, runId);
	}

	/**
	 * As above on the shipped {@code s3} driver with no NIC set; each step context's succeeded bytes,
	 * by the same key as its counts, go to {@code bytes}.
	 */
	static Map<String, List<Long>> runScenario(final List<String> endpoints, final String stepId, final String scenario,
					final Map<String, Long> bytes) throws Exception {
		return runScenario(endpoints, null, List.of(), stepId, scenario, bytes, null);
	}

	/** As above on {@code factory}'s drivers and two NICs; each step context's succeeded bytes go to {@code bytes}. */
	static Map<String, List<Long>> runScenario(final List<String> endpoints, final NicSetLoopback.Factory factory,
					final String stepId, final String scenario, final Map<String, Long> bytes) throws Exception {
		return runScenario(endpoints, factory, nics(2), stepId, scenario, bytes, null);
	}

	/**
	 * As above with no NIC set, and {@code replacement} in place of the loaded extension of its id, as
	 * the driver type: a test factory that wraps a shipped one, for example.
	 */
	static Map<String, List<Long>> runScenarioReplacing(final List<String> endpoints, final Extension replacement,
					final String stepId, final String scenario) throws Exception {
		return runScenario(endpoints, replacement, List.of(), stepId, scenario, null, null);
	}

	/** As above with {@code interfaces} as the base config's NIC set, which a sub-load's own value replaces. */
	private static Map<String, List<Long>> runScenario(final List<String> endpoints, final Extension factory,
					final List<String> interfaces, final String stepId, final String scenario, final Map<String, Long> bytes,
					final Map<String, Long> elapsedMillis) throws Exception {
		return runScenario(endpoints, factory, interfaces, stepId, scenario, bytes, elapsedMillis, 778L);
	}

	private static Map<String, List<Long>> runScenario(final List<String> endpoints, final Extension factory,
					final List<String> interfaces, final String stepId, final String scenario, final Map<String, Long> bytes,
					final Map<String, Long> elapsedMillis, final long runId) throws Exception {
		final var root = NicSetLoopback.root(endpoints, interfaces, 1);
		final Config config = ConfigUtil.merge("-", List.of(new BundledDefaultsProvider().config("-", root.schema()), root));
		config.val("run-id", runId);
		config.val("load-step-id", stepId);
		config.val("load-step-idAutoGenerated", false);
		config.val("load-op-limit-count", 8);
		config.val("load-op-weight", 1);
		config.val("item-data-size", "1KB");
		config.val("item-output-path", "/bucket");
		config.val("item-output-delay", 0);
		config.val("item-output-queue-limit", 1_000);
		config.val("output-color", false);
		config.val("storage-driver-type", factory == null ? "s3" : factory.id());
		final var classLoader = Thread.currentThread().getContextClassLoader();
		final List<Extension> extensions = new ArrayList<>(Extension.load(classLoader));
		if (factory != null) {
			extensions.removeIf(extension -> factory.id().equals(extension.id()));
			extensions.add(factory);
		}
		final Map<String, List<Long>> outcomes = new ConcurrentHashMap<>();
		try (final var metrics = new MetricsManagerImpl(ServiceTaskExecutor.VT_EXECUTOR) {
			@Override
			public void unregister(final MetricsContext metricsCtx) {
				super.unregister(metricsCtx);
				if (!(metricsCtx instanceof DistributedMetricsContext) && stepId.equals(metricsCtx.loadStepId())) {
					final var snapshot = metricsCtx.lastSnapshot();
					outcomes.put(metricsCtx.opType() + "-" + metricsCtx.concurrencyLimit(),
									List.of(snapshot.successSnapshot().count(), snapshot.failsSnapshot().count()));
					if (bytes != null) {
						bytes.put(metricsCtx.opType() + "-" + metricsCtx.concurrencyLimit(), snapshot.byteSnapshot().count());
					}
					if (elapsedMillis != null) {
						elapsedMillis.put(metricsCtx.opType() + "-" + metricsCtx.concurrencyLimit(), snapshot.elapsedTimeMillis());
					}
				}
			}
		}) {
			final var engine = ScenarioUtil.scriptEngineByDefault(classLoader);
			assertNotNull(engine, "the default JavaScript engine is available");
			ScenarioUtil.configure(engine, extensions, config, metrics);
			new RunImpl("NIC-set scenario canary", scenario, engine, 778L).run();
		}
		return outcomes;
	}

	private static Path nicPathsFile(final String stepId) throws IOException {
		return Path.of(FileManager.INSTANCE.logFileName(Loggers.NIC_PATHS.getName(), stepId));
	}

	private static Path nicSetFile(final String stepId) throws IOException {
		return Path.of(FileManager.INSTANCE.logFileName(Loggers.NIC_SET.getName(), stepId));
	}

	private static Path eventLoopsFile(final String stepId) throws IOException {
		return Path.of(FileManager.INSTANCE.logFileName(Loggers.EVENT_LOOPS.getName(), stepId));
	}

	private static List<String> names(final JsonNode array) {
		final List<String> out = new ArrayList<>();
		array.forEach(node -> out.add(node.asText()));
		return out;
	}

	/** The file's records by column; no field of these files is quoted. */
	private static List<Map<String, String>> csv(final Path file) throws IOException {
		final var lines = Files.readAllLines(file);
		assertEquals(NicPathsArtifact.HEADER, lines.get(0));
		final var header = lines.get(0).split(",", -1);
		final List<Map<String, String>> records = new ArrayList<>();
		for (final var line : lines.subList(1, lines.size())) {
			final var fields = line.split(",", -1);
			assertEquals(header.length, fields.length, line);
			final Map<String, String> record = new HashMap<>();
			IntStream.range(0, header.length).forEach(i -> record.put(header[i], fields[i]));
			records.add(record);
		}
		return records;
	}

	private static long sum(final List<Map<String, String>> rows, final String context, final String column) {
		return rows.stream().filter(row -> context.equals(row.get("context_index")))
						.mapToLong(row -> Long.parseLong(row.get(column))).sum();
	}

	/**
	 * The Path Pools of the drivers the step started, in creation order. The step client also creates
	 * drivers for its own checks and closes them unstarted, so they never connect.
	 */
	private static List<NicSetConnectionPool> stepPools(final NicSetLoopback.Factory factory) {
		return factory.drivers.stream().map(S3NicSetDriver::connectionPool).filter(Objects::nonNull)
						.filter(pool -> pool.state().stream().flatMap(nic -> nic.paths().stream())
										.anyMatch(path -> path.connectsStarted() > 0))
						.toList();
	}

	/** Two pools apart, each on its NICs with its admission limits, and each with nothing left counted. */
	private static void assertSeparate(final NicSetConnectionPool first, final List<String> firstNics,
					final List<Integer> firstLimits, final NicSetConnectionPool second, final List<String> secondNics,
					final List<Integer> secondLimits) {
		assertNotSame(first, second);
		assertEquals(firstNics, first.state().stream().map(NicSetConnectionPool.NicState::nic).toList());
		assertEquals(secondNics, second.state().stream().map(NicSetConnectionPool.NicState::nic).toList());
		assertEquals(firstLimits, limits(first));
		assertEquals(secondLimits, limits(second));
		for (final var pool : List.of(first, second)) {
			assertEquals(List.of(0, 0), counts(pool));
			assertEquals(0, pool.pendingCount());
		}
	}

	private Run started(final List<String> endpoints, final List<String> interfaces, final int concurrency,
					final boolean verify) throws Exception {
		final var driver = NicSetLoopback.driver(storage(endpoints, interfaces, concurrency), verify);
		resources.add(driver);
		return NicSetLoopback.started(driver);
	}

	private RangeRun rangeRun(final List<String> endpoints, final RangeReadPolicy policy) throws Exception {
		final var run = new RangeRun(storage(endpoints, nics(2), 2), policy, OBJECT_SIZE);
		resources.add(run);
		return run;
	}

	/** Reads {@code count} objects and returns each read's range as a request header, in order. */
	private static List<String> readRanges(final RangeRun run, final String prefix, final int count) throws Exception {
		final List<String> ranges = new ArrayList<>();
		for (var i = 0; i < count; i++) {
			run.read(prefix + i);
			final var result = run.outcome();
			assertEquals(SUCC, result.status(), result::toString);
			final var range = result.selection().range();
			assertEquals(range.length(), result.countBytesDone(), "every byte of the range was received");
			ranges.add(range.requestHeader());
		}
		return ranges;
	}

	/** Puts every operation at once and waits for as many results. */
	private static List<Operation<?>> execute(final Run run, final List<? extends Operation<DataItem>> ops)
					throws InterruptedException {
		for (final var op : ops) {
			assertTrue(run.driver().put(op));
		}
		final List<Operation<?>> results = new ArrayList<>();
		for (var i = 0; i < ops.size(); i++) {
			results.add(run.results().await());
		}
		return results;
	}

	private static List<DataOperation<DataItem>> ops(final OpType type, final String prefix, final int count) {
		return IntStream.range(0, count).mapToObj(i -> dataOp(type, prefix + i)).toList();
	}

	private static CompositeDataOperation<DataItem> multipart(final String name, final int parts) {
		return new CompositeDataOperationImpl<>(0, OpType.CREATE, new DataItemImpl(name, 7, (long) parts * ITEM_SIZE), null,
						"/bucket", CREDENTIAL, null, 0, ITEM_SIZE);
	}

	/**
	 * The upload's own final result, once nothing is in flight: its completion answered, or its
	 * initiation failed, which leaves it no parts.
	 */
	private static Operation<?> awaitUploadOutcome(final Run run, final CompositeDataOperation<DataItem> upload)
					throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		CompositeDataOperation<?> last = null;
		while (System.nanoTime() < deadline) {
			final var result = run.results().poll();
			if (result instanceof CompositeDataOperation<?> composite && composite.item().name().equals(upload.item().name())) {
				last = composite; // a part that ended on another event loop can still be published after it
			} else if (result == null && last != null && (last.allSubOperationsDone() || last.status() != SUCC)
							&& run.driver().activeOpCount() == 0) {
				return last;
			}
		}
		throw new AssertionError("the upload did not finish: " + last + ", status " + (last == null ? null : last.status()));
	}

	/** The upload's own result, once its completion was answered and nothing is in flight. */
	private static Operation<?> awaitUpload(final Run run, final CompositeDataOperation<DataItem> upload)
					throws InterruptedException {
		final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RESULT_TIMEOUT_SECONDS);
		CompositeDataOperation<?> last = null;
		while (System.nanoTime() < deadline) {
			final var result = run.results().poll();
			if (result instanceof CompositeDataOperation<?> composite && composite.item().name().equals(upload.item().name())) {
				last = composite; // a part that ended on another event loop can still be published after it
			} else if (result == null && last != null && last.allSubOperationsDone() && run.driver().activeOpCount() == 0) {
				return last;
			}
		}
		throw new AssertionError("the upload did not finish: " + last);
	}

	private static DeleteRequestOperation batchDelete(final String... keys) {
		final List<DeleteTarget> targets = new ArrayList<>();
		for (final var key : keys) {
			targets.add(new DeleteTarget(new IntegrityManifestDataItem("bucket", key, 0, null)));
		}
		return new DeleteRequestOperationImpl(0, new DeleteRequest("bucket", CREDENTIAL, targets));
	}

	static String phase(final Request request) {
		final var query = request.query() == null ? "" : request.query();
		return request.method() + (query.contains("uploads") ? " init" : query.contains("partNumber=") ? " part" : " complete");
	}

	static boolean isAbort(final Request request) {
		return "DELETE".equals(request.method()) && request.query() != null && request.query().contains("uploadId=");
	}

	/**
	 * Each request went to the endpoint paired with a NIC of {@code pool}, from that NIC's address,
	 * with the configured endpoint as Host.
	 */
	private static void assertOnPaths(final NicSetConnectionPool pool, final List<String> endpoints, final List<Request> requests) {
		final Map<String, String> nicOfEndpoint = new HashMap<>();
		pool.state().forEach(nic -> nic.paths().forEach(path -> nicOfEndpoint.put(path.endpoint(), nic.nic())));
		assertTrue(!requests.isEmpty());
		for (final var request : requests) {
			final var endpoint = endpoints.get(request.listener());
			final var nic = nicOfEndpoint.get(endpoint);
			assertNotNull(nic, () -> endpoint + " has a Path on " + pool.state());
			assertEquals(address(nic), request.source(), () -> request + " left through " + nic);
			assertEquals(endpoint, request.host(), request::toString);
		}
	}

	/** Every attempt ended, its NIC's room and permit came back, and every connection is idle. */
	private static void assertReleased(final Run run) throws InterruptedException {
		final var pool = run.pool();
		waitFor(() -> run.driver().activeOpCount() == 0 && pool.pendingCount() == 0
						&& counts(pool).stream().allMatch(count -> count == 0)
						&& pool.state().stream().allMatch(nic -> nic.open() == nic.idle()),
						"released: " + pool.state() + ", counts " + counts(pool));
		for (final var nic : pool.state()) {
			assertTrue(nic.open() <= nic.openLimit(), nic::toString);
		}
	}

	/** The lifecycle records in {@code file} that name the upload of {@code key} orphaned. */
	private static List<String> orphaned(final Path file, final String key) {
		try {
			return Files.exists(file)
							? Files.readAllLines(file).stream().filter(line -> line.contains("," + key + ",") && line.contains("failed_orphaned"))
											.toList()
							: List.of();
		} catch (final IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/** The attempts on NIC {@code nic}'s rows, its own and its Paths'. */
	private static long attempts(final NicPathRows rows, final int nic) {
		return rows.rows().stream().filter(row -> onNic(row, nic)).mapToLong(NicPathRows.Row::attempts).sum();
	}

	private static boolean onNic(final NicPathRows.Row row, final int nic) {
		return row.nic() != null && row.nic().iface().equals(nics(2).get(nic));
	}

	/** Runs {@code action} on a thread of its own and waits for it, as the stub's handler may not stop its server. */
	private static void onAnotherThread(final Executable action) {
		final var failure = new AtomicReference<Throwable>();
		final var thread = new Thread(() -> {
			try {
				action.execute();
			} catch (final Throwable e) {
				failure.set(e);
			}
		});
		thread.start();
		try {
			thread.join();
		} catch (final InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		if (failure.get() != null) {
			throw new IllegalStateException(failure.get());
		}
	}

	private static long count(final List<Request> requests, final String source, final String method) {
		return requests.stream().filter(request -> source.equals(request.source()) && method.equals(request.method())).count();
	}

	private static Set<Integer> connections(final List<Request> requests, final String source) {
		return requests.stream().filter(request -> source.equals(request.source())).map(Request::port)
						.collect(Collectors.toCollection(HashSet::new));
	}

	private static List<Integer> counts(final NicSetConnectionPool pool) {
		final var admission = pool.admission();
		return IntStream.range(0, admission.size()).map(admission::count).boxed().toList();
	}

	private static List<Integer> limits(final NicSetConnectionPool pool) {
		final var admission = pool.admission();
		return IntStream.range(0, admission.size()).map(admission::limit).boxed().toList();
	}
}

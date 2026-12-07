package com.dell.spt.base.load.step.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.load.step.LoadStep;
import com.dell.spt.base.load.step.PreparationStatus;
import com.dell.spt.base.load.step.PreparationStatus.State;
import com.dell.spt.base.load.step.service.LoadStepService;
import com.dell.spt.base.load.step.service.LoadStepServiceImpl;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.svc.ServiceUtil;
import java.net.ServerSocket;
import java.rmi.ConnectException;
import java.rmi.ConnectIOException;
import java.rmi.NoSuchObjectException;
import java.rmi.RemoteException;
import java.rmi.ServerException;
import java.rmi.UnknownHostException;
import java.rmi.UnmarshalException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 30, unit = TimeUnit.SECONDS)
class AdmissionBarrierTest {

	private final AtomicLong now = new AtomicLong(1_000);
	private final AdmissionBarrier barrier = new AdmissionBarrier(
					"read1", TimeUnit.MINUTES.toNanos(10), "10m", now::get, 1);

	private static PreparationStatus status(final State state, final String phase, final String message) {
		return new PreparationStatus(state, phase, message, TimeUnit.SECONDS.toNanos(9));
	}

	private LoadStep slice(final PreparationStatus status) throws RemoteException {
		final LoadStep slice = mock(LoadStep.class);
		when(slice.preparationStatus(barrier.id())).thenReturn(status);
		when(slice.releasePreparedAdmission(barrier.id())).thenReturn(true);
		return slice;
	}

	@Test
	void releasesEverySliceOnlyWhenAllAreReady() throws Exception {
		final LoadStep entry = slice(status(State.READY, "ready", ""));
		final LoadStep worker = mock(LoadStep.class);
		when(worker.preparationStatus(barrier.id()))
						.thenReturn(status(State.RUNNING, "probing paths", ""))
						.thenReturn(status(State.READY, "ready", ""));
		when(worker.releasePreparedAdmission(barrier.id())).thenReturn(true);
		barrier.arm("entry", entry);
		barrier.arm("198.51.100.12:1099", worker);

		final var millis = barrier.awaitAndRelease();

		verify(entry).startPreparation(eq(barrier.id()), anyLong());
		verify(worker).startPreparation(eq(barrier.id()), anyLong());
		verify(entry).releasePreparedAdmission(barrier.id());
		verify(worker).releasePreparedAdmission(barrier.id());
		verify(entry, never()).fencePreparation(anyLong());
		assertEquals(9_000L, millis.get("entry"));
		assertEquals(9_000L, millis.get("198.51.100.12:1099"));
	}

	@Test
	void aFailedEngineFencesEverySliceAndNamesEachFailure() throws Exception {
		final LoadStep entry = slice(status(State.READY, "ready", ""));
		final LoadStep bad = slice(status(State.FAILED, "probing paths", "no route to 192.0.2.1"));
		barrier.arm("entry", entry);
		barrier.arm("198.51.100.12:1099", bad);

		final var failure = assertThrows(RunTerminalException.class, barrier::awaitAndRelease);

		assertEquals(
						"Step read1 did not start: 1 of 2 engines failed preparation — 198.51.100.12:1099: no route to 192.0.2.1",
						failure.getMessage());
		verify(entry).fencePreparation(barrier.id());
		verify(bad).fencePreparation(barrier.id());
		verify(entry, never()).releasePreparedAdmission(anyLong());
	}

	@Test
	void theDeadlineFencesEverySliceAndNamesWhatIsStillRunning() throws Exception {
		final LoadStep worker = slice(status(State.RUNNING, "pre-warming the pool", ""));
		barrier.arm("198.51.100.12:1099", worker);
		now.addAndGet(TimeUnit.MINUTES.toNanos(11));

		final var failure = assertThrows(RunTerminalException.class, barrier::awaitAndRelease);

		assertEquals(
						"Step read1 did not start: preparation did not finish within 10m (load.step.preparation.timeout) — "
										+ "198.51.100.12:1099: still pre-warming the pool",
						failure.getMessage());
		verify(worker).fencePreparation(barrier.id());
	}

	@Test
	void everyEngineBecomingReadyOnlyAfterTheDeadlineStillFails() throws Exception {
		final LoadStep worker = slice(status(State.READY, "ready", ""));
		barrier.arm("198.51.100.12:1099", worker);
		now.addAndGet(TimeUnit.MINUTES.toNanos(11));

		final var failure = assertThrows(RunTerminalException.class, barrier::awaitAndRelease);

		assertTrue(failure.getMessage().endsWith("every engine became ready only after it"), failure.getMessage());
		verify(worker, never()).releasePreparedAdmission(anyLong());
		verify(worker).fencePreparation(barrier.id());
	}

	@Test
	void aWorkerWithoutTheMethodsIsNamed() throws Exception {
		final String want = "Step read1 did not start: the engine on 198.51.100.12:1099 does not support the admission "
						+ "barrier, which a step with a NIC set needs; run the same SPT image on every host";
		final LoadStep oldBuild = mock(LoadStep.class);
		doThrow(new ServerException(
						"RemoteException occurred in server thread",
						new UnmarshalException("unrecognized method hash: method not supported by remote object")))
						.when(oldBuild).startPreparation(anyLong(), anyLong());
		assertEquals(want, assertThrows(RunTerminalException.class, () -> barrier.arm("198.51.100.12:1099", oldBuild)).getMessage());

		final LoadStep defaultMethod = mock(LoadStep.class);
		doThrow(new RemoteException(LoadStep.NO_ADMISSION_BARRIER)).when(defaultMethod).startPreparation(anyLong(), anyLong());
		assertEquals(want, assertThrows(RunTerminalException.class, () -> barrier.arm("198.51.100.12:1099", defaultMethod)).getMessage());

		barrier.fenceAll();
		verify(oldBuild, never()).fencePreparation(anyLong());
		verify(defaultMethod, never()).fencePreparation(anyLong());
	}

	@Test
	void anotherRemoteFailureWhileArmingIsNotCalledAnOldWorker() throws Exception {
		final LoadStep unreachable = mock(LoadStep.class);
		doThrow(new RemoteException("connection refused")).when(unreachable).startPreparation(anyLong(), anyLong());
		final var failure = assertThrows(RunTerminalException.class, () -> barrier.arm("198.51.100.12:1099", unreachable));
		assertEquals("Step read1 did not start: 198.51.100.12:1099: see the engine log", failure.getMessage());
	}

	@Test
	void aFailedCallToAnEngineQuotesNoExceptionText() throws Exception {
		try (var errors = new ErrorLines()) {
			aFailedCallToAnEngineQuotesNoExceptionText(errors);
		}
	}

	private void aFailedCallToAnEngineQuotesNoExceptionText(final ErrorLines errors) throws Exception {
		final String node = "198.51.100.12:1099";
		final var refused = new java.rmi.ConnectException("Connection refused to host: 198.51.100.12");
		final var internal = new ServerException(
						"RemoteException occurred in server thread", new IllegalStateException("boom 192.0.2.7 token=abc"));

		final LoadStep refusesArm = mock(LoadStep.class);
		doThrow(refused).when(refusesArm).startPreparation(anyLong(), anyLong());
		assertEquals("Step read1 did not start: " + node + ": the engine could not be reached",
						assertThrows(RunTerminalException.class, () -> barrier.arm(node, refusesArm)).getMessage());
		final LoadStep failsArm = mock(LoadStep.class);
		doThrow(internal).when(failsArm).startPreparation(anyLong(), anyLong());
		assertSeeTheLog("Step read1 did not start: " + node + ": see the engine log",
						assertThrows(RunTerminalException.class, () -> barrier.arm(node, failsArm)), node);
		errors.await("read1", node, "could not arm", "boom 192.0.2.7");

		for (final RemoteException thrown : List.<RemoteException> of(refused, internal)) {
			final var statusBarrier = new AdmissionBarrier("read1", TimeUnit.MINUTES.toNanos(10), "10m", now::get, 1);
			final LoadStep worker = mock(LoadStep.class);
			when(worker.preparationStatus(statusBarrier.id())).thenThrow(thrown);
			statusBarrier.arm(node, worker);
			final var failure = assertThrows(RunTerminalException.class, statusBarrier::awaitAndRelease);
			assertSeeTheLog("Step read1 did not start: " + node + ": " + publicCause(thrown), failure, node);
			errors.await("read1", node, "preparation status", thrown == internal ? "boom 192.0.2.7" : "Connection refused");

			final var releaseBarrier = new AdmissionBarrier("read1", TimeUnit.MINUTES.toNanos(10), "10m", now::get, 1);
			final LoadStep unreleased = mock(LoadStep.class);
			when(unreleased.preparationStatus(releaseBarrier.id())).thenReturn(status(State.READY, "ready", ""));
			when(unreleased.releasePreparedAdmission(releaseBarrier.id())).thenThrow(thrown);
			releaseBarrier.arm(node, unreleased);
			final var stopped = assertThrows(RunTerminalException.class, releaseBarrier::awaitAndRelease);
			assertSeeTheLog(
							"Step read1 stopped: admission could not be released on " + node + ": " + publicCause(thrown), stopped, node);
			errors.await("read1", node, "could not release", thrown == internal ? "boom 192.0.2.7" : "Connection refused");
		}
	}

	@Test
	void aTypedFailureFromAnEngineKeepsItsPublicMessage() throws Exception {
		final var typed = new RunTerminalException(
						com.dell.spt.base.integrity.IntegrityTerminalException.Category.INPUT, "items file line 7 is blank", null);
		final LoadStep worker = mock(LoadStep.class);
		doThrow(new ServerException("RemoteException occurred in server thread", new RemoteException("nested", typed)))
						.when(worker).startPreparation(anyLong(), anyLong());
		assertEquals("Step read1 did not start: 198.51.100.12:1099: items file line 7 is blank",
						assertThrows(RunTerminalException.class, () -> barrier.arm("198.51.100.12:1099", worker)).getMessage());
	}

	/** The ERROR lines of the errors logger while it is open; the engine's loggers are asynchronous. */
	private static final class ErrorLines extends AbstractAppender implements AutoCloseable {
		private final List<String> messages = new CopyOnWriteArrayList<>();
		private final org.apache.logging.log4j.core.Logger errors = LoggerContext.getContext(false).getLogger(Loggers.ERR.getName());
		private final Level level = errors.getLevel();

		ErrorLines() {
			super("admissionBarrierErrors", null, null, true, Property.EMPTY_ARRAY);
			start();
			errors.addAppender(this);
			errors.setLevel(Level.ERROR);
		}

		@Override
		public void append(final LogEvent event) {
			if (Level.ERROR.equals(event.getLevel())) {
				messages.add(event.getMessage().getFormattedMessage());
			}
		}

		/** Waits for one ERROR line holding every part. */
		void await(final String... parts) throws InterruptedException {
			final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
			while (messages.stream().noneMatch(message -> List.of(parts).stream().allMatch(message::contains))) {
				assertTrue(System.nanoTime() < deadline, "no ERROR line with " + List.of(parts) + " in " + messages);
				Thread.sleep(5);
			}
		}

		@Override
		public void close() {
			errors.removeAppender(this);
			errors.setLevel(level);
			stop();
		}
	}

	private static String publicCause(final RemoteException thrown) {
		return thrown instanceof java.rmi.ConnectException ? "the engine could not be reached" : "see the engine log";
	}

	private static void assertSeeTheLog(final String want, final RunTerminalException failure, final String node) {
		assertEquals(want, failure.getMessage());
		for (final String leak : List.of("boom", "192.0.2.7", "token", "RemoteException", "Connection refused")) {
			assertFalse(failure.getMessage().contains(leak), failure.getMessage());
		}
		assertTrue(failure.getMessage().contains(node), failure.getMessage());
	}

	@Test
	void aWorkerFencedAtItsOwnDeadlineIsReportedAsTheDeadlineWithItsPhase() throws Exception {
		final LoadStep worker = slice(status(State.FENCED, "probing paths", PreparationStatus.DEADLINE_MESSAGE));
		barrier.arm("198.51.100.12:1099", worker);

		final var failure = assertThrows(RunTerminalException.class, barrier::awaitAndRelease);

		assertEquals(
						"Step read1 did not start: preparation did not finish within 10m (load.step.preparation.timeout) — "
										+ "198.51.100.12:1099: still probing paths",
						failure.getMessage());
	}

	@Test
	void aSliceThatCannotBeReleasedStopsTheStep() throws Exception {
		final LoadStep good = slice(status(State.READY, "ready", ""));
		final LoadStep refuses = slice(status(State.READY, "ready", ""));
		when(refuses.releasePreparedAdmission(barrier.id())).thenReturn(false);
		final LoadStep unreachable = slice(status(State.READY, "ready", ""));
		when(unreachable.releasePreparedAdmission(barrier.id())).thenThrow(new RemoteException("connection refused"));
		barrier.arm("entry", good);
		barrier.arm("198.51.100.12:1099", refuses);

		final var failure = assertThrows(RunTerminalException.class, barrier::awaitAndRelease);
		assertEquals(
						"Step read1 stopped: admission could not be released on 198.51.100.12:1099: its preparation was fenced",
						failure.getMessage());
		verify(good).fencePreparation(barrier.id());

		final AdmissionBarrier second = new AdmissionBarrier("read1", TimeUnit.MINUTES.toNanos(10), "10m", now::get, 1);
		final LoadStep other = mock(LoadStep.class);
		when(other.preparationStatus(second.id())).thenReturn(status(State.READY, "ready", ""));
		when(other.releasePreparedAdmission(second.id())).thenThrow(new RemoteException("connection refused"));
		second.arm("198.51.100.13:1099", other);
		final var thrown = assertThrows(RunTerminalException.class, second::awaitAndRelease);
		assertTrue(thrown.getMessage().startsWith("Step read1 stopped: admission could not be released on 198.51.100.13:1099"),
						thrown.getMessage());
	}

	@Test
	void anInterruptFencesEverySlice() throws Exception {
		final LoadStep worker = slice(status(State.RUNNING, "probing paths", ""));
		barrier.arm("198.51.100.12:1099", worker);
		Thread.currentThread().interrupt();
		assertThrows(InterruptedException.class, barrier::awaitAndRelease);
		verify(worker).fencePreparation(barrier.id());
	}

	@Test
	void aSliceThatCannotBeFencedDoesNotStopTheOthersBeingFenced() throws Exception {
		final LoadStep unreachable = slice(status(State.FAILED, "starting", "gone"));
		doThrow(new RemoteException("connection refused")).when(unreachable).fencePreparation(anyLong());
		final LoadStep other = slice(status(State.READY, "ready", ""));
		barrier.arm("198.51.100.12:1099", unreachable);
		barrier.arm("198.51.100.13:1099", other);
		assertThrows(RunTerminalException.class, barrier::awaitAndRelease);
		verify(other).fencePreparation(barrier.id());
	}

	@Test
	void itemDistributionRunsWithinTheDeadlineAndIsFencedAtIt() throws Exception {
		final var quick = new AdmissionBarrier("read1", TimeUnit.MINUTES.toNanos(1), "1m");
		final var ran = new AtomicBoolean();
		quick.distribute(() -> ran.set(true));
		assertTrue(ran.get());

		final var slow = new AdmissionBarrier("read1", TimeUnit.MILLISECONDS.toNanos(50), "50ms");
		final var interrupted = new CountDownLatch(1);
		final var failure = assertThrows(RunTerminalException.class, () -> slow.distribute(() -> {
			try {
				TimeUnit.MINUTES.sleep(1);
			} catch (final InterruptedException e) {
				interrupted.countDown();
			}
		}));
		assertEquals(
						"Step read1 did not start: preparation did not finish within 50ms (load.step.preparation.timeout) — "
										+ "entry: still distributing items",
						failure.getMessage());
		assertTrue(interrupted.await(10, TimeUnit.SECONDS), "a late distribution is interrupted, so it writes no more");
	}

	@Test
	void aFailingDistributionFailsWithItsOwnException() {
		final var boom = new IllegalArgumentException("bad list");
		assertEquals(boom, assertThrows(IllegalArgumentException.class, () -> barrier.distribute(() -> {
			throw boom;
		})));
		assertFalse(Thread.currentThread().isInterrupted());
	}

	/** The barrier's four calls and their record cross real RMI, as they do to a worker. */
	@Test
	void theBarrierReachesAWorkerThroughRealRmi() throws Exception {
		final LoadStep worker = mock(LoadStep.class);
		when(worker.loadStepId()).thenReturn("real-rmi-barrier");
		final var barrierOverRmi = new AdmissionBarrier("read1", TimeUnit.MINUTES.toNanos(10), "10m", System::nanoTime, 1);
		when(worker.preparationStatus(barrierOverRmi.id()))
						.thenReturn(new PreparationStatus(State.RUNNING, "probing paths", "", 5))
						.thenReturn(new PreparationStatus(State.READY, "ready", "", TimeUnit.SECONDS.toNanos(2)));
		when(worker.releasePreparedAdmission(barrierOverRmi.id())).thenReturn(true);
		withRealService(worker, remote -> {
			barrierOverRmi.arm("127.0.0.1:1099", remote);
			final var millis = barrierOverRmi.awaitAndRelease();
			assertEquals(2_000L, millis.get("127.0.0.1:1099"));
			verify(worker).startPreparation(eq(barrierOverRmi.id()), anyLong());
			verify(worker).releasePreparedAdmission(barrierOverRmi.id());
		});
	}

	@Test
	void aFailureAndItsFenceCrossRealRmi() throws Exception {
		final LoadStep worker = mock(LoadStep.class);
		when(worker.loadStepId()).thenReturn("real-rmi-barrier-failure");
		final var barrierOverRmi = new AdmissionBarrier("read1", TimeUnit.MINUTES.toNanos(10), "10m", System::nanoTime, 1);
		when(worker.preparationStatus(barrierOverRmi.id()))
						.thenReturn(new PreparationStatus(State.FAILED, "probing paths", "no route", 5));
		withRealService(worker, remote -> {
			barrierOverRmi.arm("127.0.0.1:1099", remote);
			final var failure = assertThrows(RunTerminalException.class, barrierOverRmi::awaitAndRelease);
			assertEquals(
							"Step read1 did not start: 1 of 1 engines failed preparation — 127.0.0.1:1099: no route",
							failure.getMessage());
			verify(worker).fencePreparation(barrierOverRmi.id());
		});
	}

	@Test
	void aWorkerStepWithoutTheMethodsIsNamedThroughRealRmi() throws Exception {
		final LoadStep worker = mock(LoadStep.class);
		when(worker.loadStepId()).thenReturn("real-rmi-barrier-old");
		doThrow(new RemoteException(LoadStep.NO_ADMISSION_BARRIER)).when(worker).startPreparation(anyLong(), anyLong());
		withRealService(worker, remote -> {
			final var failure = assertThrows(RunTerminalException.class, () -> barrier.arm("127.0.0.1:1099", remote));
			assertTrue(failure.getMessage().contains("does not support the admission barrier"), failure.getMessage());
		});
	}

	@FunctionalInterface
	private interface RemoteAction {
		void run(LoadStepService remote) throws Exception;
	}

	private static void withRealService(final LoadStep local, final RemoteAction action) throws Exception {
		final String originalHost = System.getProperty("java.rmi.server.hostname");
		System.setProperty("java.rmi.server.hostname", "127.0.0.1");
		LoadStepServiceImpl service = null;
		try {
			final int port;
			try (ServerSocket socket = new ServerSocket(0)) {
				socket.setReuseAddress(true);
				port = socket.getLocalPort();
			}
			service = LoadStepClientBaseTest.newRealDurationService(local, port);
			action.run(ServiceUtil.resolve("127.0.0.1", port, service.name(), LoadStepService.class));
		} finally {
			if (service != null && !service.isClosed()) {
				service.close();
			}
			ServiceUtil.shutdown();
			if (originalHost == null) {
				System.clearProperty("java.rmi.server.hostname");
			} else {
				System.setProperty("java.rmi.server.hostname", originalHost);
			}
		}
	}

	@Test
	void anUnreachableEngineIsSaidSoAloneAndAsTheCauseOfARemoteException() {
		final List<Throwable> unreachable = List.of(
						new ConnectException("refused"),
						new ConnectIOException("i/o"),
						new UnknownHostException("host"),
						new NoSuchObjectException("gone"));
		for (final var cause : unreachable) {
			final var name = cause.getClass().getSimpleName();
			assertEquals("the engine could not be reached", AdmissionBarrier.publicCause(cause), name);
			assertEquals("the engine could not be reached",
							AdmissionBarrier.publicCause(new RemoteException("wrapper", cause)), name + " in a RemoteException");
		}
	}

	@Test
	void aTypedFailureIsSaidBeforeAnUnreachableEngine() {
		final var typed = new RunTerminalException(IntegrityTerminalException.Category.EXECUTION,
						"target bucket is missing", new ConnectException("refused"));
		assertEquals("target bucket is missing", AdmissionBarrier.publicCause(new RemoteException("wrapper", typed)));
	}

	@Test
	void aRemoteExceptionWithoutAnAnswerPointsToTheLogAndQuotesNoText() {
		final var cause = AdmissionBarrier.publicCause(new RemoteException("internal detail"));
		assertEquals("see the engine log", cause);
		assertFalse(cause.contains("internal detail"));
	}
}

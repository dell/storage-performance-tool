package com.dell.spt.base.load.step.client;

import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.dell.spt.base.config.TestConfigBuilder;
import com.dell.spt.base.load.step.LoadStep;
import com.dell.spt.base.load.step.client.metrics.MetricsAggregator;
import com.dell.spt.base.metrics.MetricsManager;
import com.dell.spt.base.metrics.context.MetricsContext;
import com.github.akurilov.confuse.Config;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.stubbing.Answer;

/**
 * A step slice whose shutdown fails, as a local slice whose context's drain or storage driver shutdown
 * throws, does not cost the step its close; and a stop stage that fails does not cost the stop its
 * metrics output. The slices are mocks: slice 0 stands for the entry's own, slices 1 and 2 for two
 * workers'.
 */
@Timeout(60)
class StopFailureStillClosesTest {

	private final Config config = TestConfigBuilder.config();
	private final MetricsManager metricsMgr = mock(MetricsManager.class);
	private final List<LoadStep> slices = new ArrayList<>();
	private final List<TestLoadStepClient> clients = new ArrayList<>();

	@BeforeEach
	void configure() {
		config.val("load-op-type", "noop");
		config.val("item-data-input-compressibility", 0.0);
		config.val("item-data-dedupable", false);
		config.val("item-data-verify", false);
	}

	/**
	 * Disarms the failures a test injected and closes each client it made, even when the test failed
	 * before it disarmed one itself. A client left registered whose close throws an InterruptedException
	 * fails the {@code DaemonBase.closeAll()} of a later test class in the same JVM. One client's failed
	 * close does not stop the others' closes; the first failure is thrown, the rest suppressed under it.
	 */
	@AfterEach
	void closeClients() throws Throwable {
		Thread.interrupted();
		Throwable failure = null;
		try {
			for (var i = 0; i < slices.size(); i++) {
				reset(slices.get(i));
				stubName(slices.get(i), i);
			}
			for (final TestLoadStepClient client : clients) {
				try {
					list(client, "itemTimingMetricsOutputFileAggregators").clear();
					list(client, "operationLifecycleAggregators").clear();
					list(client, "itemOutputFileAggregators").clear();
					metricsAggregatorField().set(client, null);
					client.close();
					assertTrue(client.isClosed(), "the test's client is closed after it");
				} catch (final Throwable e) {
					if (failure == null) {
						failure = e;
					} else {
						failure.addSuppressed(e);
					}
				}
			}
		} finally {
			Thread.interrupted();
		}
		if (failure != null) {
			throw failure;
		}
	}

	@Test
	void aSliceWhoseShutdownThrowsStillLetsTheStepStopAndCloseEverySlice() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		doThrow(new IllegalStateException("injected: the context's driver shutdown failed"))
						.when(slices.get(1)).shutdown();
		final AtomicInteger timingCloses = new AtomicInteger();
		final AtomicInteger lifecycleCloses = new AtomicInteger();
		final AtomicInteger itemOutputCloses = new AtomicInteger();
		list(client, "itemTimingMetricsOutputFileAggregators").add((AutoCloseable) timingCloses::incrementAndGet);
		list(client, "operationLifecycleAggregators").add((AutoCloseable) lifecycleCloses::incrementAndGet);
		list(client, "itemOutputFileAggregators").add((AutoCloseable) itemOutputCloses::incrementAndGet);

		client.close();

		for (final LoadStep slice : slices) {
			verify(slice, times(1)).shutdown();
			verify(slice, times(1)).close();
		}
		verify(slices.get(0), times(1)).stop();
		verify(slices.get(2), times(1)).stop();
		assertEquals(1, timingCloses.get(), "the timing aggregator is closed");
		assertEquals(1, lifecycleCloses.get(), "the operation lifecycle aggregator is closed");
		assertEquals(1, itemOutputCloses.get(), "the item output aggregator is closed");
		assertTrue(client.isClosed(), "the step ends closed");
	}

	@Test
	void anErrorFromASlicesShutdownStillPropagates() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		final AssertionError error = new AssertionError("injected");
		doThrow(error).when(slices.get(1)).shutdown();

		assertSame(error, assertThrows(AssertionError.class, client::doShutdown));
	}

	@Test
	void anInterruptFromASlicesShutdownStillPropagates() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		doAnswer(invocation -> {
			throw new InterruptedException("injected");
		}).when(slices.get(1)).shutdown();

		assertInstanceOf(InterruptedException.class, assertThrows(Throwable.class, client::doShutdown));
	}

	@Test
	void anInterruptedSliceStopEndsTheStopBeforeItsOutputAndTheClosesStopWritesIt() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		final MetricsContext<?> context = mock(MetricsContext.class);
		client.addMetricsContextForTest(context);
		final AtomicInteger sliceStops = new AtomicInteger();
		doAnswer(invocation -> {
			if (sliceStops.incrementAndGet() == 1) {
				throw new InterruptedException("injected: stopped");
			}
			return invocation.getMock();
		}).when(slices.get(1)).stop();
		final AtomicInteger timingCloses = new AtomicInteger();
		list(client, "itemTimingMetricsOutputFileAggregators").add((AutoCloseable) timingCloses::incrementAndGet);

		assertInstanceOf(InterruptedException.class, assertThrows(Throwable.class, client::close));

		assertFalse(Thread.interrupted(), "the thrown InterruptedException carries the stop, as before");
		assertEquals(0, timingCloses.get(), "no output stage runs before the slices have stopped");
		verify(metricsMgr, never()).unregister(context);
		assertFalse(client.isClosed());

		client.close();

		assertEquals(1, timingCloses.get(), "the close's stop closes the timing aggregator");
		verify(metricsMgr, times(1)).unregister(context);
		assertTrue(client.isClosed(), "the step ends closed");
	}

	@Test
	void aFailedStopStageStillWritesTheMetricsOutputAndThrowsTheFirstFailure() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		final MetricsContext<?> context = mock(MetricsContext.class);
		client.addMetricsContextForTest(context);
		final IllegalStateException first = new IllegalStateException("injected: metrics aggregator stop");
		final MetricsAggregator aggregator = mock(MetricsAggregator.class);
		doThrow(first).when(aggregator).stop();
		final Field field = metricsAggregatorField();
		field.set(client, aggregator);
		final InterruptedException later = new InterruptedException("injected: interrupted");
		final AtomicInteger timingCloses = new AtomicInteger();
		list(client, "itemTimingMetricsOutputFileAggregators").add((AutoCloseable) () -> {
			timingCloses.incrementAndGet();
			throw later;
		});

		final RuntimeException stop = assertThrows(RuntimeException.class, client::doStop);
		field.set(client, null);

		assertSame(first, stop);
		assertEquals(List.of(later), List.of(first.getSuppressed()));
		assertEquals(1, timingCloses.get(), "the stage after the failed one still runs");
		verify(metricsMgr, times(1)).unregister(context);
		assertTrue(Thread.interrupted(), "the stop request under the first failure sets the interrupt flag");
	}

	@Test
	void anInterruptedTimingAggregatorCloseStillWritesTheMetricsOutput() throws Exception {
		// Unlike an interrupted slice stop, the slices have stopped here.
		final TestLoadStepClient client = clientWithThreeSlices();
		final MetricsContext<?> context = mock(MetricsContext.class);
		client.addMetricsContextForTest(context);
		list(client, "itemTimingMetricsOutputFileAggregators").add((AutoCloseable) () -> {
			throw new InterruptedException("injected: interrupted");
		});

		final Throwable stop = assertThrows(Throwable.class, client::doStop);

		assertTrue(stop instanceof InterruptedException, String.valueOf(stop));
		verify(metricsMgr, times(1)).unregister(context);
		assertFalse(Thread.interrupted(), "the thrown InterruptedException carries the stop itself");
	}

	@Test
	void aLaterStageFailureIsSuppressedUnderTheFirstAndNeverUnderItself() {
		final IllegalStateException first = new IllegalStateException("first");
		final IllegalStateException second = new IllegalStateException("second");

		final var failures = new LoadStepClientBase.StopFailures();
		failures.run(() -> {
			throw first;
		});
		failures.run(() -> {});
		failures.run(() -> {
			throw first;
		});
		failures.run(() -> {
			throw second;
		});

		assertSame(first, failures.first());
		assertEquals(List.of(second), List.of(first.getSuppressed()));
		assertSame(first, assertThrows(IllegalStateException.class, failures::throwFirst));
		assertFalse(Thread.interrupted(), "no stop request was collected");
	}

	@Test
	void aStepStopReturnsOnlyAfterEverySliceStopHasReturnedWhenOneSliceStopIsInterrupted() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		final AtomicInteger returned = new AtomicInteger();
		final AtomicBoolean siblingInterrupted = new AtomicBoolean();
		doAnswer(invocation -> {
			Thread.currentThread().interrupt();
			throw new InterruptedException("injected: stopped");
		}).when(slices.get(1)).stop();
		doAnswer(slowReturn(returned, siblingInterrupted)).when(slices.get(0)).stop();
		doAnswer(slowReturn(returned, siblingInterrupted)).when(slices.get(2)).stop();

		assertInstanceOf(InterruptedException.class, assertThrows(Throwable.class, client::close));

		assertEquals(2, returned.get(), "both sibling stops have returned when the step stop throws");
		assertFalse(siblingInterrupted.get(), "a sibling's stop does not start with the interrupt set");
	}

	@Test
	void aShutdownReturnsOnlyAfterEverySliceShutdownHasReturnedWhenOneSliceShutdownIsInterrupted() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		final AtomicInteger returned = new AtomicInteger();
		final AtomicBoolean siblingInterrupted = new AtomicBoolean();
		doAnswer(invocation -> {
			Thread.currentThread().interrupt();
			throw new InterruptedException("injected: stopped");
		}).when(slices.get(1)).shutdown();
		doAnswer(slowReturn(returned, siblingInterrupted)).when(slices.get(0)).shutdown();
		doAnswer(slowReturn(returned, siblingInterrupted)).when(slices.get(2)).shutdown();

		assertInstanceOf(InterruptedException.class, assertThrows(Throwable.class, client::doShutdown));

		assertEquals(2, returned.get(), "both sibling shutdowns have returned when the shutdown throws");
		assertFalse(siblingInterrupted.get(), "a sibling's shutdown does not start with the interrupt set");
	}

	@Test
	void aShutdownReturnsOnlyAfterEverySliceShutdownHasReturnedWhenOneSliceShutdownFails() throws Exception {
		final TestLoadStepClient client = clientWithThreeSlices();
		final AtomicInteger returned = new AtomicInteger();
		final AssertionError error = new AssertionError("injected");
		doThrow(error).when(slices.get(1)).shutdown();
		doAnswer(slowReturn(returned, new AtomicBoolean())).when(slices.get(0)).shutdown();
		doAnswer(slowReturn(returned, new AtomicBoolean())).when(slices.get(2)).shutdown();

		assertSame(error, assertThrows(AssertionError.class, client::doShutdown));

		assertEquals(2, returned.get(), "both sibling shutdowns have returned when the shutdown throws");
	}

	@Test
	void aSiblingCallAfterAnInterruptedCallDoesNotStartInterrupted() throws Exception {
		final LoadStep failing = mock(LoadStep.class);
		final List<LoadStep> sliceList = List.of(mock(LoadStep.class), failing, mock(LoadStep.class));
		final AtomicBoolean failed = new AtomicBoolean();
		final List<Sibling> siblings = new ArrayList<>();
		final Consumer<LoadStep> call = slice -> {
			if (slice == failing) {
				failed.set(true);
				Thread.currentThread().interrupt();
				throwUnchecked(new InterruptedException("injected: stopped"));
			}
			siblings.add(new Sibling(failed.get(), Thread.currentThread().isInterrupted()));
		};
		final AtomicReference<Throwable> thrown = new AtomicReference<>();
		final AtomicBoolean flagAfter = new AtomicBoolean();
		onOneWorker(() -> {
			try {
				LoadStepClientBase.forEachSliceInParallel(sliceList.stream(), call);
			} catch (final Throwable e) {
				thrown.set(e);
				flagAfter.set(Thread.interrupted());
			}
		});

		assertTrue(siblings.stream().anyMatch(Sibling::failedBefore), "a sibling call ran after the failure");
		assertTrue(siblings.stream().noneMatch(Sibling::interruptedAtEntry), "no sibling call started interrupted");
		assertInstanceOf(InterruptedException.class, thrown.get());
		assertFalse(flagAfter.get(), "the caller's flag is clear after the failure is caught");
	}

	@Test
	void aSuppressedInterruptRestoresTheStopRequestOnTheThrownError() throws Exception {
		final LoadStep errorSlice = mock(LoadStep.class);
		final LoadStep interruptedSlice = mock(LoadStep.class);
		final List<LoadStep> sliceList = List.of(interruptedSlice, errorSlice);
		final AssertionError error = new AssertionError("injected");
		final InterruptedException interrupt = new InterruptedException("injected: stopped");
		final List<LoadStep> calls = new ArrayList<>();
		final Consumer<LoadStep> call = slice -> {
			calls.add(slice);
			if (slice == errorSlice) {
				throw error;
			}
			throwUnchecked(interrupt);
		};
		final AtomicReference<Throwable> thrown = new AtomicReference<>();
		final AtomicBoolean flagAfter = new AtomicBoolean();
		onOneWorker(() -> {
			try {
				LoadStepClientBase.forEachSliceInParallel(sliceList.stream(), call);
			} catch (final Throwable e) {
				thrown.set(e);
				flagAfter.set(Thread.interrupted());
			}
		});

		assertEquals(List.of(errorSlice, interruptedSlice), calls, "the Error's call runs before the interrupted one");
		assertSame(error, thrown.get());
		assertEquals(List.of(interrupt), List.of(error.getSuppressed()));
		assertTrue(flagAfter.get(), "the suppressed stop request sets the caller's flag again");
	}

	private static void onOneWorker(final Runnable task) throws Exception {
		final var pool = new ForkJoinPool(1);
		try {
			pool.submit(task).get();
		} finally {
			pool.shutdown();
		}
	}

	private record Sibling(boolean failedBefore, boolean interruptedAtEntry) {}

	private static Answer<Object> slowReturn(final AtomicInteger returned, final AtomicBoolean interrupted) {
		return invocation -> {
			if (Thread.currentThread().isInterrupted()) {
				interrupted.set(true);
			}
			Thread.sleep(200);
			returned.incrementAndGet();
			return invocation.getMock();
		};
	}

	private TestLoadStepClient clientWithThreeSlices() throws Exception {
		final TestLoadStepClient client = new TestLoadStepClient(config, List.of(), List.of(), metricsMgr);
		clients.add(client);
		final List<LoadStep> own = new ArrayList<>();
		for (var i = 0; i < 3; i++) {
			final LoadStep slice = mock(LoadStep.class);
			stubName(slice, slices.size());
			slices.add(slice);
			own.add(slice);
		}
		list(client, "stepSlices").addAll(own);
		final List<Object> addrs = list(client, "stepSliceNodeAddrs");
		addrs.add(null);
		addrs.add("127.0.0.1:1");
		addrs.add("127.0.0.1:2");
		final Field started = LoadStepClientBase.class.getDeclaredField("startedSliceCount");
		started.setAccessible(true);
		started.setInt(client, 3);
		return client;
	}

	private static void stubName(final LoadStep slice, final int index) throws Exception {
		final String name = "slice-" + index;
		when(slice.loadStepId()).thenReturn(name);
		when(slice.toString()).thenReturn(name);
	}

	private static Field metricsAggregatorField() throws Exception {
		final Field field = LoadStepClientBase.class.getDeclaredField("metricsAggregator");
		field.setAccessible(true);
		return field;
	}

	@SuppressWarnings("unchecked")
	private static List<Object> list(final LoadStepClientBase<?> client, final String name) throws Exception {
		final Field field = LoadStepClientBase.class.getDeclaredField(name);
		field.setAccessible(true);
		return (List<Object>) field.get(client);
	}
}

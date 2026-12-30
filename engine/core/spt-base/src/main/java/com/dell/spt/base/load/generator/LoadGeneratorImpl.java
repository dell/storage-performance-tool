package com.dell.spt.base.load.generator;

import static com.dell.spt.base.Constants.KEY_CLASS_NAME;
import static com.dell.spt.base.Constants.TASK_STOP_WAIT_SECONDS;
import static com.dell.spt.base.Exceptions.throwUncheckedIfInterrupted;
import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;

import com.dell.spt.base.concurrent.ServiceTaskExecutor;
import com.dell.spt.base.concurrent.TaskBase;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.TransferConvertBuffer;
import com.dell.spt.base.item.io.RemainingItemCountInput;
import com.dell.spt.base.item.io.TerminalItemInputException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.data.DataOperationImpl;
import com.dell.spt.base.item.op.OperationAssembler;
import com.dell.spt.base.item.op.OperationAssemblyResult;
import com.dell.spt.base.item.op.OperationAssemblyStopReason;
import com.dell.spt.base.item.op.OperationsBuilder;
import com.dell.spt.base.item.op.OperationsBuilderAssembler;
import com.dell.spt.base.item.op.deletion.DeleteRequestAssembler;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.load.lifecycle.OperationLifecycleState;
import com.dell.spt.base.load.lifecycle.OperationLifecycleTracker;
import com.dell.spt.base.load.step.DurationTime;
import com.github.akurilov.commons.collection.CircularArrayBuffer;
import com.github.akurilov.commons.collection.CircularBuffer;
import com.github.akurilov.commons.concurrent.throttle.IndexThrottle;
import com.github.akurilov.commons.concurrent.throttle.Throttle;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.file.FileInput;
import com.github.akurilov.commons.io.Output;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import com.dell.spt.base.item.op.data.range.RangeReadOperation;
import com.dell.spt.base.item.op.data.range.RangeReadAttempt;
import com.dell.spt.base.item.op.data.range.RangeReadCirculation;
import com.dell.spt.base.load.generator.range.RangeReadAdmission;
import java.util.ConcurrentModificationException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.ThreadContext;

/** Created by kurila on 11.07.16. */
public class LoadGeneratorImpl<I extends Item, O extends Operation<I>> extends TaskBase
				implements LoadGenerator<I, O> {

	private static final String CLS_NAME = LoadGeneratorImpl.class.getSimpleName();

	private static final class IdentityKey<T> {
		private final T value;
		private final int hashCode;

		private IdentityKey(final T value) {
			this.value = value;
			this.hashCode = System.identityHashCode(value);
		}

		@Override
		public boolean equals(final Object obj) {
			return obj instanceof IdentityKey<?> other && value == other.value;
		}

		@Override
		public int hashCode() {
			return hashCode;
		}
	}

	private record SchedulingExhaustion(long observedAtNanos) {}

	private final AtomicBoolean recycleQueueFullState = new AtomicBoolean(false);
	private volatile boolean itemInputFinishFlag = false;
	private volatile boolean opInputFinishFlag = false;
	private volatile boolean outputFinishFlag = false;

	private final Input<I> itemInput;
	private final OperationAssembler<I, O> opAssembler;
	private final int originIndex;
	private final Object[] throttles;
	// The weight cycle this generator shares with others; null outside a weighted step.
	private final RetiringWeightsThrottle weightCycle;
	private final Output<O> opOutput;
	private final Lock inputLock = new ReentrantLock();
	private final int batchSize;
	private final long countLimit;
	/** The most recycled reads {@link #pollReads} takes under one hold of the admission lock. */
	static final int RECYCLED_READS_PER_LOCK = 64;
	private final boolean fileRead;
	// Swapped under admissionLock at file-read recovery. The dry check reads it without the lock.
	private volatile Queue<O> recycleQueue;
	private final int recycleQueueCapacity;
	private final AtomicInteger recycleQueueSize = new AtomicInteger();

	// load-op-retry redispatches: deliberately a *separate* queue from recycleQueue above,
	// drained unconditionally on every doWork() iteration regardless of countLimit/
	// itemInputFinishFlag state. See LoadGenerator#retry's javadoc for why a retry must not
	// be gated by (or count against) load-op-limit-count the way recycleQueue's true
	// recycle-mode contents deliberately are.
	private static final class RetryEntry<T> {
		final T operation;
		final RangeReadCirculation circulation;
		final RangeReadAttempt attempt;

		RetryEntry(T operation, RangeReadCirculation circulation, RangeReadAttempt attempt) {
			this.operation = operation;
			this.circulation = circulation;
			this.attempt = attempt;
		}
	}

	private final Queue<RetryEntry<O>> retryQueue = new ConcurrentLinkedQueue<>();
	// Access only under admissionLock; includes polled range entries until handoff returns.
	private Set<RetryEntry<O>> retainedRetries;
	private final boolean recycleFlag;
	// See the retryFlag constructor javadoc: only controls the countLimit self-stop below.
	private final boolean retryFlag;
	private final boolean shuffleFlag;
	private final Random rnd;
	private final String name;
	private final ThreadLocal<CircularBuffer<O>> threadLocalOpBuff;
	private final ThreadLocal<List<O>> threadLocalAssemblyBuff;
	private final LongAdder consumedItemsCounter = new LongAdder();
	private final LongAdder aggregateUnattemptedItemsCounter = new LongAdder();
	private final LongAdder builtTasksCounter = new LongAdder();
	private final LongAdder recycledOpCounter = new LongAdder();
	private final LongAdder outputOpCounter = new LongAdder();
	private final AtomicReference<IntegrityTerminalException> terminalFailure = new AtomicReference<>();
	private final AtomicReference<SchedulingExhaustion> schedulingExhaustion = new AtomicReference<>();
	// Set once before the generator starts; read only when scheduling ends for the step.
	private volatile Runnable schedulingExhaustionListener;
	private final AtomicBoolean schedulingEndNotified = new AtomicBoolean();
	private boolean countLimitReached;
	private final AtomicBoolean admissionOpen = new AtomicBoolean(true);
	private final OutputBackoff outputBackoff = new OutputBackoff();
	// A pipeline handoff is empty while the previous context has not handed over more; only its
	// EOF ends it. Any other input ends at its first empty read.
	private final boolean handoffInput;
	private final OutputBackoff handoffBackoff = new OutputBackoff();
	private long consumedAtLastHandoffWait = -1;
	private volatile long admissionDeadlineNanos;
	private volatile boolean admissionDeadlineSet;
	private final AtomicBoolean assemblerFinished = new AtomicBoolean(false);
	private final Lock assemblyLock = new ReentrantLock();
	// Every completing event loop recycles under the shared side, as do the generator's polls of
	// recycled reads and its admission checks; those only touch concurrent structures and need only
	// that no exclusive section (admission close, recovery, swaps) runs meanwhile. Every other
	// section takes the exclusive side, as it took the single lock before.
	private final ReentrantReadWriteLock admissionRwLock = new ReentrantReadWriteLock();
	private final Lock admissionLock = admissionRwLock.writeLock();
	private final Lock recycleLock = admissionRwLock.readLock();
	private final long standaloneDeleteInputIdentityCount;
	private final Set<IdentityKey<O>> bufferedOperations = ConcurrentHashMap.newKeySet();
	private volatile OperationLifecycleTracker<O> operationLifecycle = OperationLifecycleTracker.disabled();
	private final Lock tempBufferLock = new ReentrantLock();
	private List<I> items;

	@SuppressWarnings("unchecked")
	public LoadGeneratorImpl(
					final Input<I> itemInput,
					final OperationsBuilder<I, O> opsBuilder,
					final List<Object> throttles,
					final Output<O> opOutput,
					final int batchSize,
					final long countLimit,
					final int recycleQueueSize,
					final boolean recycleFlag,
					final boolean shuffleFlag) {
		this(itemInput, opsBuilder, throttles, opOutput, batchSize, countLimit, recycleQueueSize, recycleFlag, shuffleFlag, false);
	}

	/**
	 * Creates a generator using a cardinality-neutral operation assembler.
	 *
	 * @param opAssembler assembler that owns its retained operation-building resources
	 */
	public LoadGeneratorImpl(
					final Input<I> itemInput,
					final OperationAssembler<I, O> opAssembler,
					final List<Object> throttles,
					final Output<O> opOutput,
					final int batchSize,
					final long countLimit,
					final int recycleQueueSize,
					final boolean recycleFlag,
					final boolean shuffleFlag) {
		this(itemInput, opAssembler, throttles, opOutput, batchSize, countLimit, recycleQueueSize, recycleFlag, shuffleFlag, false);
	}

	/**
	 * @param retryFlag whether {@code load-op-retry} is enabled. Unrelated to {@code
	 *                  recycleFlag} (see {@link LoadGenerator#retry}'s javadoc for the
	 *                  dedicated retry path) - this only controls whether reaching {@code
	 *                  countLimit} self-stops the generator outright. A dispatch that just
	 *                  exhausted the count limit may still turn into a retry once it
	 *                  completes (that decision is made later, by whoever is watching this
	 *                  generator's output - the generator itself has no visibility into it),
	 *                  so it must not shut itself down before that can happen.
	 */
	@SuppressWarnings("unchecked")
	public LoadGeneratorImpl(
					final Input<I> itemInput,
					final OperationsBuilder<I, O> opsBuilder,
					final List<Object> throttles,
					final Output<O> opOutput,
					final int batchSize,
					final long countLimit,
					final int recycleQueueSize,
					final boolean recycleFlag,
					final boolean shuffleFlag,
					final boolean retryFlag) {
		this(
						itemInput,
						new OperationsBuilderAssembler<>(opsBuilder),
						throttles,
						opOutput,
						batchSize,
						countLimit,
						recycleQueueSize,
						recycleFlag,
						shuffleFlag,
						retryFlag);
	}

	/**
	 * Creates a generator using a cardinality-neutral operation assembler.
	 *
	 * @param opAssembler assembler that owns its retained operation-building resources
	 * @param retryFlag whether {@code load-op-retry} is enabled; see the compatibility
	 *                  constructor for its lifecycle semantics
	 */
	@SuppressWarnings("unchecked")
	public LoadGeneratorImpl(
					final Input<I> itemInput,
					final OperationAssembler<I, O> opAssembler,
					final List<Object> throttles,
					final Output<O> opOutput,
					final int batchSize,
					final long countLimit,
					final int recycleQueueSize,
					final boolean recycleFlag,
					final boolean shuffleFlag,
					final boolean retryFlag) {
		super(ServiceTaskExecutor.TASK_EXECUTOR);
		this.itemInput = itemInput;
		this.handoffInput = itemInput instanceof TransferConvertBuffer;
		this.opAssembler = opAssembler;
		if (opAssembler instanceof DeleteRequestAssembler) {
			if (!(itemInput instanceof RemainingItemCountInput<?> countInput)) {
				throw new IllegalArgumentException(
								"Standalone DELETE requires an input with an exact remaining-item count");
			}
			this.standaloneDeleteInputIdentityCount = countInput.remainingItemCount();
			if (standaloneDeleteInputIdentityCount < 0) {
				throw new IllegalArgumentException(
								"Standalone DELETE input reported a negative remaining-item count");
			}
		} else {
			this.standaloneDeleteInputIdentityCount = -1;
		}
		this.originIndex = opAssembler.originIndex();
		this.throttles = throttles.toArray(new Object[]{});
		this.weightCycle = weightCycle(this.throttles);
		this.opOutput = opOutput;
		this.batchSize = batchSize;
		this.countLimit = countLimit > 0 ? countLimit : Long.MAX_VALUE;
		this.fileRead = recycleFlag && itemInput instanceof FileInput<?> && opAssembler.opType() == OpType.READ;
		this.recycleQueue = new ConcurrentLinkedQueue<>();
		this.recycleQueueCapacity = recycleQueueSize;
		this.recycleFlag = recycleFlag;
		this.retryFlag = retryFlag;
		this.shuffleFlag = shuffleFlag;
		this.rnd = shuffleFlag ? new Random() : null;
		final var ioStr = opAssembler.opType().toString();
		name = Character.toUpperCase(ioStr.charAt(0))
						+ ioStr.substring(1).toLowerCase(Locale.ROOT)
						+ (countLimit > 0 && countLimit < Long.MAX_VALUE ? Long.toString(countLimit) : "")
						+ itemInput.toString();
		threadLocalOpBuff = ThreadLocal.withInitial(() -> new CircularArrayBuffer<>(batchSize));
		threadLocalAssemblyBuff = ThreadLocal.withInitial(() -> new ArrayList<>(batchSize));
		this.items = new ArrayList<>(batchSize); // prepare the items buffer
	}

	private static RetiringWeightsThrottle weightCycle(final Object[] throttles) {
		for (final Object throttle : throttles) {
			if (throttle instanceof RetiringWeightsThrottle cycle) {
				return cycle;
			}
		}
		return null;
	}

	@Override
	protected void doInit() {
		ThreadContext.put(KEY_CLASS_NAME, CLS_NAME);
	}

	@Override
	protected final void doWork() throws Exception {

		final var priorTerminalFailure = terminalFailure.get();
		if (priorTerminalFailure != null) {
			throw priorTerminalFailure;
		}

		try {
			drainRetryQueue();
		} catch (final Error e) {
			throw failOnError(e);
		} catch (final RuntimeException e) {
			final var terminal = IntegrityTerminalException.find(e);
			if (terminal != null) {
				terminalFailure.compareAndSet(null, terminal);
			}
			throw e;
		}

		final var opBuff = operationBuffer();
		var pendingOpCount = opBuff.size();
		var n = batchSize - pendingOpCount;
		var handoffEmpty = false;

		try {

			if (n > 0) { // the tasks buffer has free space for the new tasks
				if (itemInputFinishFlag) { // items input was exhausted
					if (!recycleFlag) { // never recycled -> recycling is not enabled
						pendingOpCount += finishAssemblerNormally(opBuff);
						opInputFinishFlag = assemblerFinished.get();
					} else { // recycle the tasks if any
						n = 0;
						O recycledOp;
						// A count limit caps the pull: everything pulled here is sent. Without one,
						// read no counters.
						final var limit = countLimit == Long.MAX_VALUE
										? batchSize - pendingOpCount
										: (int) Math.max(0, Math.min(batchSize - pendingOpCount, countLimit - generatedOpCount()));
						// Spin-poll: try the lock-free queue, then spin-wait (PAUSE
						// instruction, ~10ns) for up to ~1μs before falling back to
						// parkNanos. This avoids the full futex/context-switch cost
						// when ops return quickly from the server.
						var spins = 0;
						while (n < limit) {
							if (fileRead) {
								final var polled = pollReads(opBuff, limit - n);
								if (polled > 0) {
									n += polled;
									spins = 0;
									continue;
								}
								recycledOp = null;
							} else {
								recycledOp = recycleQueue.poll();
							}
							if (recycledOp != null) {
								opBuff.add(recycledOp);
								n++;
								spins = 0;
							} else if (spins < 128) {
								Thread.onSpinWait();
								spins++;
							} else {
								break;
							}
						}
						if (n > 0) {
							// Order matters: raise the generated count before the queue size falls.
							// Between the poll above and these lines this thread can hold every
							// circulating operation while the queue is empty. The step context's
							// dry check ("no load operations to recycle") requires a zero size, and
							// the size only reaches zero once the held operations count as generated.
							recycledOpCounter.add(n);
							pendingOpCount += n;
							recycleQueueSize.addAndGet(-n);
						} else {
							// Back off briefly so in-flight operations can complete and return
							// through recycleQueue instead of spinning against an empty queue.
							yieldThread();
						}
					}
				} else {
					// produce new items from the items input
					inputLock.lock();
					try {
						// find the remaining count of the ops to generate
						final var remainingOpCount = countLimit - generatedOpCount();
						if (remainingOpCount > 0) {
							// make the limit not more than batch size
							n = (int) Math.min(remainingOpCount, n);
							tempBufferLock.lock();
							try {
								items = getItems(itemInput, n);
							} catch (final ConcurrentModificationException cme) {
								Loggers.MSG.debug(
												"{}: item input changed while fetching operations; retrying",
												name);
								items.clear();
								return;
							} finally {
								tempBufferLock.unlock();
							}

							if (items == null) {
								itemInputFinishFlag = true;
								pendingOpCount += finishAssemblerNormally(opBuff);
								if (!recycleFlag) {
									opInputFinishFlag = true;
								}
								Loggers.MSG.debug(
												"End of items input \"{}\", generated op count: {}",
												itemInput.toString(),
												generatedOpCount());
							} else {
								tempBufferLock.lock();
								try {
									n = items.size();
									if (n > 0) {
										final long newlyBuilt = buildOps(items, opBuff, n);
										pendingOpCount = (int) (pendingOpCount + newlyBuilt);
										pendingOpCount += finishKnownStandaloneInput(opBuff);
									} else if (handoffInput) {
										handoffEmpty = true;
									} else {
										itemInputFinishFlag = true;
										pendingOpCount += finishAssemblerNormally(opBuff);
										if (!recycleFlag) {
											opInputFinishFlag = true;
										}
									}
								} catch (final ConcurrentModificationException cme) {
									Loggers.MSG.debug(
													"{}: items buffer changed while building operations; retrying",
													name);
									items.clear();
									return;
								} finally {
									tempBufferLock.unlock();
								}
							}
						}
					} finally {
						inputLock.unlock();
					}
				}
			}

			if (admissionOpen.get() && outputOpCounter.sum() < countLimit) {

				if (pendingOpCount > 0) {

					var permittedCount = pendingOpCount;

					// acquire the permit for all the throttles
					for (final Object throttle : throttles) {
						if (throttle instanceof Throttle) {
							permittedCount = ((Throttle) throttle).tryAcquire(permittedCount);
						} else if (throttle instanceof IndexThrottle) {
							permittedCount = ((IndexThrottle) throttle).tryAcquire(originIndex, permittedCount);
						} else {
							throw new AssertionError("Unexpected throttle type: " + throttle.getClass());
						}
						// Some throttles, such as java-commons' RateThrottle, report an exhausted quota as
						// a negative count (the schedule deficit) rather than zero. That is a refusal, not
						// a contract violation. SPT's own PacedRateThrottle never returns one.
						permittedCount = Math.max(0, permittedCount);
					}
					assertOutputRange("Throttle permit", permittedCount, pendingOpCount, opBuff.size());

					// try to output
					var acceptedCount = 0;
					if (permittedCount > 0 && isAdmissionOpen()) {
						if (permittedCount == 1) { // single mode branch
							try {
								final var op = opBuff.get(0);
								if (opOutput.put(op)) {
									outputOpCounter.increment();
									onFinalOperationHandoff();
									bufferedOperations.remove(identityKey(op));
									if (pendingOpCount == 1) {
										opBuff.clear();
									} else {
										opBuff.remove(0);
									}
									acceptedCount = 1;
								}
							} catch (final Exception e) {
								throwUncheckedIfInterrupted(e);
								final var terminal = IntegrityTerminalException.find(e);
								if (terminal != null) {
									throw terminal;
								}
								if (e instanceof EOFException) {
									Loggers.MSG.debug("{}: finish due to output's EOF, {}", name, e);
									outputFinishFlag = true;
								} else {
									LogUtil.exception(Level.ERROR, e, "{}: operation output failure", name);
								}
							}
						} else { // batch mode branch
							try {
								final var writtenCount = opOutput.put(opBuff, 0, permittedCount);
								assertOutputRange("Operation output", writtenCount, permittedCount, opBuff.size());
								outputOpCounter.add(writtenCount);
								onFinalOperationHandoff();
								for (var i = 0; i < writtenCount; i++) {
									bufferedOperations.remove(identityKey(opBuff.get(i)));
								}
								acceptedCount = writtenCount;
								if (writtenCount < pendingOpCount) {
									opBuff.removeFirst(writtenCount);
								} else {
									opBuff.clear();
								}
							} catch (final Exception e) {
								throwUncheckedIfInterrupted(e);
								final var terminal = IntegrityTerminalException.find(e);
								if (terminal != null) {
									throw terminal;
								}
								if (e instanceof EOFException) {
									Loggers.MSG.debug("{}: finish due to output's EOF, {}", name, e);
									outputFinishFlag = true;
								} else {
									LogUtil.trace(Loggers.ERR, Level.ERROR, e, "Unexpected failure");
								}
							}
						}
					}
					// Backpressure relief: if we had ops to send but made no output progress,
					// park the task thread instead of spinning. A throttle refusal waits a
					// fixed short interval (permits return on the rate period); a full output
					// queue grows the wait so it is not polled at tens of kHz, and only a
					// fully accepted output (not the one-slot trickle a full queue yields per
					// completion) shortens it again.
					final var parkNanos = outputBackoff.parkNanosAfterOutput(permittedCount, acceptedCount);
					if (parkNanos > 0) {
						LockSupport.parkNanos(parkNanos);
					}
				} else if (handoffEmpty) {
					awaitHandoff();
				} else if (retryFlag) {
					// Nothing pending to dispatch (e.g. item input just exhausted). With
					// load-op-retry enabled, isFinished() deliberately won't self-stop on
					// that alone (see its own comment) - it may sit in exactly this state
					// for as long as the slowest still-in-flight operation takes to
					// resolve (potentially real network I/O plus backoff delay), so this
					// must yield rather than busy-spin. Without load-op-retry, isFinished()
					// will pick this up and stop the generator on the very next check
					// below, so a yield here would rarely even execute - only bothering
					// for the retry case keeps the common path branch-free.
					// A finite input whose end is read after the last handoff has no later
					// handoff to report it, and isFinished() stays false here, so scheduling
					// ends on this pass. The generator keeps running for retries.
					if (!recycleFlag
									&& itemInputFinishFlag
									&& schedulingExhaustion.get() == null
									&& finiteSchedulingExhausted()) {
						recordSchedulingExhaustion();
					}
					yieldThread();
				}
			} else if (!retryFlag) { // operations count limit is reached
				outputFinishFlag = true;
				onCountLimitReached();
			} else {
				onCountLimitReached();
				// Count limit reached, but load-op-retry is enabled: a dispatch that just
				// consumed the last slot in the count budget may still turn into a retry
				// once it completes - that decision happens later (by whoever is watching
				// this generator's output), so self-stopping here could abandon it before
				// it ever gets a configured retry attempt. Keep the task alive (yielding, not
				// busy-spinning) so drainRetryQueue() above keeps running; whoever is
				// watching completion externally (comparing terminal results against how
				// many operations were actually generated, which correctly accounts for
				// in-flight retries not yet resolved) will call stop() once truly done.
				yieldThread();
			}

		} catch (final EOFException eof) {
			Loggers.MSG.debug("{}: terminating load generator due to EOF", name);
		} catch (final Throwable t) {
			throwUncheckedIfInterrupted(t);
			final var terminal = IntegrityTerminalException.find(t);
			if (terminal != null) {
				terminalFailure.compareAndSet(null, terminal);
				throw terminal;
			}
			if (t instanceof Error) {
				throw failOnError(t);
			}
			LogUtil.trace(Loggers.ERR, Level.ERROR, t, "{}: unexpected failure", name);
		} finally {
			if (isFinished()) {
				if (finiteSchedulingExhausted()) {
					recordSchedulingExhaustion();
				}
				try {
					stop();
				} catch (final IllegalStateException e) {
					Loggers.MSG.debug("{}: stop already in progress; ignoring redundant stop", name);
				}
			}
		}
	}

	@Override
	public final long schedulingExhaustedAtNanos() {
		final SchedulingExhaustion exhaustion = schedulingExhaustion.get();
		return exhaustion == null ? Long.MAX_VALUE : exhaustion.observedAtNanos();
	}

	@Override
	public final OptionalLong schedulingExhaustionNanos() {
		final SchedulingExhaustion exhaustion = schedulingExhaustion.get();
		return exhaustion == null
						? OptionalLong.empty()
						: OptionalLong.of(exhaustion.observedAtNanos());
	}

	private boolean finiteSchedulingExhausted() {
		return !recycleFlag
						&& itemInputFinishFlag
						&& opInputFinishFlag
						&& generatedOpCount() == outputOpCounter.sum();
	}

	private void onFinalOperationHandoff() {
		if (finiteSchedulingExhausted()) {
			recordSchedulingExhaustion();
			afterFinalOperationHandoff();
		}
	}

	private void recordSchedulingExhaustion() {
		if (schedulingExhaustion.get() == null
						&& schedulingExhaustion.compareAndSet(
										null, new SchedulingExhaustion(schedulingExhaustionTimeNanos()))) {
			notifySchedulingEnd();
		}
	}

	/** The first iteration that finds the count limit reached ends scheduling for this step. */
	private void onCountLimitReached() {
		if (!countLimitReached && outputOpCounter.sum() >= countLimit) {
			countLimitReached = true;
			notifySchedulingEnd();
		}
	}

	/**
	 * Leaves the weight cycle, so that the share left unused no longer holds back the other
	 * generators, and runs the listener once, at the first of exhausted input and a reached count
	 * limit.
	 *
	 * <p>Call this only once the generator can ask for no new operation: the cycle grants a retired
	 * origin every permit it requests, on the understanding that only retries still ask.
	 */
	private void notifySchedulingEnd() {
		if (weightCycle != null) {
			weightCycle.retire(originIndex);
		}
		final Runnable listener = schedulingExhaustionListener;
		if (listener != null && schedulingEndNotified.compareAndSet(false, true)) {
			try {
				listener.run();
			} catch (final RuntimeException e) {
				LogUtil.exception(Level.WARN, e, "{}: scheduling exhaustion listener failed", name);
			}
		}
	}

	@Override
	public final void onSchedulingExhaustion(final Runnable listener) {
		schedulingExhaustionListener = listener;
	}

	/** Package-local deterministic clock seam, read only for a finite scheduling transition. */
	long schedulingExhaustionTimeNanos() {
		return System.nanoTime();
	}

	/** Package-local deterministic scheduling seam, invoked only for the final finite handoff. */
	void afterFinalOperationHandoff() {}

	private int finishKnownStandaloneInput(final CircularBuffer<O> opBuff) throws IOException {
		if (standaloneDeleteInputIdentityCount < 0) {
			return 0;
		}
		final long consumedIdentityCount = consumedItemsCounter.sum();
		if (consumedIdentityCount < standaloneDeleteInputIdentityCount) {
			return 0;
		}
		if (consumedIdentityCount > standaloneDeleteInputIdentityCount) {
			throw contractFailure(
							"Standalone DELETE consumed "
											+ consumedIdentityCount
											+ " identities from an input that reported "
											+ standaloneDeleteInputIdentityCount);
		}
		itemInputFinishFlag = true;
		final int finishedOperationCount = finishAssemblerNormally(opBuff);
		if (!recycleFlag) {
			opInputFinishFlag = assemblerFinished.get();
		}
		return finishedOperationCount;
	}

	private List<I> getItems(final Input<I> itemInput, final int n) {
		items.clear();
		try {
			itemInput.get(items, n); // get the items from the input
		} catch (final Exception e) {
			throwUncheckedIfInterrupted(e);
			if (e instanceof EOFException) {
				return null;
			}
			final var terminal = IntegrityTerminalException.find(e);
			if (terminal != null) {
				throw terminal;
			}
			if (e instanceof TerminalItemInputException) {
				throw new IntegrityTerminalException(
								IntegrityTerminalException.Category.INPUT, e.getMessage(), e);
			}
			if (opAssembler instanceof DeleteRequestAssembler) {
				throw new IntegrityTerminalException(
								IntegrityTerminalException.Category.INPUT,
								"Standalone DELETE input failed before its frozen selection was consumed",
								e);
			}
			LogUtil.exception(Level.WARN, e, "Failed to read the next load-generator items");
			if (!isStarted()) {
				// A stop closes the input under a read in progress: that read finds no more items.
				return null;
			}
			// Reading this as the end of the input would end the run early, with no failure.
			throw new IntegrityTerminalException(
							IntegrityTerminalException.Category.INPUT, "failed to read the next items", e);
		}
		return items;
	}

	private CircularBuffer<O> operationBuffer() {
		return threadLocalOpBuff.get();
	}

	private boolean isAdmissionOpen() {
		recycleLock.lock();
		try {
			return admissionAllowedLocked();
		} finally {
			recycleLock.unlock();
		}
	}

	private boolean admissionAllowedLocked() {
		if (!admissionOpen.get()) {
			return false;
		}
		if (admissionDeadlineSet
						&& DurationTime.deadlineReached(admissionDeadlineNanos, System.nanoTime())) {
			admissionOpen.set(false);
			return false;
		}
		return true;
	}

	/**
	 * Short fixed wait for states that resolve at request-latency cadence (recycled operations
	 * returning, in-flight retries settling). A timed park rather than {@code Thread.yield()}
	 * frees the core instead of spinning. The full-output wait uses {@link OutputBackoff}.
	 */
	private static void yieldThread() {
		LockSupport.parkNanos(OutputBackoff.INITIAL_NANOS);
	}

	/**
	 * Waits for the previous pipeline context to hand over more items. The wait grows while the
	 * handoff stays empty, so a reader waiting on a slow writer is not woken at tens of kHz, and
	 * starts short again once items have arrived since the last wait. A wake takes every item
	 * waiting, up to a batch, so the wait does not cap the reader's rate.
	 */
	private void awaitHandoff() {
		final var consumed = consumedItemsCounter.sum();
		if (consumed != consumedAtLastHandoffWait) {
			consumedAtLastHandoffWait = consumed;
			handoffBackoff.onProgress(1, 1);
		}
		LockSupport.parkNanos(handoffBackoff.nextParkNanos());
	}

	private void assertOutputRange(
					final String source, final int count, final int requestedCount, final int bufferSize) {
		if (count < 0 || count > requestedCount || count > bufferSize) {
			throw contractFailure(
							source
											+ " count "
											+ count
											+ " is outside [0, "
											+ requestedCount
											+ "] for an operation buffer of size "
											+ bufferSize);
		}
	}

	// build new tasks for the corresponding items
	private long buildOps(final List<I> items, final CircularBuffer<O> opBuff, final int n)
					throws IOException {
		if (shuffleFlag) {
			Collections.shuffle(items, rnd);
		}
		assemblyLock.lock();
		try {
			if (!isAdmissionOpen() || assemblerFinished.get()) {
				return 0;
			}
			final var assemblyBuffer = threadLocalAssemblyBuff.get();
			try {
				assemblyBuffer.clear();
				final var assemblyResult = opAssembler.assemble(items, assemblyBuffer);
				if (assemblyResult.consumedIdentityCount() != n) {
					throw contractFailure(
									"Operation assembler consumed "
													+ assemblyResult.consumedIdentityCount()
													+ " identities from an input batch of "
													+ n);
				}
				final var emittedOperationCount = assemblyResult.emittedOperationCount();
				if (emittedOperationCount != assemblyBuffer.size()) {
					throw contractFailure(
									"Operation assembler reported "
													+ emittedOperationCount
													+ " emitted operations but appended "
													+ assemblyBuffer.size());
				}
				final var availableOperationSlots = batchSize - opBuff.size();
				if (emittedOperationCount > availableOperationSlots) {
					throw contractFailure(
									"Operation assembler emitted "
													+ emittedOperationCount
													+ " operations with only "
													+ availableOperationSlots
													+ " buffer slots available");
				}
				final var bufferedCount = admitAssembledOperations(opBuff, assemblyBuffer);
				consumedItemsCounter.add(assemblyResult.consumedIdentityCount());
				builtTasksCounter.add(emittedOperationCount);
				return bufferedCount;
			} catch (final RuntimeException e) {
				if (!(opAssembler instanceof OperationsBuilderAssembler<?, ?>)) {
					throw abortAssembly(e, n);
				}
				if (e instanceof IllegalArgumentException) {
					LogUtil.exception(Level.ERROR, e, "Failed to generate the load operation");
				} else {
					throw e;
				}
			} catch (final IOException e) {
				if (!(opAssembler instanceof OperationsBuilderAssembler<?, ?>)) {
					throw abortAssembly(e, n);
				}
				throw e;
			} finally {
				assemblyBuffer.clear();
			}
			return 0;
		} finally {
			assemblyLock.unlock();
		}
	}

	private int admitAssembledOperations(
					final CircularBuffer<O> opBuff, final List<O> assemblyBuffer) {
		admissionLock.lock();
		try {
			if (admissionAllowedLocked()) {
				opBuff.addAll(assemblyBuffer);
				for (final O op : assemblyBuffer) {
					operationLifecycle.generatorBuffered(op);
					bufferedOperations.add(identityKey(op));
				}
				return assemblyBuffer.size();
			}
			for (final O op : assemblyBuffer) {
				operationLifecycle.generatorBuffered(op);
				operationLifecycle.unattempted(op);
			}
			return 0;
		} finally {
			admissionLock.unlock();
		}
	}

	private IntegrityTerminalException abortAssembly(
					final Exception assemblyFailure, final int failedInputIdentityCount) {
		outputFinishFlag = true;
		final int unrecoverableIdentityCount = opAssembler instanceof DeleteRequestAssembler deleteAssembler
						? deleteAssembler.unrecoverableIdentityCount()
						: 0;
		consumedItemsCounter.add(failedInputIdentityCount - unrecoverableIdentityCount);
		if (assemblerFinished.compareAndSet(false, true)) {
			final var assemblyBuffer = new ArrayList<O>(1);
			try {
				finishAssembler(OperationAssemblyStopReason.ABORTED, assemblyBuffer);
				for (final var operation : assemblyBuffer) {
					operationLifecycle.generatorBuffered(operation);
					operationLifecycle.unattempted(operation);
				}
			} catch (final IOException abortFailure) {
				assemblyFailure.addSuppressed(abortFailure);
			} finally {
				aggregateUnattemptedItemsCounter.add(unrecoverableIdentityCount);
			}
		}
		return new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION,
						"Operation assembly failed after recovering retained work",
						assemblyFailure);
	}

	/**
	 * An {@link Error} is not retried: retrying could hide it for the rest of the step. The step
	 * fails with a public message that names only the error's class; the error goes to the log.
	 */
	private IntegrityTerminalException failOnError(final Throwable error) {
		outputFinishFlag = true;
		final var terminal = new IntegrityTerminalException(
						IntegrityTerminalException.Category.EXECUTION,
						"Load generator stopped on an unexpected " + error.getClass().getName(),
						error);
		terminalFailure.compareAndSet(null, terminal);
		LogUtil.trace(Loggers.ERR, Level.ERROR, error, "{}: stopped on an unexpected error", name);
		return terminal;
	}

	private AssertionError contractFailure(final String message) {
		outputFinishFlag = true;
		return new AssertionError(message);
	}

	private int finishAssemblerNormally(final CircularBuffer<O> opBuff) throws IOException {
		assemblyLock.lock();
		try {
			// finish() may consume one retained tail. Defer that irreversible call until
			// the dispatch buffer has the slot promised by OperationAssembler.
			if (opBuff.size() >= batchSize) {
				return 0;
			}
			if (!assemblerFinished.compareAndSet(false, true)) {
				return 0;
			}
			final var assemblyBuffer = threadLocalAssemblyBuff.get();
			assemblyBuffer.clear();
			try {
				final var result = finishAssembler(
								OperationAssemblyStopReason.NORMAL_COMPLETION, assemblyBuffer);
				final var availableOperationSlots = batchSize - opBuff.size();
				if (result.emittedOperationCount() > availableOperationSlots) {
					throw contractFailure(
									"Operation assembler finished with "
													+ result.emittedOperationCount()
													+ " operations but only "
													+ availableOperationSlots
													+ " buffer slots are available");
				}
				return admitAssembledOperations(opBuff, assemblyBuffer);
			} finally {
				assemblyBuffer.clear();
			}
		} finally {
			assemblyLock.unlock();
		}
	}

	private void finishAssemblerForRecovery(final Map<IdentityKey<O>, O> recovered) {
		if (!assemblerFinished.compareAndSet(false, true)) {
			return;
		}
		final var assemblyBuffer = new ArrayList<O>(1);
		try {
			finishAssembler(OperationAssemblyStopReason.ADMISSION_CLOSED, assemblyBuffer);
			for (final O op : assemblyBuffer) {
				operationLifecycle.generatorBuffered(op);
				recovered.put(identityKey(op), op);
			}
		} catch (final IOException e) {
			throw new IllegalStateException("Failed to recover retained operation-assembler work", e);
		}
	}

	private OperationAssemblyResult finishAssembler(
					final OperationAssemblyStopReason reason, final List<O> assemblyBuffer)
					throws IOException {
		final var result = opAssembler.finish(reason, assemblyBuffer);
		validateFinishedAssembly(result, assemblyBuffer);
		builtTasksCounter.add(result.emittedOperationCount());
		return result;
	}

	private void validateFinishedAssembly(
					final OperationAssemblyResult result, final List<O> assemblyBuffer) {
		if (result.consumedIdentityCount() != 0) {
			throw contractFailure(
							"Operation assembler consumed identities while finishing: "
											+ result.consumedIdentityCount());
		}
		if (result.emittedOperationCount() != assemblyBuffer.size()) {
			throw contractFailure(
							"Operation assembler reported "
											+ result.emittedOperationCount()
											+ " finished operations but appended "
											+ assemblyBuffer.size());
		}
	}

	@Override
	public final boolean isItemInputFinished() {
		return itemInputFinishFlag;
	}

	@Override
	public final long generatedOpCount() {
		return builtTasksCounter.sum() + recycledOpCounter.sum();
	}

	@Override
	public final long consumedItemCount() {
		return consumedItemsCounter.sum();
	}

	@Override
	public final long aggregateUnattemptedItemCount() {
		return aggregateUnattemptedItemsCounter.sum();
	}

	/**
	 * A poll and the next admission must be indivisible with respect to recovery, which takes the
	 * exclusive side of the admission lock. Moves up to {@code maxCount} recycled reads, at most
	 * {@link #RECYCLED_READS_PER_LOCK}, into {@code opBuff} under one hold of the lock's shared side,
	 * which every completing event loop takes in {@link #recycle}. Taking the lock once per
	 * operation left this thread, the only one feeding the driver, parked behind the event loops
	 * for much of the run.
	 */
	private int pollReads(final CircularBuffer<O> opBuff, final int maxCount) {
		if (maxCount <= 0 || recycleQueue.isEmpty()) {
			return 0;
		}
		final var limit = Math.min(maxCount, RECYCLED_READS_PER_LOCK);
		var polled = 0;
		recycleLock.lock();
		try {
			O op;
			while (polled < limit && (op = recycleQueue.poll()) != null) {
				if (isDeferredRead(op)) {
					operationLifecycle.generatorBuffered(op);
					bufferedOperations.add(identityKey(op));
				}
				opBuff.add(op);
				polled++;
			}
		} finally {
			recycleLock.unlock();
		}
		return polled;
	}

	private boolean isDeferredRead(final O op) {
		return operationLifecycle.isEnabled() && op.getClass() == DataOperationImpl.class
						&& op.lifecycle().state() == OperationLifecycleState.NEW;
	}

	@Override
	public final void recycle(final O op) {
		recycleLock.lock();
		try {
			if (!admissionAllowedLocked()) {
				operationLifecycle.unattempted(op);
				return;
			}
			// A successful read returns a result copy sharing the completing operation's lifecycle.
			// Detach it now, but don't admit its next pass until we actually reuse it. Otherwise
			// both admission registries grow (and resize under this lock) for the entire file.
			if (fileRead && operationLifecycle.isEnabled() && op.getClass() == DataOperationImpl.class
							&& op.status() == Operation.Status.SUCC && op.lifecycle().state() == OperationLifecycleState.COMPLETING) {
				op.startNextLifecycle();
			} else {
				operationLifecycle.generatorBuffered(op);
				bufferedOperations.add(identityKey(op));
			}
			recycleQueue.add(op);
			final var size = recycleQueueSize.incrementAndGet();
			// Several event loops may get here at once under the shared side; one of them warns.
			if (size > recycleQueueCapacity && !recycleQueueFullState.get()
							&& recycleQueueFullState.compareAndSet(false, true)) {
				Loggers.ERR.warn("{}: recycle queue exceeded configured capacity ({})", name, recycleQueueCapacity);
			}
		} finally {
			recycleLock.unlock();
		}
	}

	@Override
	public final void retry(final O op) {
		if (op instanceof RangeReadOperation<?>) {
			throw new IllegalArgumentException("Range retries require an attempt-token handoff");
		}
		admissionLock.lock();
		try {
			if (!admissionAllowedLocked()) {
				operationLifecycle.unattempted(op);
				return;
			}
			operationLifecycle.generatorBuffered(op);
			bufferedOperations.add(identityKey(op));
			retryQueue.add(new RetryEntry<>(op, null, null));
		} finally {
			admissionLock.unlock();
		}
	}

	@Override
	public final boolean supportsRangeRetry() {
		return true;
	}

	/** Enqueues one prepared range retry without starting another logical circulation. */
	@Override
	public final boolean retryRange(final O op, final RangeReadAttempt attempt) {
		if (!retryFlag) {
			throw new IllegalStateException("Range retry admission requires retry-enabled generator lifetime");
		}
		if (!(op instanceof RangeReadOperation<?> range)) {
			throw new IllegalArgumentException("Expected a range operation");
		}
		final RetryEntry<O> entry;
		final boolean settled;
		admissionLock.lock();
		try {
			final var circulation = range.circulation();
			if (!operationLifecycle.hasOutstandingCustody(op, circulation.lifecycle())
							|| !circulation.claimRetryQueue(attempt)) {
				return false;
			}
			entry = new RetryEntry<>(op, circulation, attempt);
			if (admissionAllowedLocked()) {
				if (retainedRetries == null) {
					retainedRetries = ConcurrentHashMap.newKeySet();
				}
				retainedRetries.add(entry);
				retryQueue.add(entry);
				return true;
			}
			settled = settleRangeRetry(entry);
		} finally {
			admissionLock.unlock();
		}
		if (settled) {
			publishSettledRangeRetry(entry);
		}
		return false;
	}

	/**
	 * Settles a held range retry with its earlier attempt's failure. Returns whether this call made
	 * the circulation terminal; the caller then publishes it, outside the generator's locks.
	 */
	@SuppressWarnings({"rawtypes", "unchecked"
	})
	private boolean settleRangeRetry(final RetryEntry<O> entry) {
		final var range = (RangeReadOperation<?>) entry.operation;
		synchronized (entry.circulation.lifecycle()) {
			synchronized (entry.attempt) {
				return range.circulation() == entry.circulation
								&& entry.circulation.isPendingAttempt(entry.attempt)
								&& entry.circulation.settleAtDeadline(range, (OperationLifecycleTracker) operationLifecycle)
								&& entry.circulation.lifecycle().state() == OperationLifecycleState.TERMINAL;
			}
		}
	}

	/** A held retry settled terminal has no transport completion to publish it; publish it here. */
	private void publishSettledRangeRetry(final RetryEntry<O> entry) {
		if (opOutput instanceof RangeReadAdmission<?> admission) {
			admission.publishSettled((RangeReadOperation<?>) entry.operation, entry.circulation);
		}
	}

	private void publishSettledRangeRetries(final List<RetryEntry<O>> entries) {
		if (entries != null) {
			for (final var entry : entries) {
				publishSettledRangeRetry(entry);
			}
		}
	}

	/**
	 * Settles a held range retry into the caller's publication list. Terminal accounting can throw
	 * after the circulation committed: the entry is then collected before the throw, so the caller's
	 * {@code finally} still publishes it; publication skips a circulation that is not terminal.
	 */
	private void collectSettledRangeRetry(final RetryEntry<O> entry, final List<RetryEntry<O>> settled) {
		boolean collect = true;
		try {
			collect = settleRangeRetry(entry);
		} finally {
			if (collect) {
				settled.add(entry);
			}
		}
	}

	private void releaseRetryEntry(final RetryEntry<O> entry) {
		if (entry.circulation == null) {
			bufferedOperations.remove(identityKey(entry.operation));
		} else {
			admissionLock.lock();
			try {
				retainedRetries.remove(entry);
			} finally {
				admissionLock.unlock();
			}
		}
	}

	@Override
	public final void operationLifecycle(final OperationLifecycleTracker<O> lifecycle) {
		this.operationLifecycle = lifecycle == null ? OperationLifecycleTracker.disabled() : lifecycle;
	}

	@Override
	public final void openAdmission() {
		admissionLock.lock();
		try {
			admissionDeadlineSet = false;
			admissionOpen.set(true);
		} finally {
			admissionLock.unlock();
		}
	}

	@Override
	public final void openAdmissionUntil(final long deadlineNanos) {
		admissionLock.lock();
		try {
			admissionDeadlineNanos = deadlineNanos;
			admissionDeadlineSet = true;
			admissionOpen.set(!DurationTime.deadlineReached(deadlineNanos, System.nanoTime()));
		} finally {
			admissionLock.unlock();
		}
	}

	@Override
	public final void holdAdmission() {
		admissionLock.lock();
		try {
			admissionDeadlineSet = false;
			admissionOpen.set(false);
		} finally {
			admissionLock.unlock();
		}
	}

	@Override
	public final void closeAdmission() {
		admissionLock.lock();
		try {
			admissionOpen.set(false);
		} finally {
			admissionLock.unlock();
		}
		final boolean taskWasRunning = isStarted();
		final boolean taskWasAlreadyStopped = isStopped();
		stop();
		if (taskWasRunning || taskWasAlreadyStopped) {
			try {
				if (!await(TASK_STOP_WAIT_SECONDS, TimeUnit.SECONDS)) {
					Loggers.ERR.warn(
									"{}: generator task did not stop within {} second(s); recovering without waiting for its input read",
									name,
									TASK_STOP_WAIT_SECONDS);
				}
			} catch (final InterruptedException e) {
				throwUnchecked(e);
			}
		}
	}

	@Override
	public final List<O> recoverBufferedOperations() {
		// Allocated up front: an entry collected just before a settlement throws must still reach output.
		final List<RetryEntry<O>> settledRetries = new ArrayList<>();
		final List<O> unattempted;
		Queue<O> readTail = null;
		assemblyLock.lock();
		try {
			admissionLock.lock();
			try {
				final var recovered = new LinkedHashMap<IdentityKey<O>, O>();
				recoverUnconsumedStandaloneDeleteItems();
				finishAssemblerForRecovery(recovered);
				for (final var operationKey : bufferedOperations) {
					recovered.put(operationKey, operationKey.value);
				}
				bufferedOperations.clear();
				RetryEntry<O> entry;
				while ((entry = retryQueue.poll()) != null) {
					if (entry.circulation == null) {
						recovered.put(identityKey(entry.operation), entry.operation);
					}
				}
				if (retainedRetries != null) {
					for (var retained : retainedRetries) {
						collectSettledRangeRetry(retained, settledRetries);
					}
					retainedRetries.clear();
				}
				if (fileRead && operationLifecycle.isEnabled()) {
					// All admitted operations were collected above. Take the FIFO in constant
					// time so a response arriving during recovery can finish publishing.
					readTail = recycleQueue;
					recycleQueue = new ConcurrentLinkedQueue<>();
				} else {
					O op;
					while ((op = recycleQueue.poll()) != null) {
						recovered.put(identityKey(op), op);
					}
				}
				recycleQueueSize.set(0);
				unattempted = new ArrayList<O>(recovered.size());
				for (final O buffered : recovered.values()) {
					if (operationLifecycle.unattempted(buffered)) {
						unattempted.add(buffered);
					}
				}
			} finally {
				admissionLock.unlock();
			}
			if (readTail != null) {
				// Preserve terminal selection and recovery identities. NEW -> UNATTEMPTED
				// counts one unused pass without ever inserting it in the dispatch registries.
				O read;
				while ((read = readTail.poll()) != null) {
					// A non-deferred result may already have been recovered above.
					// The lifecycle transition accepts each identity only once.
					if (operationLifecycle.unattempted(read)) {
						unattempted.add(read);
					}
				}
			}
		} finally {
			assemblyLock.unlock();
			// After both locks; retries settled before a later step of this block threw still reach output.
			publishSettledRangeRetries(settledRetries);
		}
		return List.copyOf(unattempted);
	}

	private void recoverUnconsumedStandaloneDeleteItems() {
		if (!(opAssembler instanceof DeleteRequestAssembler) || itemInputFinishFlag) {
			return;
		}
		final long unreadIdentityCount = Math.subtractExact(
						Math.subtractExact(
										standaloneDeleteInputIdentityCount, consumedItemsCounter.sum()),
						aggregateUnattemptedItemsCounter.sum());
		if (unreadIdentityCount < 0) {
			throw new IntegrityTerminalException(
							IntegrityTerminalException.Category.EXECUTION,
							"Standalone DELETE consumed more identities than its frozen input count",
							null);
		}
		aggregateUnattemptedItemsCounter.add(unreadIdentityCount);
		itemInputFinishFlag = true;
	}

	/**
	 * Dispatches every operation currently sitting in {@link #retryQueue}, bypassing
	 * countLimit entirely (see {@link LoadGenerator#retry}'s javadoc for why) but still
	 * subject to the same rate/index throttles as normal dispatch - unlike {@code
	 * load-op-limit-count} (a unit-count budget a retry must not consume), throttles pace
	 * the actual request rate against the target, and letting a burst of retries bypass
	 * them too could exceed the user's configured rate by roughly the original traffic
	 * plus retry traffic during a failure storm. Called unconditionally at the very start
	 * of every {@link #doWork()} iteration, regardless of {@code itemInputFinishFlag}/
	 * count-limit state, so a retry always gets its configured attempt even if the
	 * generator's normal fresh-dispatch budget is already exhausted. Bounded to one pass
	 * over however many are queued *right now* (retries are inherently rare relative to
	 * the main workload; this avoids a pathological retry storm starving the rest of this
	 * method indefinitely).
	 */
	private void drainRetryQueue() {
		var remaining = retryQueue.size();
		while (remaining-- > 0) {
			RetryEntry<O> entry = null;
			admissionLock.lock();
			try {
				if (!admissionAllowedLocked()) {
					break;
				}
				entry = retryQueue.poll();
				if (entry == null) {
					break;
				}
			} finally {
				admissionLock.unlock();
			}
			final O retryOp = entry.operation;
			if (entry.circulation != null && !entry.circulation.isPendingAttempt(entry.attempt)) {
				releaseRetryEntry(entry);
				continue;
			}
			try {
				var permitted = 1;
				for (final Object throttle : throttles) {
					if (throttle instanceof Throttle) {
						permitted = ((Throttle) throttle).tryAcquire(permitted);
					} else if (throttle instanceof IndexThrottle) {
						permitted = ((IndexThrottle) throttle).tryAcquire(originIndex, permitted);
					} else {
						throw new AssertionError("Unexpected throttle type: " + throttle.getClass());
					}
				}
				if (permitted <= 0) {
					// Throttled - preserve it for a later iteration rather than dropping it or
					// busy-spinning retrying the same op immediately.
					requeueRetry(entry);
					break;
				}
				if (!isAdmissionOpen() || !opOutput.put(retryOp)) {
					// Driver backpressure - preserve it for the next iteration rather than
					// dropping it, same as the normal dispatch path does for its own buffer.
					requeueRetry(entry);
					break;
				}
				releaseRetryEntry(entry);
			} catch (final Exception e) {
				throwUncheckedIfInterrupted(e);
				final var terminal = IntegrityTerminalException.find(e);
				if (terminal != null) {
					throw terminal;
				}
				if (entry.circulation != null && !(e instanceof EOFException)) {
					throw new IntegrityTerminalException(IntegrityTerminalException.Category.EXECUTION,
									"Range retry handoff failed outside the attempt completion contract", e);
				}
				if (e instanceof EOFException) {
					if (entry.circulation != null) {
						final boolean settled = settleRangeRetry(entry);
						releaseRetryEntry(entry);
						if (settled) {
							publishSettledRangeRetry(entry);
						}
					}
					// The output itself is done and will never accept anything again
					// (including a re-enqueue) - matches how the normal dispatch path
					// below also abandons its own buffered op on output EOF rather than
					// looping forever trying to redeliver it.
					Loggers.MSG.debug("{}: retry redispatch finished due to output's EOF, {}", name, e);
					outputFinishFlag = true;
					break;
				} else {
					LogUtil.exception(Level.ERROR, e, "{}: retry redispatch failure, will retry next iteration", name);
					if (retryOp != null) {
						requeueRetry(entry);
					}
					break;
				}
			}
		}
	}

	private void requeueRetry(final RetryEntry<O> entry) {
		boolean settled = false;
		admissionLock.lock();
		try {
			if (admissionAllowedLocked()) {
				retryQueue.add(entry);
			} else {
				if (entry.circulation == null) {
					operationLifecycle.unattempted(entry.operation);
				} else {
					settled = settleRangeRetry(entry);
				}
				releaseRetryEntry(entry);
			}
		} finally {
			admissionLock.unlock();
		}
		if (settled) {
			publishSettledRangeRetry(entry);
		}
	}

	@Override
	public final boolean isNothingToRecycle() {
		// The size stays above zero while the generator holds polled operations it has not yet
		// counted as generated (see the recycle branch of doWork). recycle() adds to the queue just
		// before it raises the size, so the size can briefly lag a non-empty queue; the queue test
		// covers that moment.
		return recycleQueue.isEmpty() && recycleQueueSize.get() == 0;
	}

	@Override
	public final boolean isNothingPendingRetry() {
		admissionLock.lock();
		try {
			return retryQueue.isEmpty() && (retainedRetries == null || retainedRetries.isEmpty());
		} finally {
			admissionLock.unlock();
		}
	}

	@Override
	public final IntegrityTerminalException terminalFailure() {
		return terminalFailure.get();
	}

	@Override
	public final List<O> drainPendingRetries() {
		final List<O> drained = new ArrayList<>();
		// Allocated up front: an entry collected just before a settlement throws must still reach output.
		final List<RetryEntry<O>> settledRetries = new ArrayList<>();
		admissionLock.lock();
		try {
			RetryEntry<O> entry;
			while ((entry = retryQueue.poll()) != null) {
				if (entry.circulation == null) {
					drained.add(entry.operation);
				} else {
					collectSettledRangeRetry(entry, settledRetries);
					retainedRetries.remove(entry);
				}
			}
			if (retainedRetries != null) {
				for (var retained : retainedRetries) {
					collectSettledRangeRetry(retained, settledRetries);
				}
				retainedRetries.clear();
			}
		} finally {
			admissionLock.unlock();
			// After the lock; retries settled before a later settlement threw still reach output.
			publishSettledRangeRetries(settledRetries);
		}
		return drained;
	}

	private boolean isFinished() {
		// Never actually finish while a load-op-retry redispatch is still waiting to be
		// drained - otherwise stop() below would tear this generator down before
		// drainRetryQueue() ever got to run it, abandoning it unresolved forever (it isn't
		// in recycleQueue/opBuff at that point, so nothing else would ever pick it up).
		if (!retryQueue.isEmpty()) {
			return false;
		}
		if (retryFlag) {
			// With load-op-retry enabled, "every generated operation has been handed to
			// the output" (the formula below) is not the same thing as "every generated
			// operation has been resolved" - a real (especially async/cooperative) driver
			// can report completion long after accepting a dispatch, and that completion
			// might still turn into a retry once it arrives. This generator has no
			// visibility into that decision (it's made later, by whoever is watching this
			// generator's output), so it must not self-stop on this signal alone - only a
			// hard stop (outputFinishFlag, e.g. output EOF) or an explicit external stop()
			// call should end it. LoadStepContextImpl's own completion check (comparing
			// terminal results against operations generated, which correctly accounts for
			// operations still in flight or retrying) decides when to make that call.
			return outputFinishFlag;
		}
		return outputFinishFlag
						|| (itemInputFinishFlag && opInputFinishFlag && generatedOpCount() == outputOpCounter.sum());
	}

	@Override
	protected final void doStop() {
		Loggers.MSG.debug(
						"{}: generated {}, recycled {}, output {} operations",
						LoadGeneratorImpl.this.toString(),
						builtTasksCounter.sum(),
						recycledOpCounter.sum(),
						outputOpCounter.sum());
	}

	@Override
	protected final void doClose() {
		closeAdmission();
		recoverBufferedOperations();
		// the item input may be instantiated by the load generator builder which has no reference to it
		// so the load
		// generator builder should close it
		if (itemInput != null) {
			inputLock.lock();
			try {
				itemInput.close();
			} catch (final Exception e) {
				LogUtil.exception(Level.WARN, e, "{}: failed to close the item input", toString());
			} finally {
				inputLock.unlock();
			}
		}
		// The assembler owns the operation-building resources supplied to the generator.
		opAssembler.close();
	}

	@Override
	public final String toString() {
		return name;
	}

	private static <T> IdentityKey<T> identityKey(final T value) {
		return new IdentityKey<>(value);
	}
}

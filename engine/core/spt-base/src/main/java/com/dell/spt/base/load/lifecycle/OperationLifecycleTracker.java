package com.dell.spt.base.load.lifecycle;

import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.load.step.DurationTime;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.BiPredicate;
import java.util.Objects;

/**
 * Tracks outstanding operation ownership while leaving exactly-once terminal state on each
 * lifecycle-aware operation.
 *
 * <p>A single outstanding registry spans generator, queue, dispatch, and result-delivery state,
 * so steady-state memory and hot-path map churn are bounded by admitted work. Compatibility
 * operations use a weak identity sidecar state map: duplicate callbacks remain exactly-once
 * without aliasing value-equal third-party operations or retaining them for the duration of a run.
 */
public final class OperationLifecycleTracker<O extends Operation<? extends Item>> {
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

	private static final class WeakIdentityKey<T> extends WeakReference<T> {
		private final int hashCode;

		private WeakIdentityKey(final T value) {
			super(value);
			this.hashCode = System.identityHashCode(value);
		}

		private WeakIdentityKey(final T value, final ReferenceQueue<T> referenceQueue) {
			super(value, referenceQueue);
			this.hashCode = System.identityHashCode(value);
		}

		@Override
		public boolean equals(final Object obj) {
			if (this == obj) {
				return true;
			}
			if (!(obj instanceof WeakIdentityKey<?> other)) {
				return false;
			}
			final T value = get();
			return value != null && value == other.get();
		}

		@Override
		public int hashCode() {
			return hashCode;
		}
	}

	private static final class CompatibilityState {
		private OperationLifecycleState state = OperationLifecycleState.NEW;
		private long circulation;
		private long explicitDispatchCirculation = -1;
		private boolean driverCreated;
	}

	/** Opaque proof that one exact queued circulation was eligible for dispatch. */
	public static final class DispatchToken<O> {
		private final O operation;
		private final OperationLifecycle lifecycle;
		private final long compatibilityCirculation;

		private DispatchToken(
						final O operation,
						final OperationLifecycle lifecycle,
						final long compatibilityCirculation) {
			this.operation = operation;
			this.lifecycle = lifecycle;
			this.compatibilityCirculation = compatibilityCirculation;
		}
	}

	private static final OperationLifecycleTracker<?> DISABLED = new OperationLifecycleTracker<>(false, null);

	private final boolean enabled;
	private final BiPredicate<O, OperationLifecycleTracker<O>> deadlineSettlement;
	private final Consumer<O> dispatchPublicationObserver;
	private volatile Consumer<O> dispatchObserver;
	private volatile Consumer<O> terminalObserver;
	private volatile Consumer<O> unattemptedObserver;
	private final Set<IdentityKey<O>> outstanding = ConcurrentHashMap.newKeySet();
	private final ReferenceQueue<O> compatibilityReferences = new ReferenceQueue<>();
	private final Map<WeakIdentityKey<O>, CompatibilityState> compatibilityStates = new HashMap<>();
	private final LongAdder selected = new LongAdder();
	private final LongAdder accepted = new LongAdder();
	private final LongAdder failed = new LongAdder();
	private final LongAdder dispatched = new LongAdder();
	private final AtomicLong inFlight = new AtomicLong();
	private final LongAdder terminal = new LongAdder();
	private final LongAdder unattempted = new LongAdder();
	private final LongAdder unresolved = new LongAdder();
	private volatile long dispatchDeadlineNanos;
	private volatile boolean dispatchDeadlineSet;
	private final AtomicBoolean terminalDeadlineExpired = new AtomicBoolean();
	private volatile long terminalDeadlineNanos;
	private volatile boolean terminalDeadlineSet;
	private final ArrayList<O> unattemptedOperations = new ArrayList<>();
	private final ArrayList<O> unresolvedOperations = new ArrayList<>();

	/** Creates an enabled tracker for one load-step run. */
	public OperationLifecycleTracker() {
		this(true, null);
	}

	OperationLifecycleTracker(final Consumer<O> dispatchPublicationObserver) {
		this(true, dispatchPublicationObserver);
	}

	private OperationLifecycleTracker(
					final boolean enabled, final Consumer<O> dispatchPublicationObserver) {
		this(enabled, dispatchPublicationObserver, null);
	}

	private OperationLifecycleTracker(final boolean enabled, final Consumer<O> dispatchPublicationObserver,
					final BiPredicate<O, OperationLifecycleTracker<O>> deadlineSettlement) {
		this.enabled = enabled;
		this.dispatchPublicationObserver = dispatchPublicationObserver;
		this.deadlineSettlement = deadlineSettlement;
	}

	/**
	 * Construction-selected deadline settlement for retained-outcome workloads. The callback
	 * returns whether it committed recovery and must remain bounded: it runs on the draining
	 * thread after the drain bound, so it must not invoke transport code or any output that can
	 * wait on a consumer (item, timing or pipeline handoff output, recycling). It may publish a
	 * settled failure, whose only output is its optional op-trace row. Ordinary trackers keep
	 * their existing recovery behavior.
	 */
	public static <O extends Operation<? extends Item>> OperationLifecycleTracker<O> withDeadlineSettlement(
					final BiPredicate<O, OperationLifecycleTracker<O>> settlement) {
		return new OperationLifecycleTracker<>(true, null, Objects.requireNonNull(settlement));
	}

	/** Returns the allocation-free compatibility tracker used by lifecycle-unaware extensions. */
	@SuppressWarnings("unchecked")
	public static <O extends Operation<? extends Item>> OperationLifecycleTracker<O> disabled() {
		return (OperationLifecycleTracker<O>) DISABLED;
	}

	/** Returns whether this tracker records lifecycle transitions. */
	public boolean isEnabled() {
		return enabled;
	}

	/** Returns whether an operation carries per-circulation lifecycle state itself. */
	public boolean isOperationLifecycleTracked(final O op) {
		return !enabled || lifecycle(op).isTracked();
	}

	/**
	 * Installs a bounded, non-blocking callback which commits derived accounting only when the
	 * terminal transition wins against drain-time unresolved recovery. The callback runs inside
	 * that ownership decision and therefore must not block or throw.
	 */
	public void terminalObserver(final Consumer<O> observer) {
		terminalObserver = observer;
	}

	/**
	 * Installs additive accounting at the exact successful dispatch-publication boundary.
	 * The observer must be bounded, non-blocking, and non-throwing.
	 */
	public void dispatchObserver(final Consumer<O> observer) {
		dispatchObserver = observer;
	}

	/**
	 * Installs a callback which runs once for each operation that leaves generator or driver
	 * custody as unattempted, after the transition is recorded. An operation the tracker never
	 * held, such as one the driver refused at admission, does not reach it, nor does one the driver
	 * created itself and queued through {@link #driverCreatedQueued}. Not installed on, and
	 * never called by, the disabled tracker. The observer must be bounded, non-blocking, and
	 * non-throwing. The tracker keeps one observer, as for its other observers: a later call
	 * replaces it, and {@code null} removes it.
	 */
	public void unattemptedObserver(final Consumer<O> observer) {
		if (enabled) {
			unattemptedObserver = observer;
		}
	}

	/** Clears completed-run counters before a representative lifecycle restart. */
	public void reset() {
		if (!enabled) {
			return;
		}
		outstanding.clear();
		// Keep weak compatibility states across restarts. Otherwise a late callback for an
		// untracked prior-run operation becomes NEW and contaminates the next run's counters.
		selected.reset();
		accepted.reset();
		failed.reset();
		dispatched.reset();
		inFlight.set(0);
		terminal.reset();
		unattempted.reset();
		unresolved.reset();
		dispatchDeadlineSet = false;
		terminalDeadlineExpired.set(false);
		terminalDeadlineSet = false;
		synchronized (unattemptedOperations) {
			unattemptedOperations.clear();
		}
		synchronized (unresolvedOperations) {
			unresolvedOperations.clear();
		}
	}

	/** Records generator ownership before driver queue admission. */
	public boolean generatorBuffered(final O op) {
		if (!enabled) {
			return true;
		}
		final var lifecycle = op.startNextLifecycle();
		if (!transition(op, lifecycle, OperationLifecycleState.GENERATOR_BUFFERED)) {
			return false;
		}
		outstanding.add(identityKey(op));
		return true;
	}

	/** Records driver queue ownership without classifying the operation as attempted. */
	public boolean driverQueued(final O op) {
		if (!enabled) {
			return true;
		}
		if (dispatchDeadlineReached()) {
			return false;
		}
		if (!transition(op, op.startNextLifecycle(), OperationLifecycleState.DRIVER_QUEUED)) {
			return false;
		}
		outstanding.add(identityKey(op));
		return true;
	}

	/**
	 * Records driver queue ownership, as {@link #driverQueued} does, of an operation the driver
	 * created itself and no generator dispatched: a cooperative driver's child operation, such as a
	 * part or an extension's ordinary child, but not a composite's own finalization. Its end as
	 * unattempted does not reach the {@link #unattemptedObserver}, which then sees only operations a
	 * generator handed to the driver. The mark lasts for this pass of the operation.
	 */
	public boolean driverCreatedQueued(final O op) {
		if (!enabled) {
			return true;
		}
		if (dispatchDeadlineReached()) {
			return false;
		}
		final var lifecycle = op.startNextLifecycle();
		if (lifecycle.isTracked()) {
			synchronized (lifecycle) {
				if (!transition(op, lifecycle, OperationLifecycleState.DRIVER_QUEUED)) {
					return false;
				}
				lifecycle.markDriverCreated();
			}
		} else {
			synchronized (compatibilityStates) {
				if (!transition(op, lifecycle, OperationLifecycleState.DRIVER_QUEUED)) {
					return false;
				}
				compatibilityState(op).driverCreated = true;
			}
		}
		outstanding.add(identityKey(op));
		return true;
	}

	/** Records direct or compatibility evidence that an actual request attempt began. */
	public boolean dispatched(final O op) {
		if (!enabled) {
			return true;
		}
		final var lifecycle = lifecycle(op);
		if (lifecycle.isTracked()) {
			synchronized (lifecycle) {
				return publishDispatch(op, lifecycle, false);
			}
		}
		synchronized (compatibilityStates) {
			return publishDispatch(op, lifecycle, false);
		}
	}

	/** Records the exact transport handoff made through the driver's explicit dispatch hook. */
	public boolean explicitlyDispatched(final O op) {
		if (!enabled) {
			return true;
		}
		final var lifecycle = lifecycle(op);
		if (lifecycle.isTracked()) {
			synchronized (lifecycle) {
				return publishDispatch(op, lifecycle, true);
			}
		}
		synchronized (compatibilityStates) {
			return publishDispatch(op, lifecycle, true);
		}
	}

	/** Returns whether this circulation crossed the explicit transport handoff hook. */
	public boolean hasExplicitDispatchBoundary(final O op) {
		if (!enabled) {
			return false;
		}
		final var lifecycle = lifecycle(op);
		if (lifecycle.isTracked()) {
			synchronized (lifecycle) {
				return lifecycle.hasExplicitDispatchBoundary();
			}
		}
		synchronized (compatibilityStates) {
			final var compatibilityState = compatibilityState(op);
			return compatibilityState != null
							&& compatibilityState.explicitDispatchCirculation == compatibilityState.circulation;
		}
	}

	/** Returns whether the exact circulation named by the token crossed the explicit hook. */
	public boolean hasExplicitDispatchBoundary(final DispatchToken<O> token) {
		if (!enabled || token == null) {
			return false;
		}
		if (token.lifecycle.isTracked()) {
			synchronized (token.lifecycle) {
				return token.lifecycle.hasExplicitDispatchBoundary();
			}
		}
		synchronized (compatibilityStates) {
			final var compatibilityState = compatibilityState(token.operation);
			return compatibilityState != null
							&& compatibilityState.explicitDispatchCirculation == token.compatibilityCirculation;
		}
	}

	/** Captures the exact queued circulation before invoking a compatibility submit method. */
	public DispatchToken<O> queuedDispatchToken(final O op) {
		if (!enabled) {
			return new DispatchToken<>(op, lifecycle(op), 0);
		}
		final var lifecycle = lifecycle(op);
		if (lifecycle.isTracked()) {
			return lifecycle.state() == OperationLifecycleState.DRIVER_QUEUED
							? new DispatchToken<>(op, lifecycle, 0)
							: null;
		}
		synchronized (compatibilityStates) {
			final var compatibilityState = compatibilityState(op);
			return compatibilityState != null
							&& compatibilityState.state == OperationLifecycleState.DRIVER_QUEUED
											? new DispatchToken<>(
															op, lifecycle, compatibilityState.circulation)
											: null;
		}
	}

	/** Dispatches only if the token still names the same queued circulation. */
	public boolean dispatched(final DispatchToken<O> token) {
		return dispatched(token, false);
	}

	/**
	 * Records the exact transport handoff, as {@link #explicitlyDispatched(Operation)} does, only if
	 * the token still names the same queued circulation. A driver which defers custody from
	 * admission to the request write uses it at the write.
	 */
	public boolean explicitlyDispatched(final DispatchToken<O> token) {
		return dispatched(token, true);
	}

	private boolean dispatched(final DispatchToken<O> token, final boolean explicit) {
		if (!enabled) {
			return true;
		}
		if (token == null) {
			return false;
		}
		final O op = token.operation;
		if (token.lifecycle.isTracked()) {
			synchronized (token.lifecycle) {
				if (dispatchDeadlineReached()
								|| lifecycle(op) != token.lifecycle
								|| !(explicit ? token.lifecycle.explicitlyDispatched() : token.lifecycle.dispatched())) {
					return false;
				}
				recordDispatched(op);
				observeDispatchPublication(op);
				return true;
			}
		}
		synchronized (compatibilityStates) {
			final var compatibilityState = compatibilityState(op);
			if (dispatchDeadlineReached()
							|| compatibilityState == null
							|| compatibilityState.circulation != token.compatibilityCirculation
							|| compatibilityState.state != OperationLifecycleState.DRIVER_QUEUED) {
				return false;
			}
			compatibilityState.state = OperationLifecycleState.DISPATCHED;
			if (explicit) {
				compatibilityState.explicitDispatchCirculation = compatibilityState.circulation;
			}
			recordDispatched(op);
			observeDispatchPublication(op);
			return true;
		}
	}

	private boolean publishDispatch(
					final O op, final OperationLifecycle lifecycle, final boolean explicit) {
		if (dispatchDeadlineReached()) {
			return false;
		}
		final boolean transitioned;
		if (lifecycle.isTracked()) {
			final boolean first = lifecycle.state() == OperationLifecycleState.NEW;
			transitioned = explicit
							? lifecycle.explicitlyDispatched()
							: lifecycle.dispatched();
			if (transitioned && first) {
				selected.increment();
			}
		} else {
			transitioned = transition(op, lifecycle, OperationLifecycleState.DISPATCHED);
			if (transitioned && explicit) {
				final var compatibilityState = compatibilityState(op);
				compatibilityState.explicitDispatchCirculation = compatibilityState.circulation;
			}
		}
		if (!transitioned) {
			return false;
		}
		recordDispatched(op);
		observeDispatchPublication(op);
		return true;
	}

	private void recordDispatched(final O op) {
		outstanding.add(identityKey(op));
		dispatched.increment();
		inFlight.incrementAndGet();
	}

	private void observeDispatchPublication(final O op) {
		if (dispatchPublicationObserver != null) {
			dispatchPublicationObserver.accept(op);
		}
		final var observer = dispatchObserver;
		if (observer != null) {
			observer.accept(op);
		}
	}

	/** Claims the one completion callback allowed to construct and publish a terminal result. */
	public boolean completionStarted(final O op) {
		if (!enabled) {
			return true;
		}
		if (terminalDeadlineReached()) {
			unresolved(op);
			return false;
		}
		if (!transition(op, lifecycle(op), OperationLifecycleState.COMPLETING)) {
			return false;
		}
		if (terminalDeadlineReached()) {
			unresolved(op);
			return false;
		}
		return true;
	}

	/** Arms the absolute monotonic cutoff after which transport dispatch is rejected. */
	public synchronized void enforceDispatchDeadline(final long deadlineNanos) {
		if (!enabled) {
			return;
		}
		final long observedNanos = System.nanoTime();
		if (!dispatchDeadlineSet
						|| DurationTime.remainingNanos(deadlineNanos, observedNanos) < DurationTime.remainingNanos(dispatchDeadlineNanos, observedNanos)) {
			dispatchDeadlineNanos = deadlineNanos;
			dispatchDeadlineSet = true;
		}
	}

	/** Returns whether the dispatch deadline has passed, after which no operation is queued or dispatched. */
	public boolean isDispatchDeadlineReached() {
		return enabled && dispatchDeadlineReached();
	}

	private boolean dispatchDeadlineReached() {
		return dispatchDeadlineSet
						&& DurationTime.deadlineReached(dispatchDeadlineNanos, System.nanoTime());
	}

	/** Arms the absolute monotonic cutoff after which terminal outcomes are rejected. */
	public synchronized void enforceTerminalDeadline(final long deadlineNanos) {
		if (!enabled || terminalDeadlineExpired.get()) {
			return;
		}
		final long observedNanos = System.nanoTime();
		if (!terminalDeadlineSet
						|| DurationTime.remainingNanos(deadlineNanos, observedNanos) < DurationTime.remainingNanos(terminalDeadlineNanos, observedNanos)) {
			terminalDeadlineNanos = deadlineNanos;
			terminalDeadlineSet = true;
		}
	}

	/** Atomically closes terminal admission and resolves work still in flight at the cutoff. */
	public int expireTerminalDeadline() {
		if (!enabled) {
			return 0;
		}
		terminalDeadlineExpired.set(true);
		return resolveOutstandingAsUnresolved();
	}

	private boolean terminalDeadlineReached() {
		return terminalDeadlineExpired.get()
						|| (terminalDeadlineSet
										&& DurationTime.deadlineReached(
														terminalDeadlineNanos, System.nanoTime()));
	}

	/** Records one successfully published terminal result and releases outstanding ownership. */
	public boolean terminal(final O op) {
		return terminal(op, enabled ? op.status() : null);
	}

	/**
	 * Commits a retained local validation failure without synthesizing transport dispatch.
	 *
	 * <p>The caller must already have accepted the initial logical count/rate admission and
	 * retained its immutable validation reason on the operation. The expected lifecycle fences
	 * callbacks from earlier circulations. Unsupported/disabled tracking fails closed; callers
	 * must not fall back to a transport completion path. Only bounded counter observers run here,
	 * never arbitrary result output. Optional output follows this commit outside the lock.
	 */
	public boolean localFailure(final O op, final OperationLifecycle expected) {
		if (!enabled || expected == null || !expected.isTracked()) {
			return false;
		}
		synchronized (expected) {
			if (lifecycle(op) != expected || !outstanding.contains(identityKey(op))
							|| !expected.localFailure()) {
				return false;
			}
			op.status(Operation.Status.RESP_FAIL_CLIENT);
			// A local validation failure has never incremented dispatched or inFlight.
			// Retain its outcome before releasing custody, even if an observer violates its contract.
			failed.increment();
			terminal.increment();
			try {
				final var observer = terminalObserver;
				if (observer != null) {
					observer.accept(op);
				}
			} finally {
				outstanding.remove(identityKey(op));
			}
			return true;
		}
	}

	/** Exact tracked custody check for opt-in completion/recovery coordinators. */
	public boolean hasOutstandingCustody(final O op, final OperationLifecycle expected) {
		if (!enabled || expected == null || !expected.isTracked()) {
			return false;
		}
		synchronized (expected) {
			return lifecycle(op) == expected && outstanding.contains(identityKey(op));
		}
	}

	/**
	 * Publishes an already retained, determinate outcome before optional result output. Used by
	 * range completion, including a failed attempt retained while waiting to retry at shutdown.
	 * The caller owns the expected lifecycle monitor while retaining its immutable result.
	 * A queued submission failure may finish without dispatch; success requires real dispatch.
	 * Recovery competes for the same lifecycle claim. The drain clock alone cannot erase a known
	 * outcome, but an already committed recovery outcome wins. Observers must be bounded counter
	 * updates only, as with localFailure; arbitrary output follows outside the monitor.
	 */
	public boolean retainedTerminal(final O op, final OperationLifecycle expected,
					final Operation.Status terminalStatus) {
		if (!enabled || expected == null || !expected.isTracked()) {
			return false;
		}
		if (terminalStatus == null || terminalStatus == Operation.Status.PENDING
						|| terminalStatus == Operation.Status.ACTIVE || terminalStatus == Operation.Status.OMIT
						|| terminalStatus == Operation.Status.INTERRUPTED) {
			throw new IllegalArgumentException("A retained terminal result requires success or failure");
		}
		synchronized (expected) {
			final boolean wasDispatched = expected.state() == OperationLifecycleState.DISPATCHED;
			if (lifecycle(op) != expected || !outstanding.contains(identityKey(op))
							|| (terminalStatus == Operation.Status.SUCC && !wasDispatched)
							|| !expected.retainedTerminal()) {
				return false;
			}
			op.status(terminalStatus);
			terminal.increment();
			try {
				observeTerminal(op, terminalStatus);
			} finally {
				// Counter/outcome retention precedes custody release even if an observer is faulty.
				outstanding.remove(identityKey(op));
				if (wasDispatched) {
					inFlight.decrementAndGet();
				}
			}
			return true;
		}
	}

	/** Commits the status captured before result output can recycle the operation. */
	public boolean terminal(final O op, final Operation.Status terminalStatus) {
		if (!enabled) {
			return true;
		}
		final var lifecycle = lifecycle(op);
		final boolean deadlineWon;
		if (lifecycle.isTracked()) {
			synchronized (lifecycle) {
				if (lifecycle.state() != OperationLifecycleState.COMPLETING) {
					return false;
				}
				deadlineWon = terminalDeadlineReached();
				if (deadlineWon ? !lifecycle.unresolved() : !lifecycle.terminal()) {
					return false;
				}
				if (!deadlineWon) {
					observeTerminal(op, terminalStatus);
				}
			}
		} else {
			synchronized (compatibilityStates) {
				final var compatibilityState = compatibilityState(op);
				if (compatibilityState == null
								|| compatibilityState.state != OperationLifecycleState.COMPLETING) {
					return false;
				}
				deadlineWon = terminalDeadlineReached();
				compatibilityState.state = deadlineWon
								? OperationLifecycleState.UNRESOLVED
								: OperationLifecycleState.TERMINAL;
				if (!deadlineWon) {
					observeTerminal(op, terminalStatus);
				}
			}
		}
		if (deadlineWon) {
			recordUnresolved(op);
			return false;
		}
		outstanding.remove(identityKey(op));
		inFlight.decrementAndGet();
		terminal.increment();
		return true;
	}

	private void observeTerminal(final O op, final Operation.Status terminalStatus) {
		if (terminalStatus == Operation.Status.SUCC) {
			accepted.increment();
		} else {
			failed.increment();
		}
		final var observer = terminalObserver;
		if (observer != null) {
			observer.accept(op);
		}
	}

	/** Recovers an operation which never reached actual dispatch. */
	public boolean unattempted(final O op) {
		if (!enabled) {
			return true;
		}
		final var lifecycle = lifecycle(op);
		if (!transition(op, lifecycle, OperationLifecycleState.UNATTEMPTED)) {
			return false;
		}
		final boolean heldInCustody = outstanding.remove(identityKey(op));
		unattempted.increment();
		synchronized (unattemptedOperations) {
			unattemptedOperations.add(op);
		}
		if (heldInCustody) {
			final var observer = unattemptedObserver;
			if (observer != null && !isDriverCreated(op, lifecycle)) {
				observer.accept(op);
			}
		}
		return true;
	}

	/**
	 * Whether {@code op}'s current pass entered custody through {@link #driverCreatedQueued}. The
	 * caller passes the lifecycle its own transition used, so a concurrent requeue that swaps in a new
	 * lifecycle can't change the answer.
	 */
	private boolean isDriverCreated(final O op, final OperationLifecycle lifecycle) {
		if (lifecycle.isTracked()) {
			return lifecycle.isDriverCreated();
		}
		synchronized (compatibilityStates) {
			final var compatibilityState = compatibilityState(op);
			return compatibilityState != null && compatibilityState.driverCreated;
		}
	}

	/** Records a dispatched or completing operation which outlived the bounded drain. */
	public boolean unresolved(final O op) {
		if (!enabled) {
			return true;
		}
		final var state = stateOf(op);
		if (state != OperationLifecycleState.DISPATCHED
						&& state != OperationLifecycleState.COMPLETING) {
			return false;
		}
		if (!transition(op, lifecycle(op), OperationLifecycleState.UNRESOLVED)) {
			return false;
		}
		recordUnresolved(op);
		return true;
	}

	private void recordUnresolved(final O op) {
		outstanding.remove(identityKey(op));
		inFlight.decrementAndGet();
		unresolved.increment();
		synchronized (unresolvedOperations) {
			unresolvedOperations.add(op);
		}
	}

	/**
	 * Conservatively resolves a queued compatibility submission which did not return within the
	 * dispatcher's bounded stop wait. It may have started transport, so it is not unattempted;
	 * it was never counted in flight, so this transition does not decrement that counter.
	 */
	public boolean unresolvedSubmission(final O op) {
		if (!enabled) {
			return true;
		}
		if (stateOf(op) != OperationLifecycleState.DRIVER_QUEUED
						|| !transition(op, lifecycle(op), OperationLifecycleState.UNRESOLVED)) {
			return false;
		}
		recordUnresolvedSubmission(op);
		return true;
	}

	/**
	 * Conservatively resolves only the queued circulation captured before compatibility submit.
	 * A synchronously recycled later circulation of the same identity is left untouched.
	 */
	public boolean unresolvedSubmission(final DispatchToken<O> token) {
		if (!enabled) {
			return true;
		}
		if (token == null) {
			return false;
		}
		final O op = token.operation;
		if (token.lifecycle.isTracked()) {
			synchronized (token.lifecycle) {
				if (lifecycle(op) != token.lifecycle
								|| token.lifecycle.state() != OperationLifecycleState.DRIVER_QUEUED
								|| !token.lifecycle.unresolved()) {
					return false;
				}
			}
		} else {
			synchronized (compatibilityStates) {
				final var compatibilityState = compatibilityState(op);
				if (compatibilityState == null
								|| compatibilityState.circulation != token.compatibilityCirculation
								|| compatibilityState.state != OperationLifecycleState.DRIVER_QUEUED) {
					return false;
				}
				compatibilityState.state = OperationLifecycleState.UNRESOLVED;
			}
		}
		recordUnresolvedSubmission(op);
		return true;
	}

	private void recordUnresolvedSubmission(final O op) {
		outstanding.remove(identityKey(op));
		unresolved.increment();
		synchronized (unresolvedOperations) {
			unresolvedOperations.add(op);
		}
	}

	/** Marks every dispatched or completing operation still lacking a result as unresolved. */
	public int resolveOutstandingAsUnresolved() {
		if (!enabled) {
			return 0;
		}
		var count = 0;
		for (final var operationKey : Set.copyOf(outstanding)) {
			final O op = operationKey.value;
			if (deadlineSettlement != null) {
				if (deadlineSettlement.test(op, this) && stateOf(op) == OperationLifecycleState.UNRESOLVED) {
					count++;
				}
				continue;
			}
			final var state = stateOf(op);
			if ((state == OperationLifecycleState.DISPATCHED
							|| state == OperationLifecycleState.COMPLETING) && unresolved(op)) {
				count++;
			}
		}
		return count;
	}

	/** Returns queued identities without touching buffers owned by a live dispatch task. */
	public List<O> driverQueuedOperations() {
		if (!enabled) {
			return List.of();
		}
		return outstanding.stream()
						.map(operationKey -> operationKey.value)
						.filter(op -> stateOf(op) == OperationLifecycleState.DRIVER_QUEUED)
						.toList();
	}

	/** Returns an immutable snapshot of counters, outstanding work, and recoverable identities. */
	public OperationLifecycleSnapshot<O> snapshot() {
		long generatorBufferedCount = 0;
		long driverQueuedCount = 0;
		for (final var operationKey : outstanding) {
			final O op = operationKey.value;
			switch (stateOf(op)) {
			case GENERATOR_BUFFERED -> generatorBufferedCount++;
			case DRIVER_QUEUED -> driverQueuedCount++;
			default -> {
				// Concurrent terminal removal may leave a transient registry observation.
			}
			}
		}
		final List<O> unattemptedCopy;
		final List<O> unresolvedCopy;
		synchronized (unattemptedOperations) {
			unattemptedCopy = List.copyOf(unattemptedOperations);
		}
		synchronized (unresolvedOperations) {
			unresolvedCopy = List.copyOf(unresolvedOperations);
		}
		return new OperationLifecycleSnapshot<>(
						generatorBufferedCount,
						driverQueuedCount,
						dispatched.sum(),
						inFlight.get(),
						terminal.sum(),
						unattempted.sum(),
						unresolved.sum(),
						unattemptedCopy,
						unresolvedCopy);
	}

	/** Counter-only evidence; reconciliation is meaningful only after owners have stopped. */
	public OperationLifecycleCounters counters() {
		long buffered = 0;
		long queued = 0;
		for (final var key : outstanding) {
			final var state = stateOf(key.value);
			if (state == OperationLifecycleState.GENERATOR_BUFFERED)
				buffered++;
			if (state == OperationLifecycleState.DRIVER_QUEUED)
				queued++;
		}
		return new OperationLifecycleCounters(enabled, selected.sum(), accepted.sum(), failed.sum(),
						terminal.sum(), unattempted.sum(), unresolved.sum(), buffered, queued, inFlight.get());
	}

	/**
	 * Returns the number of dispatched operations still awaiting a retained terminal result.
	 * This counter-only query is suitable for bounded drain polling and does not materialize
	 * recovered-operation identity lists.
	 */
	public long inFlightCount() {
		return enabled ? inFlight.get() : 0;
	}

	/** Operations dispatched so far. Counter-only, so a poll can read it without a traversal. */
	public long dispatchedCount() {
		return enabled ? dispatched.sum() : 0;
	}

	/**
	 * Operations in custody that have not been dispatched (generator-buffered or driver-queued), or
	 * -1 when tracking is disabled. Queued child requests of a composite operation count; children
	 * a composite has not created yet do not. Counter-only and approximate: the outstanding set's
	 * size is read before the in-flight count, so an operation completing between the reads is
	 * counted once too often, but a terminal transition between its removal and its in-flight
	 * decrement makes the count one too few for as long as that writer is stalled. A zero is
	 * confirmed with {@link #hasUndispatchedOperations()}.
	 */
	public long awaitingDispatchCount() {
		if (!enabled) {
			return -1;
		}
		final long outstandingCount = outstanding.size();
		return Math.max(0, outstandingCount - inFlight.get());
	}

	/**
	 * Whether any operation in custody has not been dispatched, read from each operation's
	 * lifecycle state rather than from the counters. A terminal transition sets its state before it
	 * leaves custody, and a queued operation keeps its state until dispatch, so a writer stalled
	 * between its updates cannot hide a queued operation. Traverses custody, so callers read
	 * {@link #awaitingDispatchCount()} first and confirm a zero with this.
	 */
	public boolean hasUndispatchedOperations() {
		if (!enabled) {
			return false;
		}
		for (final var operationKey : outstanding) {
			switch (stateOf(operationKey.value)) {
			case NEW, GENERATOR_BUFFERED, DRIVER_QUEUED -> {
				return true;
			}
			default -> {
				// Dispatched, completing or settled.
			}
			}
		}
		return false;
	}

	/** Includes generator and driver queues, which are invisible to transport concurrency. */
	public boolean hasOutstandingOperations() {
		return enabled && !outstanding.isEmpty();
	}

	int outstandingOperationCount() {
		return enabled ? outstanding.size() : 0;
	}

	int inFlightOperationCount() {
		return enabled
						? (int) outstanding.stream()
										.filter(operationKey -> {
											final var state = stateOf(operationKey.value);
											return state == OperationLifecycleState.DISPATCHED
															|| state == OperationLifecycleState.COMPLETING;
										})
										.count()
						: 0;
	}

	private boolean transition(
					final O op,
					final OperationLifecycle lifecycle,
					final OperationLifecycleState next) {
		if (lifecycle.isTracked()) {
			synchronized (lifecycle) {
				if (next == OperationLifecycleState.DRIVER_QUEUED && dispatchDeadlineReached()) {
					return false;
				}
				final boolean first = lifecycle.state() == OperationLifecycleState.NEW;
				final boolean changed = switch (next) {
				case GENERATOR_BUFFERED -> lifecycle.generatorBuffered();
				case DRIVER_QUEUED -> lifecycle.driverQueued();
				case DISPATCHED -> lifecycle.dispatched();
				case COMPLETING -> lifecycle.completionStarted();
				case TERMINAL -> lifecycle.terminal();
				case UNATTEMPTED -> lifecycle.unattempted();
				case UNRESOLVED -> lifecycle.unresolved();
				case NEW -> false;
				};
				if (changed && first) {
					selected.increment();
				}
				return changed;
			}
		}
		synchronized (compatibilityStates) {
			if (next == OperationLifecycleState.DRIVER_QUEUED && dispatchDeadlineReached()) {
				return false;
			}
			var compatibilityState = compatibilityState(op);
			final var current = compatibilityState == null
							? OperationLifecycleState.NEW
							: compatibilityState.state;
			if (next == OperationLifecycleState.GENERATOR_BUFFERED
							&& current == OperationLifecycleState.TERMINAL) {
				// Legacy result() implementations may recycle the same operation instance and
				// cannot attach a fresh lifecycle. Preserve that circulation behavior while
				// lifecycle-aware implementations retain per-attempt stale-callback protection.
				compatibilityState.state = next;
				compatibilityState.circulation++;
				compatibilityState.driverCreated = false;
				selected.increment();
				return true;
			}
			if (!current.canTransitionTo(next)) {
				return false;
			}
			if (compatibilityState == null) {
				compatibilityState = new CompatibilityState();
				compatibilityStates.put(
								new WeakIdentityKey<>(op, compatibilityReferences), compatibilityState);
			}
			compatibilityState.state = next;
			if (next == OperationLifecycleState.GENERATOR_BUFFERED || next == OperationLifecycleState.DRIVER_QUEUED) {
				// A new circulation: driverCreatedQueued marks it again when the driver created it.
				compatibilityState.driverCreated = false;
			}
			if (current == OperationLifecycleState.NEW) {
				selected.increment();
			}
			return true;
		}
	}

	/** Returns the tracked or compatibility-sidecar state for one operation identity. */
	public OperationLifecycleState stateOf(final O op) {
		final var lifecycle = lifecycle(op);
		if (lifecycle.isTracked()) {
			return lifecycle.state();
		}
		synchronized (compatibilityStates) {
			final var compatibilityState = compatibilityState(op);
			return compatibilityState == null
							? OperationLifecycleState.NEW
							: compatibilityState.state;
		}
	}

	private CompatibilityState compatibilityState(final O op) {
		WeakIdentityKey<?> staleKey;
		while ((staleKey = (WeakIdentityKey<?>) compatibilityReferences.poll()) != null) {
			compatibilityStates.remove(staleKey);
		}
		return compatibilityStates.get(new WeakIdentityKey<>(op));
	}

	private OperationLifecycle lifecycle(final O op) {
		final var lifecycle = op.lifecycle();
		return lifecycle == null ? OperationLifecycle.untracked() : lifecycle;
	}

	private static <T> IdentityKey<T> identityKey(final T value) {
		return new IdentityKey<>(value);
	}
}

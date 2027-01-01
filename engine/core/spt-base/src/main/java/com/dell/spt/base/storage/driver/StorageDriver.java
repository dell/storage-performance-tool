package com.dell.spt.base.storage.driver;

import com.dell.spt.base.item.op.data.range.RangeReadPolicy;
import com.dell.spt.base.storage.driver.range.RangeReadDriverFactory;
import com.dell.spt.base.storage.driver.endpoint.EndpointSelectionDriverFactory;
import com.dell.spt.base.storage.driver.nic.NicSetDriverFactory;
import static com.dell.spt.base.Constants.KEY_CLASS_NAME;
import static com.dell.spt.base.Constants.KEY_STEP_ID;

import com.dell.spt.base.concurrent.Daemon;
import com.dell.spt.base.concurrent.DaemonBase;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.config.EndpointSelectionConfig;
import com.dell.spt.base.config.NicSetConfig;
import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.ItemFactory;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.load.lifecycle.OperationLifecycleTracker;
import com.dell.spt.base.metrics.snapshot.DriverStatsSnapshot;
import com.dell.spt.base.concurrent.AsyncRunnable;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.confuse.Config;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.logging.log4j.CloseableThreadContext;

/** Core contract for storage drivers that execute load operations. */
public interface StorageDriver<I extends Item, O extends Operation<I>>
				extends Daemon, Output<O> {

	int BUFF_SIZE_MIN = 0x1_000;
	int BUFF_SIZE_MAX = 0x1_000_000;

	void operationResultOutput(final Output<O> opResultOut);

	List<I> list(
					final ItemFactory<I> itemFactory,
					final String path,
					final String prefix,
					final int idRadix,
					final I lastPrevItem,
					final int count)
					throws IOException;

	default List<I> list(
					final ItemFactory<I> itemFactory,
					final String path,
					final String prefix,
					final int idRadix,
					final I lastPrevItem,
					final int count,
					final ListOptions options)
					throws IOException {
		return list(itemFactory, path, prefix, idRadix, lastPrevItem, count);
	}

	@Override
	boolean put(final O op);

	@Override
	int put(final List<O> ops, final int from, final int to);

	@Override
	int put(final List<O> ops);

	/** Returns the maximum concurrent operations supported, or 0 when unlimited. */
	int concurrencyLimit();

	default String driverType() {
		return getClass().getSimpleName();
	}

	default boolean metadataIntegrityEnabled() {
		return false;
	}

	/**
	 * Returns the counts and levels this driver keeps about itself, or {@code null} when it keeps
	 * none.
	 *
	 * <p>Metrics threads call this at any time, also while the driver closes and afterwards. An
	 * implementation must not block on the per-operation route and must not use resources that
	 * close releases.
	 */
	default DriverStatsSnapshot driverStats() {
		return null;
	}

	/** Returns whether this driver explicitly handles first-class standalone DELETE requests. */
	default boolean supportsStandaloneDeleteRequests() {
		return false;
	}

	/**
	 * How this driver publishes a composite operation's results. Every {@code mixed} step reads it
	 * once, at setup: on a driver that declares {@link CompositeResults#IN_PARTS} or
	 * {@link CompositeResults#ONE_RESULT} it retires a composite operation once, counts out an
	 * operation the driver accepted but never sent, and, when count-limited, caps its dispatch at its
	 * count. The default is {@link CompositeResults#UNDECLARED}, which keeps such a step as it was
	 * before: every result retires an operation, nothing is counted out at the stop, and there is no
	 * cap, so a count-limited step can run past its count. A driver that wraps another returns the
	 * wrapped driver's value.
	 */
	default CompositeResults compositeResults() {
		return CompositeResults.UNDECLARED;
	}

	/** Returns a terminal asynchronous driver failure for the load-step thread to rethrow. */
	default IntegrityTerminalException terminalFailure() {
		return null;
	}

	int activeOpCount();

	long scheduledOpCount();

	long completedOpCount();

	boolean isIdle();

	/** Returns the operation lifecycle used by the driver and load step. */
	default OperationLifecycleTracker<O> operationLifecycle() {
		return OperationLifecycleTracker.disabled();
	}

	/** Closes admission without terminating requests which already reached dispatch. */
	default void closeAdmission() {}

	/**
	 * Asks the driver to log only the first few missing-object (404) read failures of its step at WARN, and
	 * the rest at DEBUG, with one closing count. Called for random-item reads, where one missing object can
	 * fail many times. A driver that doesn't support it ignores it.
	 */
	default void limitMissingObjectWarnings() {}

	/** Recovers operations retained before actual dispatch. */
	default List<O> recoverQueuedOperations() {
		return List.of();
	}

	void adjustIoBuffers(final long avgTransferSize, final OpType opType);

	/**
	 * Legacy compatibility hook. Direct driver resubmission bypasses the shared
	 * generator and can prevent undispatched input items from entering circulation,
	 * so this method no longer enables an optimization.
	 *
	 * @param concurrencyThreshold ignored
	 * @deprecated always a no-op; completed operations must return through the load generator
	 */
	@Deprecated
	default void enableFastRecycle(final int concurrencyThreshold) {}

	/**
	 * Legacy compatibility hook for the removed direct fast-recycle path.
	 *
	 * @deprecated always a no-op; generator and dispatch tasks retain their normal lifecycle
	 */
	@Deprecated
	default void enableFastRecycleQuiesce() {}

	@Override
	AsyncRunnable stop();

	@Override
	void close() throws IOException;

	/**
	 * Creates a storage driver instance using registered extensions.
	 *
	 * @param extensions the resolved runtime extensions
	 * @param storageConfig storage sub-config (also specifies the particular storage driver type)
	 * @param dataInput the data input used to produce/reproduce the data
	 * @param verifyFlag verify the data on read or not
	 * @param stepId scenario step id for logging purposes
	 * @param <I> item type
	 * @param <O> load operation type
	 * @return the storage driver instance
	 * @throws IllegalArgumentException if load config either storage config is null
	 * @throws InterruptedException may be thrown by a specific storage driver constructor
	 * @throws IllegalConfigurationException if no storage driver implementation was found
	 */
	@SuppressWarnings("unchecked")
	static <I extends Item, O extends Operation<I>> StorageDriver<I, O> instance(
					final List<Extension> extensions,
					final Config storageConfig,
					final DataInput dataInput,
					final boolean verifyFlag,
					final int batchSize,
					final String stepId)
					throws IllegalArgumentException, InterruptedException, IllegalConfigurationException {
		return instance(extensions, storageConfig, dataInput, verifyFlag, batchSize, stepId, null);
	}

	/** Construct a range-only driver only through an explicit factory opt-in. */
	@SuppressWarnings("unchecked")
	static <I extends Item, O extends Operation<I>> StorageDriver<I, O> instance(
					final List<Extension> extensions, final Config storageConfig, final DataInput dataInput,
					final boolean verifyFlag, final int batchSize, final String stepId,
					final RangeReadPolicy rangePolicy) throws InterruptedException {
		try (final var ctx = CloseableThreadContext.put(KEY_STEP_ID, stepId)
						.put(KEY_CLASS_NAME, StorageDriver.class.getSimpleName())) {

			if (storageConfig == null) {
				throw new IllegalArgumentException("Null storage config");
			}

			final var factories = extensions.stream()
							.filter(StorageDriverFactory.class::isInstance)
							.map(factory -> (StorageDriverFactory<I, O, ?>) factory)
							.collect(Collectors.toList());

			final var driverType = storageConfig.stringVal("driver-type");

			final var selectedFactory = factories.stream()
							.filter(factory -> driverType.equals(factory.id()))
							.findFirst()
							.orElseThrow(() -> {
								final var types = Arrays.toString(factories.stream().map(StorageDriverFactory::id).toArray());
								return IllegalConfigurationException.publicFailure(
												"Failed to create the storage driver for the type \"" + driverType + "\", available types: "
																+ types,
												"Unknown storage.driver.type value; available types: " + types,
												null);
							});
			Loggers.MSG.info(
							"{}: creating the storage driver instance for the type \"{}\"", stepId, driverType);

			final var endpointSelection = EndpointSelectionConfig.selection(storageConfig);
			if (!EndpointSelectionConfig.DEFAULT_SELECTION.equals(endpointSelection)
							&& !(selectedFactory instanceof EndpointSelectionDriverFactory<?, ?, ?>)) {
				// The driver type is a factory's own id here; the selection is the configured text
				throw IllegalConfigurationException.publicFailure(
								"storage.net.endpoint.selection=" + endpointSelection
												+ " is not supported by the storage driver type \"" + driverType
												+ "\"; use the Netty s3 driver or the default selection",
								"a storage.net.endpoint.selection other than default is not supported by the storage driver type \""
												+ driverType + "\"; use the Netty s3 driver or the default selection",
								null);
			}
			if (NicSetConfig.isSet(storageConfig)) {
				if (!(selectedFactory instanceof NicSetDriverFactory<?, ?, ?>)) {
					throw IllegalConfigurationException.publicFailure(
									"storage.net.interfaces is not supported by the storage driver type \"" + driverType
													+ "\"; use the Netty s3 or s3-rdma driver");
				}
				NicSetConfig.requireNoRdmaAddress(storageConfig);
			}

			if (rangePolicy != null) {
				if (verifyFlag || !com.dell.spt.base.config.RangeReadConfig.DRIVER_TYPE.equals(driverType)
								|| !(selectedFactory instanceof RangeReadDriverFactory<?, ?, ?>)) {
					throw IllegalConfigurationException.publicFailure(
									"load.op.read.range requires an opt-in Netty s3 factory without verification");
				}
			}
			// A constructor that throws leaves no reference here: the scope releases what it acquired.
			try (final var construction = DaemonBase.openConstructionScope()) {
				final StorageDriver<I, O> driver = rangePolicy != null
								? ((RangeReadDriverFactory<I, O, ?>) selectedFactory)
												.createRangeRead(stepId, dataInput, storageConfig, batchSize, rangePolicy)
								: selectedFactory.create(stepId, dataInput, storageConfig, verifyFlag, batchSize);
				construction.succeeded();
				return driver;
			}
		}
	}
}

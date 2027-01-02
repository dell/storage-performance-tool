package com.dell.spt.load.step.mixed;

import com.dell.spt.base.control.run.RunTerminalException;
import com.dell.spt.base.integrity.IntegrityTerminalException;
import com.dell.spt.base.concurrent.ServiceTaskExecutor;
import com.dell.spt.base.config.ConstantValueInputImpl;
import com.dell.spt.base.config.NicSetConfig;
import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.data.DataDedupeConfig;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.env.Extension;
import com.dell.spt.base.item.DataItemImpl;
import com.dell.spt.base.item.IntegrityManifestDataItem;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.ItemFactory;
import com.dell.spt.base.item.ItemType;
import com.dell.spt.base.item.io.ItemInfoFileOutput;
import com.dell.spt.base.item.io.ItemInputFactory;
import com.dell.spt.base.item.io.ItemTimingMetricsFileOutput;
import com.dell.spt.base.item.io.NewDataItemInput;
import com.dell.spt.base.item.naming.ItemNameInputFactory;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.OperationsBuilder;
import com.dell.spt.base.item.op.composite.CompositeOperation;
import com.dell.spt.base.item.op.data.DataOperationsBuilderImpl;
import com.dell.spt.base.item.op.partial.PartialOperation;
import com.dell.spt.base.load.step.local.ContextInitResources;
import com.dell.spt.base.load.step.local.LoadStepLocalBase;
import com.dell.spt.base.load.step.local.context.LoadStepContextImpl;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import com.dell.spt.base.metrics.MetricsManager;
import com.dell.spt.base.metrics.context.MetricsContext;
import com.dell.spt.base.storage.Credential;
import com.dell.spt.base.storage.driver.CompositeOperationSupport;
import com.dell.spt.base.storage.driver.CompositeResults;
import com.dell.spt.base.storage.driver.StorageDriver;
import com.dell.spt.base.util.BinarySizeFormat;
import com.dell.spt.base.storage.driver.bucket.TargetBucketSet;
import com.github.akurilov.commons.io.Input;
import com.github.akurilov.commons.io.Output;
import com.github.akurilov.commons.reflection.TypeUtil;
import com.github.akurilov.commons.system.SizeInBytes;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.exceptions.InvalidValuePathException;
import com.github.akurilov.confuse.exceptions.InvalidValueTypeException;
import com.github.akurilov.confuse.impl.BasicConfig;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.ThreadContext;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntSupplier;

import static com.github.akurilov.commons.collection.TreeUtil.reduceForest;
import static com.github.akurilov.commons.lang.Exceptions.throwUnchecked;
import static com.github.akurilov.confuse.Config.deepToMap;

/**
 * Local (single-node) implementation of the mixed workload load step.
 *
 * <p>Uses a single {@link MixedLoadGenerator} with a pre-shuffled {@link OpSchedule}
 * to drive all operation types through one {@link StorageDriver}. This eliminates the
 * concurrency waste and distribution skew of the multi-generator model.
 *
 * <p>PUT-created items are:
 * <ol>
 *   <li>Written to {@code item.output.file}, by default {@code put-remaining.csv} in the step's
 *       log directory, for post-run cleanup. Exact remaining-set generation is deferred.
 *   <li>Pushed into the {@link PoolItemInput} delete queue when the mix has DELETE, so
 *       freshly-written objects are eligible for deletion in the same run.
 * </ol>
 */
@SuppressWarnings({"unchecked", "rawtypes"
})
public final class MixedLoadStepLocal extends LoadStepLocalBase {

	static final String DELETE_ITEMS_FILE = "load-op-delete-input-file";

	private volatile MixedLoadGenerator mixedGenerator;

	public MixedLoadStepLocal(
					final Config baseConfig,
					final List<Extension> extensions,
					final List<Config> contextConfigs,
					final MetricsManager metricsManager) {
		super(baseConfig, extensions, contextConfigs, metricsManager);
	}

	@Override
	protected IntSupplier actualConcurrencyGauge(final int index, final OpType opType) {
		return () -> {
			final MixedLoadGenerator generator = mixedGenerator;
			if (generator != null) {
				return generator.inFlightCount(opType);
			}
			return stepContextActiveOpCount(index);
		};
	}

	@Override
	public String getTypeName() {
		return MixedLoadStepExtension.TYPE;
	}

	@Override
	protected boolean mixesOperations() {
		return true;
	}

	/** Every sub-load's configuration over the base, as this step builds its one context. */
	@Override
	protected Config effectiveConfig(final int contextIndex) {
		return mergedConfig(config, ctxConfigs);
	}

	/**
	 * The configuration a mixed step runs: the base with each context over it in turn, so each value
	 * comes from the last context, or from the base when there is none. The client reads the same.
	 */
	static Config mergedConfig(final Config base, final List<Config> contexts) {
		final List<Map<String, Object>> trees = new ArrayList<>(1 + (contexts == null ? 0 : contexts.size()));
		trees.add(deepToMap(base));
		if (contexts != null) {
			contexts.forEach(context -> trees.add(deepToMap(context)));
		}
		try {
			return new BasicConfig(base.pathSep(), base.schema(), reduceForest(trees));
		} catch (final InvalidValuePathException | InvalidValueTypeException e) {
			throw new IllegalStateException("Mixed workload scenario syntax error", e);
		}
	}

	/**
	 * Warns once, at the step's start on this engine, that the step does not apply its rate limit:
	 * the mixed generator has no rate throttle, so the step runs unpaced. The rate is read from the
	 * merged configuration, so with appended contexts it is the last context's value, as for every
	 * other mixed setting. Only a log line; the step's load is unchanged.
	 */
	static void warnIfRateLimitSet(final String stepId, final double rate) {
		if (rate > 0) {
			Loggers.ERR.warn(
							"{}: a mixed step does not apply load.op.limit.rate; the rate limit of {} operations per"
											+ " second is ignored, and the step runs its operations without a rate limit",
							stepId,
							rate);
		}
	}

	@Override
	protected void init() {
		try (final var pending = new ContextInitResources()) {
			init(pending);
		}
	}

	private void init(final ContextInitResources pending) {

		// ── 1. Merge base config with all context configs ──────────────────
		final List<Map<String, Object>> trees = new ArrayList<>(1 + ctxConfigs.size());
		trees.add(deepToMap(config));
		for (final Config ctx : ctxConfigs) {
			trees.add(deepToMap(ctx));
		}
		final Map<String, Object> mergedTree = reduceForest(trees);

		Config mergedConfig;
		try {
			mergedConfig = new BasicConfig(config.pathSep(), config.schema(), mergedTree);
		} catch (final InvalidValuePathException | InvalidValueTypeException e) {
			LogUtil.exception(Level.FATAL, e, "Mixed workload scenario syntax error");
			throwUnchecked(e);
			return;
		}

		// ── 2. Resolve step ID ─────────────────────────────────────────────
		// The id names the step, so it comes from the base, which the client gives the step's id. A
		// context is a copy of the base made when it was appended, before the id was resolved.
		final Config baseStepCfg = config.configVal("load-step");
		final String stepId = baseStepCfg.boolVal("idAutoGenerated")
						? "mixed_" + LogUtil.getDateTimeStamp()
						: baseStepCfg.stringVal("id");
		final Config loadStepCfg = mergedConfig.configVal("load-step");
		loadStepCfg.val("id", stepId);
		loadStepCfg.val("idAutoGenerated", false);
		ThreadContext.put("step_id", stepId);

		// ── 3. Common config values ────────────────────────────────────────
		final Config storageConfig = mergedConfig.configVal("storage");
		final Config outputConfig = mergedConfig.configVal("output");
		final Config metricsConfig = outputConfig.configVal("metrics");
		final boolean colorFlag = outputConfig.boolVal("color");
		final Config loadConfig = mergedConfig.configVal("load");
		final int batchSize = loadConfig.intVal("batch-size");
		final boolean tracePersist = outputConfig.boolVal("metrics-trace-persist");
		final Config itemConfig = mergedConfig.configVal("item");
		final Config dataConfig = itemConfig.configVal("data");
		final Config dataInputConfig = dataConfig.configVal("input");
		final Config dataLayerConfig = dataInputConfig.configVal("layer");
		final int concurrencyLimit = storageConfig.intVal("driver-limit-concurrency");
		final double rateLimit = loadConfig.configVal("op").configVal("limit").doubleVal("rate");

		final Object itemDataSizeRaw = mergedConfig.val("item-data-size");
		final SizeInBytes itemDataSize = itemDataSizeRaw instanceof String
						? BinarySizeFormat.parseSize((String) itemDataSizeRaw)
						: new SizeInBytes(TypeUtil.typeConvert(itemDataSizeRaw, long.class));

		final ItemType itemType = ItemType.valueOf(itemConfig.stringVal("type").toUpperCase(Locale.ROOT));
		final ItemFactory itemFactory = ItemType.getItemFactory(itemType);

		// ── 4. Read weights → build OpSchedule ─────────────────────────────
		final int getWeight = mergedConfig.intVal("load-op-weights-get");
		final int putWeight = mergedConfig.intVal("load-op-weights-put");
		final int deleteWeight = mergedConfig.intVal("load-op-weights-delete");
		final int statWeight = mergedConfig.intVal("load-op-weights-stat");

		final int nonZero = (getWeight > 0 ? 1 : 0) + (putWeight > 0 ? 1 : 0)
						+ (deleteWeight > 0 ? 1 : 0) + (statWeight > 0 ? 1 : 0);
		if (nonZero < 2) {
			throw new IllegalStateException("MixedLoad requires at least 2 non-zero op weights");
		}

		final Map<OpType, Integer> weightMap = new EnumMap<>(OpType.class);
		if (getWeight > 0)
			weightMap.put(OpType.READ, getWeight);
		if (putWeight > 0)
			weightMap.put(OpType.CREATE, putWeight);
		if (deleteWeight > 0)
			weightMap.put(OpType.DELETE, deleteWeight);
		if (statWeight > 0)
			weightMap.put(OpType.STAT, statWeight);
		final OpSchedule schedule = new OpSchedule(weightMap);

		Loggers.MSG.info("MixedLoad: {} active ops, concurrency {}, schedule {}",
						nonZero, concurrencyLimit, weightMap);

		// ── 5. Load seed items → build PoolItemInput ───────────────────────
		final String itemInputFile = resolveItemInputFile(mergedConfig);
		final List seedItems = new ArrayList();
		if (itemInputFile != null && !itemInputFile.isEmpty()) {
			loadSeedItems(itemInputFile, seedItems, itemFactory);
		}
		requireSeedItems(seedItems, getWeight, statWeight);
		final PoolItemInput pool = new PoolItemInput(seedItems);

		// Pre-populate delete queue from explicit file if provided
		final String deleteItemsFile = resolveDeleteItemsFile(mergedConfig);
		if (deleteItemsFile != null && !deleteItemsFile.isEmpty()) {
			loadDeleteItems(deleteItemsFile, pool, itemFactory);
		}

		// ── 6. Initialise DataInput ────────────────────────────────────────
		final var dedupe = DataDedupeConfig.settings(dataConfig);
		final DataInput dataInput;
		try {
			final Object dataLayerSizeRaw = dataLayerConfig.val("size");
			final SizeInBytes dataLayerSize = dataLayerSizeRaw instanceof String
							? BinarySizeFormat.parseSize((String) dataLayerSizeRaw)
							: new SizeInBytes(TypeUtil.typeConvert(dataLayerSizeRaw, int.class));
			dataInput = DataInput.instance(
							dataInputConfig.stringVal("file"),
							dataInputConfig.stringVal("seed"),
							dataLayerSize,
							dataLayerConfig.intVal("cache"),
							dataLayerConfig.boolVal("heap"),
							dataInputConfig.doubleVal("compressibility"),
							dataConfig.boolVal("dedupable"),
							dedupe.ratio(), dedupe.unitBytes(), dedupe.salt());
		} catch (final IOException e) {
			throw new IllegalStateException("Failed to initialize the data input", e);
		}

		// ── 7. put-remaining.csv path ──────────────────────────────────────
		// In a distributed step the client names each remote slice's file and collects them all. The
		// client moves the file a context gives into the base, which is where it names a remote slice's.
		final String itemOutputFile = resolveItemOutputFile(config, mergedConfig);
		final Path putRemainingFilePath = itemOutputFile != null
						? Paths.get(itemOutputFile)
						: defaultPutRemainingFile(stepId);

		// ── 8. Create single StorageDriver ─────────────────────────────────
		final StorageDriver driver;
		try {
			final boolean effectiveVerifyFlag = effectiveVerifyFlag(
							dataConfig.boolVal("verify"), dataConfig.boolVal("dedupable"), dedupe.ratio(), stepId);
			if (putWeight > 0) {
				NicSetConfig.requireSupportedWorkload(
								storageConfig, OpType.CREATE, itemConfig.configVal("input").stringVal("path"));
			}
			driver = StorageDriver.instance(
							extensions, storageConfig, dataInput,
							effectiveVerifyFlag, batchSize, stepId);
			pending.hold(driver);
			driver.adjustIoBuffers(itemDataSize.get(), OpType.NOOP);
		} catch (final IllegalConfigurationException | InterruptedException e) {
			throw new IllegalStateException("Failed to initialize storage driver", e);
		}

		// ── 9. Create per-op-type OperationsBuilders ───────────────────────
		final Config authConfig = storageConfig.configVal("auth");
		final var uid = authConfig.stringVal("uid");
		final var secret = authConfig.stringVal("secret");
		final Credential cred = (uid == null && secret == null)
						? Credential.NONE
						: Credential.getInstance(uid, secret);
		final Input credInput = new ConstantValueInputImpl(cred);

		final var inputConfig = itemConfig.configVal("input");
		var itemInputPath = inputConfig.stringVal("path");
		if (itemInputPath != null && itemInputPath.indexOf('/') != 0) {
			itemInputPath = '/' + itemInputPath;
		}

		// Output path for CREATE ops (bucket prefix)
		final String outputPath = itemConfig.stringVal("output-path");

		// Multipart threshold — same logic as LoadGeneratorBuilderImpl
		final Config rangesConfig = itemConfig.configVal("data-ranges");
		final long sizeThreshold;
		final var sizeThresholdRaw = rangesConfig.val("threshold");
		if (sizeThresholdRaw instanceof String) {
			sizeThreshold = BinarySizeFormat.parseFixedSize((String) sizeThresholdRaw);
		} else {
			sizeThreshold = TypeUtil.typeConvert(sizeThresholdRaw, long.class);
		}
		requireCompositeSupport(driver, getWeight > 0, putWeight > 0, sizeThreshold);

		final Map<OpType, OperationsBuilder> builders = new EnumMap<>(OpType.class);
		int originIdx = 0;
		if (getWeight > 0)
			builders.put(OpType.READ, makeOpsBuilder(originIdx++, OpType.READ, itemInputPath, null, credInput, sizeThreshold));
		if (putWeight > 0)
			builders.put(OpType.CREATE, makePutBuilder(
							originIdx++, itemInputPath, outputPath, credInput, sizeThreshold, storageConfig, itemConfig));
		if (deleteWeight > 0)
			builders.put(OpType.DELETE, makeOpsBuilder(originIdx++, OpType.DELETE, itemInputPath, null, credInput, sizeThreshold));
		if (statWeight > 0)
			builders.put(OpType.STAT, makeOpsBuilder(originIdx++, OpType.STAT, itemInputPath, null, credInput, sizeThreshold));

		// ── 10. Create new-item input for CREATE ───────────────────────────
		final Input newItemInput;
		if (putWeight > 0) {
			newItemInput = createNewItemInput(itemConfig, itemFactory);
		} else {
			newItemInput = null;
		}

		// ── 11. Wire put-remaining.csv output for PUT completions ──────────
		final ItemInfoFileOutput putRemainingFileOut;
		if (putWeight > 0) {
			try {
				putRemainingFileOut = new ItemInfoFileOutput<>(putRemainingFilePath);
				pending.hold(putRemainingFileOut);
			} catch (final IOException e) {
				throw new IllegalStateException("Failed to open put-remaining.csv: " + putRemainingFilePath, e);
			}
		} else {
			putRemainingFileOut = null;
		}

		// ── 12. Create MixedLoadGenerator ──────────────────────────────────
		// The generator dispatches at most the count limit the step context reads, so the step runs
		// exactly that many operations, on a driver that declares how it publishes composite
		// results, read once here. On any other driver the step keeps its earlier route: no cap.
		final long countLimit = loadConfig.configVal("op").configVal("limit").longVal("count");
		final CompositeResults compositeResults = driver.compositeResults();
		final boolean capped = MixedLoadGenerator.capsDispatch(countLimit, compositeResults);
		if (MixedLoadGenerator.isCountLimit(countLimit) && !capped) {
			Loggers.MSG.info(
							"MixedLoad: the storage driver {} does not declare how it publishes composite results"
											+ " (StorageDriver.compositeResults), so the count limit {} is applied as before,"
											+ " and the step may run past it",
							driver.getClass().getName(),
							countLimit);
		}
		final MixedLoadGenerator generator = new MixedLoadGenerator(
						ServiceTaskExecutor.TASK_EXECUTOR, schedule, pool, builders,
						driver, concurrencyLimit, newItemInput, capped ? countLimit : 0);
		generator.compositeResults(compositeResults);
		pending.hold(generator);
		this.mixedGenerator = generator;

		// ── 13. Register metrics ───────────────────────────────────────────
		originIdx = 0;
		if (getWeight > 0)
			initMetrics(originIdx++, OpType.READ, concurrencyLimit, metricsConfig, itemDataSize, colorFlag);
		if (putWeight > 0)
			initMetrics(originIdx++, OpType.CREATE, concurrencyLimit, metricsConfig, itemDataSize, colorFlag);
		if (deleteWeight > 0)
			initMetrics(originIdx++, OpType.DELETE, concurrencyLimit, metricsConfig, itemDataSize, colorFlag);
		if (statWeight > 0)
			initMetrics(originIdx++, OpType.STAT, concurrencyLimit, metricsConfig, itemDataSize, colorFlag);

		// Build the per-op MetricsContext map for result routing
		final Map<OpType, MetricsContext> metricsCtxByOpType = new EnumMap<>(OpType.class);
		originIdx = 0;
		if (getWeight > 0)
			metricsCtxByOpType.put(OpType.READ, metricsContexts.get(originIdx++));
		if (putWeight > 0)
			metricsCtxByOpType.put(OpType.CREATE, metricsContexts.get(originIdx++));
		if (deleteWeight > 0)
			metricsCtxByOpType.put(OpType.DELETE, metricsContexts.get(originIdx++));
		if (statWeight > 0)
			metricsCtxByOpType.put(OpType.STAT, metricsContexts.get(originIdx++));

		// ── 14. Create single LoadStepContextImpl with per-op metrics map ──
		// Use the first MetricsContext as the primary (for isDone checks).
		// The metricsCtxByOpType map handles per-op routing in put().
		final var stepCtx = new LoadStepContextImpl(
						stepId, generator, driver,
						metricsContexts.get(0),
						metricsCtxByOpType,
						loadConfig, tracePersist, null);
		pending.ownedBy(stepCtx, generator, driver);
		stepCtx.bucketRecorder(initBucketMetrics(mergedConfig, metricsContexts.get(0), metricsCtxByOpType));

		// ── 14b. Wrap the driver result output to release generator permits ──
		// The LoadStepContextImpl constructor sets itself as the driver's
		// operationResultOutput.  We replace it with a thin wrapper that
		// retires each operation the generator dispatched, counting it out of
		// flight and releasing one MixedLoadGenerator concurrency permit, then
		// delegates every result to the original step context unchanged.
		// This prevents the generator from flooding the driver's input queue.
		// On a driver that declares its composite results the wrapper retires an
		// operation once, at its last result (see endsOperation); on any other
		// driver it retires one at every result, as before. Chosen here, once.
		final boolean compositeResultsDeclared = compositeResults == CompositeResults.IN_PARTS
						|| compositeResults == CompositeResults.ONE_RESULT;
		final Output resultOutput = !compositeResultsDeclared
						? new Output() {
							@Override
							public boolean put(final Object op) {
								generator.onOperationCompleted((Operation) op);
								generator.releasePermit();
								return stepCtx.put((Operation) op);
							}

							@Override
							public int put(final List ops, final int from, final int to) {
								for (int i = from; i < to; i++) {
									generator.onOperationCompleted((Operation) ops.get(i));
									generator.releasePermit();
								}
								return stepCtx.put((List) ops, from, to);
							}

							@Override
							public int put(final List ops) {
								return put(ops, 0, ops.size());
							}

							@Override
							public Input getInput() {
								return stepCtx.getInput();
							}

							@Override
							public void close() throws Exception { /* stepCtx lifecycle managed by LoadStepLocalBase */ }
						}
						: new Output() {
							@Override
							public boolean put(final Object op) {
								retire(generator, (Operation) op, compositeResults);
								return stepCtx.put((Operation) op);
							}

							@Override
							public int put(final List ops, final int from, final int to) {
								for (int i = from; i < to; i++) {
									retire(generator, (Operation) ops.get(i), compositeResults);
								}
								return stepCtx.put((List) ops, from, to);
							}

							@Override
							public int put(final List ops) {
								return put(ops, 0, ops.size());
							}

							@Override
							public Input getInput() {
								return stepCtx.getInput();
							}

							@Override
							public void close() throws Exception { /* stepCtx lifecycle managed by LoadStepLocalBase */ }
						};
		// A capped step also counts each final result the step context does not count, so the step
		// can end once every operation it dispatched has ended. A step with no count limit (0, or
		// Long.MAX_VALUE), or on a driver that does not declare its composite results, keeps the
		// wrapper above alone.
		driver.operationResultOutput(
						capped
										? new UncountedFinalResultOutput(
														resultOutput, generator, compositeResults == CompositeResults.IN_PARTS)
										: resultOutput);

		stepContexts.add(stepCtx);
		pending.handedOver();
		warnIfRateLimitSet(stepId, rateLimit);

		// ── 15. Wire operation results output (for put-remaining routing) ──
		// Only DELETE takes items from the delete queue. Without it the queue would hold every created
		// item until the step ends, and a long step would run out of heap.
		final boolean queueForDelete = deleteWeight > 0;
		stepCtx.operationsResultsOutput(new Output() {
			@Override
			public boolean put(final Object op) {
				if (op == null) {
					// null sentinel → close the file
					if (putRemainingFileOut != null) {
						try {
							putRemainingFileOut.close();
						} catch (final Exception e) {
							LogUtil.exception(Level.WARN, e, "Failed to close put-remaining output");
						}
					}
					return true;
				}
				if (op instanceof Operation) {
					final Operation o = (Operation) op;
					if (Operation.Status.SUCC.equals(o.status()) && OpType.CREATE.equals(o.type())) {
						if (queueForDelete) {
							pool.addDeleteItem((Item) o.item());
						}
						// Write to put-remaining.csv — pass the Operation, not the Item,
						// because ItemInfoFileOutput<O extends Operation> expects an Operation
						if (putRemainingFileOut != null) {
							putRemainingFileOut.put(o);
						}
					}
				}
				return true;
			}

			@Override
			public int put(final List ops, final int from, final int to) {
				for (int i = from; i < to; i++)
					put(ops.get(i));
				return to - from;
			}

			@Override
			public int put(final List ops) {
				for (final Object op : ops)
					put(op);
				return ops.size();
			}

			@Override
			public Input getInput() {
				return null;
			}

			@Override
			public void close() throws Exception {
				if (putRemainingFileOut != null)
					putRemainingFileOut.close();
			}
		});

		// ── 16. Timing metrics output ──────────────────────────────────────
		if (outputConfig.boolVal("metrics-timing-persist")) {
			final Path timingPath = Paths.get(
							System.getProperty("java.io.tmpdir"),
							"spt", "timingMetrics_" + stepId + "_mixed");
			try {
				final Output timingOut = new ItemTimingMetricsFileOutput<>(timingPath);
				stepCtx.operationsMetricsOutput(timingOut);
			} catch (final IOException e) {
				LogUtil.exception(Level.ERROR, e, "Failed to initialize timing metrics for mixed generator");
			}
		}
	}

	/**
	 * Retires {@code op} on the generator, counting it out of flight and releasing its concurrency
	 * permit, when {@code op} is the last result of an operation the generator dispatched; see
	 * {@link #endsOperation}. Both of the result wrapper's {@code put} methods call it, once per
	 * result, before the step context sees the result.
	 */
	static void retire(final MixedLoadGenerator generator, final Operation op, final CompositeResults compositeResults) {
		if (endsOperation(op, compositeResults)) {
			generator.onOperationCompleted(op);
			generator.releasePermit();
		}
	}

	/**
	 * Whether {@code op} is the last result of an operation the generator dispatched, which then
	 * leaves the generator's in-flight count and returns its permit. How the step tells depends on
	 * how the driver says it publishes composite results ({@code compositeResults}, read once at
	 * setup).
	 *
	 * <p>On a driver that does not say ({@link CompositeResults#UNDECLARED}, the interface default,
	 * for example a driver that wraps a cooperative one), every result ends its operation, as
	 * before: the step cannot tell a composite's first result from its last there. The step's result
	 * wrapper on such a driver retires every result without asking this.
	 *
	 * <p>On a driver that declares it, a part's result never ends one: the driver creates parts, and
	 * the generator never counted one in. An ordinary operation's result does, whatever its status:
	 * the step context, not this, decides whether a result is counted, and an {@code INTERRUPTED}
	 * result, which it does not count, still ends its operation. On a driver that publishes a
	 * composite as one result ({@link CompositeResults#ONE_RESULT}, the dummy driver), each composite
	 * result ends its operation.
	 *
	 * <p>On a driver that publishes a composite (multipart) operation in parts
	 * ({@link CompositeResults#IN_PARTS}, every cooperative driver), the composite has several
	 * results: its first pass (a multipart upload's initiation, or a split read's kickoff), each part
	 * attempt, and its finalization. Only the finalization, or a result after which the driver sends
	 * nothing more for it, ends it. A successful, unfinished CREATE or READ composite has parts to
	 * come. Every other composite result ends it: a finished one
	 * ({@link CompositeOperation#allSubOperationsDone()}), and an unfinished one whose status is not
	 * {@code SUCC}, a failure, {@code INTERRUPTED} or {@code PENDING}, after which the cooperative
	 * base expands nothing. That is wider than the clause {@code LoadStepContextImpl.put} uses to
	 * count a result: it counts an unfinished composite only when it failed, but an unfinished
	 * {@code INTERRUPTED} one still ends its operation here. A composite of another type has one
	 * result. An ordinary operation the driver created itself, such as an extension's child queued
	 * through the cooperative base's {@code enqueueChildOperation}, the generator never counted in
	 * either, so its result ends nothing: the tracker marks such an operation's lifecycle, which its
	 * result shares ({@link com.dell.spt.base.load.lifecycle.OperationLifecycle#isDriverCreated()}).
	 * An operation implementation that does not track its lifecycle carries no such mark, so its
	 * result ends an operation as before.
	 *
	 * <p>A known limit: an upload's abort that a driver leaves an unfinished success, with a part
	 * still in flight, looks like an initiation, and the cooperative base never finalizes that
	 * upload, so it keeps its permit and its in-flight count to the step's end. The {@code s3} and
	 * {@code s3-aws} drivers end an abort with the failure of the part that caused it, which retires
	 * it; the cooperative mock and {@code fs} do not.
	 */
	static boolean endsOperation(final Operation<?> op, final CompositeResults compositeResults) {
		if (compositeResults == CompositeResults.IN_PARTS) {
			if (op instanceof PartialOperation) {
				return false;
			}
			if (op instanceof CompositeOperation<?> composite) {
				if (composite.allSubOperationsDone() || op.status() != Operation.Status.SUCC) {
					return true;
				}
				final OpType type = op.type();
				return type != OpType.CREATE && type != OpType.READ;
			}
			return !op.lifecycle().isDriverCreated();
		}
		return compositeResults != CompositeResults.ONE_RESULT || !(op instanceof PartialOperation);
	}

	// ── Helpers ────────────────────────────────────────────────────────────────

	/**
	 * The item output file of the merged configuration, or else of the base; {@code null} for none.
	 * A context's empty value, merged over the base, must not hide the base's file.
	 */
	static String resolveItemOutputFile(final Config base, final Config merged) {
		final String mergedFile = merged.stringVal("item-output-file");
		if (mergedFile != null && !mergedFile.isEmpty()) {
			return mergedFile;
		}
		final String baseFile = base.stringVal("item-output-file");
		return baseFile != null && !baseFile.isEmpty() ? baseFile : null;
	}

	/** The file that lists a step's created items when {@code item.output.file} is not set. */
	static Path defaultPutRemainingFile(final String stepId) {
		final String homeDir = ThreadContext.get("home_dir");
		if (homeDir != null && !homeDir.isEmpty()) {
			return Paths.get(homeDir, "log", stepId, "put-remaining.csv");
		}
		return Paths.get(System.getProperty("user.dir"), "put-remaining-" + stepId + ".csv");
	}

	/**
	 * Creates the PUT builder. With more than one target bucket its new objects are spread over the
	 * members of the bucket set: generated from the output path's bucket, or the listed names.
	 */
	static DataOperationsBuilderImpl makePutBuilder(
					final int originIndex,
					final String inputPath,
					final String outputPath,
					final Input credInput,
					final long sizeThreshold,
					final Config storageConfig,
					final Config itemConfig) {
		final int bucketCount = TargetBucketSet.countOfStorage(storageConfig);
		final var names = TargetBucketSet.namesOfStorage(storageConfig);
		// a one-name list is a single target bucket at that name, whatever the output path's placeholder says
		final var singlePath = names.size() == 1 ? TargetBucketSet.memberPaths(outputPath, 1, names).get(0) : outputPath;
		final var builder = makeOpsBuilder(
						originIndex,
						OpType.CREATE,
						inputPath,
						singlePath != null ? new ConstantValueInputImpl<>(singlePath) : null,
						credInput,
						sizeThreshold);
		if (bucketCount > 1) {
			builder.targetBucketMembers(
							TargetBucketSet.memberPaths(outputPath, bucketCount, names),
							ItemNameInputFactory.shardCount(itemConfig.configVal("naming")));
		}
		return builder;
	}

	/**
	 * Refuses, at step start, a ranges threshold that would make composite READ or CREATE operations
	 * on a driver without composite support. The caller's {@link ContextInitResources} closes that
	 * driver, which no step context owns yet.
	 */
	static void requireCompositeSupport(
					final StorageDriver driver, final boolean reads, final boolean creates, final long sizeThreshold) {
		try {
			if (reads) {
				CompositeOperationSupport.requireSupport(driver, OpType.READ, sizeThreshold);
			}
			if (creates) {
				CompositeOperationSupport.requireSupport(driver, OpType.CREATE, sizeThreshold);
			}
		} catch (final IllegalConfigurationException e) {
			throw new IllegalStateException("Failed to initialize storage driver", e);
		}
	}

	/** Creates an {@link OperationsBuilder} for the given op type. */
	private static DataOperationsBuilderImpl makeOpsBuilder(
					final int originIndex,
					final OpType opType,
					final String inputPath,
					final Input<String> outputPathInput,
					final Input credInput,
					final long sizeThreshold) {
		final var builder = new DataOperationsBuilderImpl(originIndex);
		builder.opType(opType);
		builder.inputPath(inputPath);
		builder.outputPathInput(outputPathInput);
		builder.credentialInput(credInput);
		builder.sizeThreshold(sizeThreshold);
		return builder;
	}

	/** Creates a new-item input for CREATE operations. */
	private static Input createNewItemInput(final Config itemConfig, final ItemFactory itemFactory) {
		final var namingConfig = itemConfig.configVal("naming");
		final var itemNameInput = ItemNameInputFactory.fromConfig(namingConfig);

		final Object itemDataSizeRaw = itemConfig.val("data-size");
		final SizeInBytes dataSize;
		if (itemDataSizeRaw instanceof String) {
			dataSize = BinarySizeFormat.parseSize((String) itemDataSizeRaw);
		} else {
			dataSize = new SizeInBytes(TypeUtil.typeConvert(itemDataSizeRaw, long.class));
		}
		return new NewDataItemInput(itemFactory, itemNameInput, dataSize);
	}

	/** Resolves the seed items file path from config. */
	private static String resolveItemInputFile(final Config cfg) {
		try {
			return cfg.stringVal("item-input-file");
		} catch (final Exception e) {
			return null;
		}
	}

	/** Loads seed items from a file into the given list. Uses {@link ItemInputFactory} to handle
	 *  both CSV (.csv) and binary (temp slicer) formats automatically. */
	static void loadSeedItems(
					final String filePath,
					final List items,
					final ItemFactory factory) {
		loadItems("seed items file", filePath, factory, item -> items.add(readPoolItem(item)));
		Loggers.MSG.info("MixedLoad: loaded {} seed items from {}", items.size(), filePath);
	}

	/**
	 * The read pool copies each item it hands out by name, so a manifest row's bucket has to be in
	 * the name, as it is in an engine-format row. This keeps that copy, which runs per operation, as it is.
	 * The request path built from that name has no empty segments, so a key with one would address another
	 * object: it fails here, before any request.
	 */
	private static Object readPoolItem(final Object item) {
		if (item instanceof IntegrityManifestDataItem manifestItem) {
			final String key = manifestItem.name();
			if (key.startsWith("/") || key.endsWith("/") || key.contains("//")) {
				throw itemsFileFailure(
								"a key in the items file starts or ends with \"/\" or contains \"//\", which a mixed READ does not support",
								null);
			}
			return new DataItemImpl("/" + manifestItem.bucket() + "/" + key, 0, manifestItem.size());
		}
		return item;
	}

	/**
	 * Each engine reads from its own share of the items, so it needs at least one of them. A mix of
	 * only PUT and DELETE reads none, and starts with an empty read pool.
	 */
	static void requireSeedItems(final List seedItems, final int getWeight, final int statWeight) {
		if (seedItems.isEmpty() && (getWeight > 0 || statWeight > 0)) {
			throw itemsFileFailure(
							"GET/STAT weights are non-zero but an engine has no seed items; each engine needs at least one", null);
		}
	}

	/** Loads items from a file into the PoolItemInput's delete queue. */
	static void loadDeleteItems(
					final String filePath,
					final PoolItemInput pool,
					final ItemFactory factory) {
		final long count = loadItems("delete items file", filePath, factory, item -> pool.addDeleteItem((Item) item));
		// A slice isn't a .csv, and can be empty: the step's client checked the file it came from.
		if (count == 0 && filePath.endsWith(".csv")) {
			throw itemsFileFailure("delete items file has no items", null);
		}
		Loggers.MSG.info("MixedLoad: pre-populated DELETE queue with {} items from {}", count, filePath);
	}

	/** A file that can't be read in full ends the run: the mix it would leave isn't the one asked for. */
	private static long loadItems(
					final String label,
					final String filePath,
					final ItemFactory factory,
					final java.util.function.Consumer<Object> items) {
		if (!Files.exists(Paths.get(filePath))) {
			throw itemsFileFailure(label + " was not found", null);
		}
		long count = 0;
		try (final Input fileInput = ItemInputFactory.createFileItemInput(factory, filePath)) {
			if (fileInput == null) {
				throw itemsFileFailure(label + " could not be opened", null);
			}
			Object item;
			while ((item = fileInput.get()) != null) {
				items.accept(item);
				count++;
			}
		} catch (final java.io.EOFException eof) {
			// BinFileInput throws EOFException at end of stream — normal termination
		} catch (final RunTerminalException e) {
			throw e;
		} catch (final Exception e) {
			LogUtil.exception(Level.WARN, e, "MixedLoad: failed to load the items from {}", filePath);
			throw itemsFileFailure(label + " could not be read", e);
		}
		return count;
	}

	static RunTerminalException itemsFileFailure(final String message, final Throwable cause) {
		return new RunTerminalException(IntegrityTerminalException.Category.INPUT, "MixedLoad: " + message, cause);
	}

	/** Reads {@code load.op.delete.input.file} from the merged config. */
	static String resolveDeleteItemsFile(final Config cfg) {
		try {
			return cfg.stringVal(DELETE_ITEMS_FILE);
		} catch (final Exception e) {
			return null;
		}
	}
}

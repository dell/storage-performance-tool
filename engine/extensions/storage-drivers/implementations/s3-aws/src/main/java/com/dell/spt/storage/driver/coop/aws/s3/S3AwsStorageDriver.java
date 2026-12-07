package com.dell.spt.storage.driver.coop.aws.s3;

import static com.dell.spt.base.Exceptions.throwUncheckedIfInterrupted;

import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.integrity.IntegrityCsvArtifacts;
import com.dell.spt.base.integrity.IntegrityMetadataCodec;
import com.dell.spt.base.integrity.IntegrityResponseObserver;
import com.dell.spt.base.integrity.IntegrityVerificationResult;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.ItemFactory;
import com.dell.spt.base.item.ItemNamePaths;
import com.dell.spt.base.item.PathItem;
import com.dell.spt.base.item.VersionedItem;
import com.dell.spt.base.item.io.DataItemInputStream;
import com.dell.spt.base.item.op.OpType;
import com.dell.spt.base.item.op.composite.data.CompositeDataOperation;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.Operation.Status;
import com.dell.spt.base.item.op.deletion.DeleteRequestOperation;
import com.dell.spt.base.item.op.deletion.DeleteTarget;
import com.dell.spt.base.item.op.deletion.DeleteTransportResult;
import com.dell.spt.base.item.op.deletion.DeleteTransportTargetResult;
import com.dell.spt.base.item.op.deletion.DeleteVerificationCause;
import com.dell.spt.base.item.op.deletion.DeleteVerificationProbe;
import com.dell.spt.base.item.op.partial.data.PartialDataOperation;
import com.dell.spt.base.item.op.list.ListOperation;
import com.dell.spt.base.item.op.list.ListedObject;
import com.dell.spt.base.storage.Credential;
import com.dell.spt.base.storage.driver.ListDiscoveryProbe;
import com.dell.spt.base.storage.driver.ListOptions;
import com.dell.spt.base.storage.driver.StandaloneDeletePreparable;
import com.dell.spt.storage.driver.coop.nio.NioStorageDriverBase;
import com.github.akurilov.confuse.Config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.io.IOException;
import java.net.ConnectException;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.SdkPlugin;
import software.amazon.awssdk.core.SdkServiceClientConfiguration;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.interceptor.SdkInternalExecutionAttribute;
import software.amazon.awssdk.http.SdkHttpExecutionAttributes;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * AWS SDK implementation of S3 Storage Driver for SPT
 * Comparable to the legacy REST implementation in com.dell.spt.storage.driver.coop.netty.http.s3.S3StorageDriver
 */
public class S3AwsStorageDriver<I extends Item, O extends Operation<I>> extends NioStorageDriverBase<I, O>
				implements ListDiscoveryProbe, DeleteVerificationProbe, StandaloneDeletePreparable {

	private static final Logger LOG = LoggerFactory.getLogger(S3AwsStorageDriver.class);
	/**
	 * The engine's Errors logger, whose lines go to the step's errors.log. Named here because the
	 * driver compiles against the SLF4J API only, not the engine's Log4j loggers.
	 */
	private static final Logger ERR_LOG = LoggerFactory.getLogger("com.dell.spt.base.logging.Errors");

	/** How often the request watchdog looks at the requests in flight. */
	static final long WATCHDOG_TICK_MILLIS = 100;
	private static final long NOT_STOPPING = Long.MIN_VALUE;

	@Override
	protected boolean integrityAdditionalPayloadPassRequired(final O op) {
		return checksumEnabled && checksumAlgorithm != null
						&& (op instanceof CompositeDataOperation || checksumAlgorithm != ChecksumAlgorithm.SHA256
										|| crtSplitsPut(op.item()));
	}

	static final ExecutionAttribute<ListOperation<? extends PathItem>> LIST_TTFB_OPERATION_ATTRIBUTE = new ExecutionAttribute<>("sptListTtfbOperation");
	static final ExecutionInterceptor LIST_TTFB_INTERCEPTOR = new ListTtfbExecutionInterceptor();
	private static final SdkPlugin LIST_TTFB_SDK_PLUGIN = new ListTtfbSdkPlugin();
	static final ExecutionAttribute<DeleteRequestOperation> DELETE_TIMING_OPERATION_ATTRIBUTE = new ExecutionAttribute<>("sptDeleteTimingOperation");
	static final ExecutionInterceptor DELETE_TIMING_INTERCEPTOR = new DeleteTimingExecutionInterceptor();
	private static final SdkPlugin DELETE_TIMING_SDK_PLUGIN = new DeleteTimingSdkPlugin();

	// S3 API constants for multipart upload
	private static final String KEY_UPLOAD_ID = "uploadId";
	/** A part's checksum, as the target returned it, by this prefix and the part's 1-based number. */
	private static final String KEY_PART_CHECKSUM_PREFIX = "checksum_";
	private static final String KEY_MPU_ABORT = "mpuAbort";
	private static final String KEY_MPU_FAILURE = "mpuFailure";
	private static final String DELETE_TRANSPORT_FAILURE = "AWS SDK DELETE request failed";
	private static final char LEGACY_VERSION_SEPARATOR = '~';
	private static final Pattern LEGACY_VERSION_ID_PATTERN = Pattern.compile("[a-zA-Z0-9._-]+");

	private record VersionedObjectIdentity(String key, String versionId) {}

	private final S3AsyncClient s3AsyncClient;
	private final Supplier<S3AsyncClient> exactVersionS3ClientSupplier;
	private S3AsyncClient exactVersionS3Client;
	private boolean exactVersionS3ClientClosed;
	private final S3AsyncClient standaloneDeleteS3Client;
	private final SdkAsyncHttpClient standaloneDeleteHttpClient;
	private final S3AwsStandaloneDeleteResources.Lazy lazyStandaloneDeleteResources;
	private final ExecutorService uploadExecutor; // Dedicated for upload operations
	private final String bucketName;
	private final boolean checksumEnabled;
	private final ChecksumAlgorithm checksumAlgorithm;
	private final boolean versioningEnabled;
	private final boolean taggingEnabled;
	private final Map<String, String> objectTags;
	private final long smallObjectThresholdBytes;
	private final long partSizeBytes;
	/**
	 * The object size above which the CRT client sends a PUT as a multipart upload of its own; 0 on a
	 * driver built without its constructor.
	 */
	private final long crtMinimumPartSizeBytes;
	private final AtomicBoolean stallFailureReported = new AtomicBoolean();
	private final AtomicBoolean timeoutFailureReported = new AtomicBoolean();
	private final AtomicBoolean cancellationReported = new AtomicBoolean();
	private final AtomicBoolean missingUploadIdReported = new AtomicBoolean();
	private final AtomicBoolean missingPartETagReported = new AtomicBoolean();
	private final S3AwsClientTimeouts timeouts;
	/** How long a request may take in all before the driver ends it; 0 for no deadline. */
	private final long requestTimeoutNanos;
	/** The requests being waited for or read, so that the watchdog can end them. */
	private final Set<S3AwsInFlightRequest> requestsInFlight = ConcurrentHashMap.newKeySet();
	/** When the stop grace ends, or {@link #NOT_STOPPING} while admission is open. */
	private final AtomicLong stopDeadlineNanos = new AtomicLong(NOT_STOPPING);
	/**
	 * Set by the watchdog before it ends the requests in flight at stop, so that a request made
	 * after that is ended at once; cleared when admission opens again.
	 */
	private volatile boolean stopGraceOver;
	/**
	 * Guards the watchdog thread and the stop: the watchdog ends the requests in flight at stop
	 * under this lock, from reading the deadline to the last request, and a restart resets the stop
	 * under it, so that a stop of an earlier cycle has ended before the next cycle admits anything
	 * and a sweep that starts after the reset sees no stop. The driver's own monitor is not used:
	 * it is held while a client is built.
	 */
	private final Object watchdogLock = new Object();
	private volatile Thread requestWatchdog;
	private volatile boolean closed;
	/** Keeps the CRT serving this driver's clients at a JVM shutdown until {@link #doClose} has closed them. */
	private final CrtShutdownRef crtShutdownRef;

	public S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final long smallObjectThresholdBytes,
					final long partSizeBytes)
					throws IllegalConfigurationException {
		this(stepId, dataInput, config, verifyFlag, batchSize, s3AsyncClient, s3AsyncClient,
						smallObjectThresholdBytes, partSizeBytes);
	}

	public S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final S3AsyncClient exactVersionS3Client,
					final long smallObjectThresholdBytes,
					final long partSizeBytes)
					throws IllegalConfigurationException {
		this(stepId, dataInput, config, verifyFlag, batchSize, s3AsyncClient,
						exactVersionS3Client, null, null, null, null,
						smallObjectThresholdBytes, partSizeBytes, CrtShutdownRef.NONE);
	}

	S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final Supplier<S3AsyncClient> exactVersionS3ClientSupplier,
					final long smallObjectThresholdBytes,
					final long partSizeBytes)
					throws IllegalConfigurationException {
		this(stepId, dataInput, config, verifyFlag, batchSize, s3AsyncClient,
						null, Objects.requireNonNull(exactVersionS3ClientSupplier), null, null, null,
						smallObjectThresholdBytes, partSizeBytes, CrtShutdownRef.NONE);
	}

	S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final Supplier<S3AsyncClient> exactVersionS3ClientSupplier,
					final S3AsyncClient standaloneDeleteS3Client,
					final SdkAsyncHttpClient standaloneDeleteHttpClient,
					final long smallObjectThresholdBytes,
					final long partSizeBytes)
					throws IllegalConfigurationException {
		this(stepId, dataInput, config, verifyFlag, batchSize, s3AsyncClient,
						null, Objects.requireNonNull(exactVersionS3ClientSupplier),
						Objects.requireNonNull(standaloneDeleteS3Client),
						Objects.requireNonNull(standaloneDeleteHttpClient),
						null,
						smallObjectThresholdBytes, partSizeBytes, CrtShutdownRef.NONE);
	}

	S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final Supplier<S3AsyncClient> exactVersionS3ClientSupplier,
					final Supplier<S3AwsStandaloneDeleteResources> standaloneDeleteResourcesSupplier,
					final long smallObjectThresholdBytes,
					final long partSizeBytes)
					throws IllegalConfigurationException {
		this(stepId, dataInput, config, verifyFlag, batchSize, s3AsyncClient,
						exactVersionS3ClientSupplier, standaloneDeleteResourcesSupplier,
						smallObjectThresholdBytes, partSizeBytes, CrtShutdownRef.NONE);
	}

	/**
	 * The driver the factory builds. It takes over the CRT shutdown reference taken for its
	 * clients and releases it once they are closed; if construction fails, the factory releases it.
	 */
	S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final Supplier<S3AsyncClient> exactVersionS3ClientSupplier,
					final Supplier<S3AwsStandaloneDeleteResources> standaloneDeleteResourcesSupplier,
					final long smallObjectThresholdBytes,
					final long partSizeBytes,
					final CrtShutdownRef crtShutdownRef)
					throws IllegalConfigurationException {
		this(stepId, dataInput, config, verifyFlag, batchSize, s3AsyncClient,
						null, Objects.requireNonNull(exactVersionS3ClientSupplier), null, null,
						new S3AwsStandaloneDeleteResources.Lazy(
										Objects.requireNonNull(standaloneDeleteResourcesSupplier)),
						smallObjectThresholdBytes, partSizeBytes, Objects.requireNonNull(crtShutdownRef));
	}

	private S3AwsStorageDriver(
					final String stepId,
					final DataInput dataInput,
					final Config config,
					final boolean verifyFlag,
					final int batchSize,
					final S3AsyncClient s3AsyncClient,
					final S3AsyncClient exactVersionS3Client,
					final Supplier<S3AsyncClient> exactVersionS3ClientSupplier,
					final S3AsyncClient standaloneDeleteS3Client,
					final SdkAsyncHttpClient standaloneDeleteHttpClient,
					final S3AwsStandaloneDeleteResources.Lazy lazyStandaloneDeleteResources,
					final long smallObjectThresholdBytes,
					final long partSizeBytes,
					final CrtShutdownRef crtShutdownRef)
					throws IllegalConfigurationException {
		// Every request blocks its worker, so a worker per permit keeps the configured number of
		// requests in flight; see NioStorageDriverBase.
		super(stepId, dataInput, config, verifyFlag, batchSize, true);
		this.crtShutdownRef = crtShutdownRef;
		this.timeouts = S3AwsClientTimeouts.forDriver(config);
		this.requestTimeoutNanos = timeouts.requestTimeout().toNanos();
		if (verifyFlag) {
			throw IllegalConfigurationException.publicFailure(
							"S3-AWS driver does not support legacy item.data.verify; "
											+ "use storage.integrity.mode=metadata for whole-object verification");
		}
		this.s3AsyncClient = s3AsyncClient;
		this.exactVersionS3Client = exactVersionS3Client;
		this.exactVersionS3ClientSupplier = exactVersionS3ClientSupplier;
		this.standaloneDeleteS3Client = standaloneDeleteS3Client;
		this.standaloneDeleteHttpClient = standaloneDeleteHttpClient;
		this.lazyStandaloneDeleteResources = lazyStandaloneDeleteResources;
		this.smallObjectThresholdBytes = smallObjectThresholdBytes;
		this.partSizeBytes = partSizeBytes;
		this.crtMinimumPartSizeBytes = S3AwsStorageDriverFactory.crtMinimumPartSizeBytes(config);

		// Use virtual threads to support high concurrency without OS-level thread explosion
		// This allows thousands of blocking operations while honoring user's --concurrency limit
		this.uploadExecutor = Executors.newVirtualThreadPerTaskExecutor();

		this.bucketName = resolveBucketName(config);
		// The controller engine checks and creates target buckets before any slice starts, so a
		// worker initializes no bucket and no output path costs a bucket request.
		this.requestNewPathFunc = null;

		boolean ckEnabled = false;
		ChecksumAlgorithm ckAlgo = null;
		try {
			final var checksumConfig = config.configVal("checksum");
			if (checksumConfig != null) {
				ckEnabled = checksumConfig.boolVal("enabled");
			}
		} catch (Exception e) {
			LOG.debug("Could not read checksum-enabled from config: {}", e.toString());
		}
		if (ckEnabled) {
			try {
				final var checksumConfig = config.configVal("checksum");
				if (checksumConfig != null) {
					final String algo = checksumConfig.stringVal("algorithm");
					ckAlgo = resolveChecksumAlgorithm(algo);
					if (ckAlgo == null) {
						LOG.warn("Unsupported checksum algorithm '{}' for s3-aws driver; checksums will not be applied", algo);
						ckEnabled = false;
					}
				}
			} catch (Exception e) {
				LOG.warn("Could not read checksum-algorithm from config: {}", e.toString());
				ckEnabled = false;
			}
		}
		this.checksumEnabled = ckEnabled;
		this.checksumAlgorithm = ckAlgo;

		// Read versioning configuration
		boolean versioning = false;
		try {
			final var objectConfig = config.configVal("object");
			if (objectConfig != null) {
				versioning = objectConfig.boolVal("versioning");
			}
		} catch (Exception e) {
			LOG.debug("Could not read versioning from config: {}", e.toString());
		}
		this.versioningEnabled = versioning;
		if (versioningEnabled) {
			LOG.info("S3-AWS driver versioning enabled");
		}

		// Read tagging configuration
		boolean tagging = false;
		Map<String, String> tags = new HashMap<>();
		try {
			final var objectConfig = config.configVal("object");
			if (objectConfig != null) {
				final var taggingConfig = objectConfig.configVal("tagging");
				if (taggingConfig != null) {
					tagging = taggingConfig.boolVal("enabled");
					if (tagging) {
						try {
							final var tagsMap = taggingConfig.mapVal("tags");
							if (tagsMap != null) {
								// Convert Map<String,Object> to Map<String,String>
								for (var entry : tagsMap.entrySet()) {
									if (entry.getValue() != null) {
										tags.put(entry.getKey(), entry.getValue().toString());
									}
								}
							}
						} catch (Exception e) {
							LOG.debug("Could not read tags from config: {}", e.toString());
						}
					}
				}
			}
		} catch (Exception e) {
			LOG.debug("Could not read tagging config: {}", e.toString());
		}
		this.taggingEnabled = tagging;
		this.objectTags = tags;
		if (taggingEnabled) {
			LOG.info("S3-AWS driver tagging enabled with {} tags", tags.size());
		}
	}

	/**
	 * Map a config algorithm name to the AWS SDK ChecksumAlgorithm enum.
	 * Returns null for unsupported algorithms (e.g. MD5 — use Content-MD5 header instead).
	 */
	static ChecksumAlgorithm resolveChecksumAlgorithm(final String algorithm) {
		if (algorithm == null || algorithm.isEmpty()) {
			return null;
		}
		switch (algorithm.toLowerCase(Locale.ROOT)) {
		case "crc32":
			return ChecksumAlgorithm.CRC32;
		case "crc32c":
			return ChecksumAlgorithm.CRC32_C;
		case "sha1":
			return ChecksumAlgorithm.SHA1;
		case "sha256":
			return ChecksumAlgorithm.SHA256;
		case "crc64-nvme":
			return ChecksumAlgorithm.CRC64_NVME;
		default:
			return null;
		}
	}

	/**
	 * Resolve bucket name from config, trying multiple sources in order:
	 * 1. item.output-path (for write operations)
	 * 2. item.input-path (for read operations)
	 * 3. storage-net-node-addrs (parsed as confuse nested path, for compatibility)
	 * 4. System username + "test" (fallback)
	 */
	static String resolveBucketName(final Config config) {
		final Logger log = LoggerFactory.getLogger(S3AwsStorageDriver.class);
		String resolved = null;

		// Try item.output-path first (for write operations)
		try {
			var itemConfig = config.configVal("item");
			if (itemConfig != null) {
				String outputPath = itemConfig.stringVal("output-path");
				if (outputPath != null && outputPath.startsWith("/") && outputPath.length() > 1) {
					resolved = outputPath.substring(1);
				} else {
					// Try item.input-path (for read operations)
					try {
						String inputPath = itemConfig.stringVal("input-path");
						if (inputPath != null && inputPath.startsWith("/") && inputPath.length() > 1) {
							resolved = inputPath.substring(1);
						}
					} catch (Exception e) {
						log.debug("Could not read item.input-path from config: {}", e.toString());
					}
				}
			}
		} catch (Exception e) {
			log.debug("Could not read item config: {}", e.toString());
		}

		// Fallback to storage-net-node-addrs (for compatibility)
		if (resolved == null) {
			try {
				String nodeAddrs = config.stringVal("storage-net-node-addrs");
				if (nodeAddrs != null && !nodeAddrs.isEmpty()) {
					final int slashPos = nodeAddrs.indexOf('/');
					if (slashPos >= 0) {
						resolved = nodeAddrs.substring(0, slashPos);
					} else {
						resolved = nodeAddrs;
					}
				}
			} catch (Exception e) {
				log.debug("Could not read storage-net-node-addrs from config: {}", e.toString());
			}
		}

		// Final fallback to username + "test"
		if (resolved == null || resolved.isEmpty()) {
			resolved = System.getProperty("user.name", "spt") + "test";
		}
		log.info("S3-AWS driver resolved bucket name: {}", resolved);
		return resolved;
	}

	/**
	 * {@link #executeCompositeOperation} calls {@code startRequest()} for a multipart upload's
	 * completion or abort, so the parent's result is that request, as on the Netty drivers, not
	 * the whole upload from its initiation.
	 */
	@Override
	protected boolean timesUploadFinalization() {
		return true;
	}

	@Override
	protected void invokeNio(final O op) {
		final CompositeDataOperation mpuOp = op instanceof CompositeDataOperation
						&& op.type() == OpType.CREATE ? (CompositeDataOperation) op : null;
		final boolean aborting = mpuOp != null && mpuOp.get(KEY_MPU_ABORT) != null;
		final boolean completing = mpuOp != null && !aborting && mpuOp.allSubOperationsDone();
		try {
			// Each request is waited for where it is made, and its response applied on this worker.
			// Stopping the worker interrupts it, which cancels the request.
			awaitRequest(execute(op));

			// Only a request that writes the item's data counts its size: a READ counts what it reads,
			// a DELETE or STAT moves no body, and a multipart upload's bytes are counted by its parts.
			final OpType opType = op.type();
			if ((opType == OpType.CREATE || opType == OpType.UPDATE) && mpuOp == null && op.item() instanceof DataItem) {
				final DataItem dataItem = (DataItem) op.item();
				if (op instanceof DataOperation) {
					((DataOperation) op).countBytesDone(dataItem.size());
				}
			}

			if (opType != OpType.READ) {
				if (op instanceof DeleteRequestOperation) {
					finishStandaloneDeleteOperation(op);
				} else {
					finishOperation(op);
				}
				if (aborting) {
					op.status(abortedUploadStatus(mpuOp));
					emitMultipartLifecycle(mpuOp, "failed_aborted", true, true, mpuFailure(mpuOp));
				} else if (completing) {
					emitMultipartLifecycle(mpuOp, "completed", false, null, null);
				}
			} else if (op.status() == Operation.Status.ACTIVE) {
				// READ operations call finishResponse in readObject. Preserve terminal corruption.
				op.status(Operation.Status.SUCC);
			}

		} catch (final Exception e) {
			final Status originalStatus = failureStatus(e);
			if (aborting) {
				emitMultipartLifecycle(
								mpuOp, "failed_orphaned", true, false, "abort failed: " + originalStatus.name());
			} else if (completing && mpuOp.get(KEY_UPLOAD_ID) != null) {
				try {
					awaitRequest(abortMultipartUpload(mpuOp));
					emitMultipartLifecycle(
									mpuOp, "failed_aborted", true, true, "completion failed: " + originalStatus.name());
				} catch (final Exception abortFailure) {
					emitMultipartLifecycle(
									mpuOp,
									"failed_orphaned",
									true,
									false,
									"completion failed: " + originalStatus.name()
													+ "; abort failed: " + failureStatus(abortFailure).name());
				}
			}
			if (op instanceof DeleteRequestOperation deleteOperation) {
				if (deleteOperation.deleteResult() == null) {
					if (originalStatus == Status.INTERRUPTED) {
						// A cancelled DELETE may or may not have been carried out, so it gets no
						// result, like any operation still active when the driver stops.
						op.status(originalStatus);
					} else {
						deleteOperation.completeDelete(DeleteTransportResult.failure(
										originalStatus, DELETE_TRANSPORT_FAILURE));
					}
				}
			} else if (aborting && originalStatus != Status.INTERRUPTED) {
				// The upload ends with its part's failure, as when the abort succeeds.
				op.status(abortedUploadStatus(mpuOp));
			} else {
				op.status(originalStatus);
			}
			final Throwable failure = e instanceof java.util.concurrent.CompletionException
							&& e.getCause() != null ? e.getCause() : e;
			if (originalStatus == Status.INTERRUPTED) {
				logCancelledRequest(op);
			} else if (op instanceof DeleteRequestOperation deleteOperation) {
				LOG.debug(
								"Standalone DELETE request with {} targets failed: {}",
								deleteOperation.deleteRequest().targets().size(), originalStatus);
			} else if (originalStatus == Status.FAIL_TIMEOUT) {
				logTimeoutFailure(op, failure);
				LOG.debug("{} {} stack trace", op.type(), op.item().name(), e);
			} else if (failure instanceof MissingUploadIdException) {
				logUnusableReply(op, originalStatus, failure, missingUploadIdReported);
				LOG.debug("{} {} stack trace", op.type(), op.item().name(), e);
			} else if (failure instanceof MissingPartETagException) {
				logUnusableReply(op, originalStatus, failure, missingPartETagReported);
				LOG.debug("{} {} stack trace", op.type(), op.item().name(), e);
			} else {
				if (!(op instanceof ListOperation)) {
					// A refusal's status and S3 error code go to errors.log, as on the s3 driver. A HEAD's
					// answer has no body, so a STAT logs its status only.
					S3AwsRefusedResponseLog.log(ERR_LOG, op, failure, op.type() == OpType.STAT);
				}
				LOG.error(
								"{} {} requested version {} failed: {}: {}",
								op.type(), op.item().name(), op.requestedVersionId(),
								originalStatus, failure);
				LOG.debug("{} {} stack trace", op.type(), op.item().name(), e);
			}
			if (!(op instanceof DeleteRequestOperation)) {
				try {
					op.startResponse();
					op.finishResponse();
				} catch (final Exception responseEx) {
					LOG.debug("{} {} response finalization failed", op.type(), op.item().name(), responseEx);
				}
			}
		}
	}

	/**
	 * Registers a request this worker is about to make, with the deadline of
	 * storage.crt.requestTimeoutMs, where the watchdog can end it. A mocked driver without a
	 * constructor has no deadline and no watchdog.
	 */
	private S3AwsInFlightRequest trackRequest() {
		final var request = new S3AwsInFlightRequest(requestsInFlight, requestTimeoutNanos);
		// Registered first, then checked: the watchdog sets the flag before it sweeps the requests
		// in flight, so a request made once the grace is over is ended here or by that sweep.
		if (stopGraceOver) {
			request.stop();
		}
		return request;
	}

	/** Waits for a request on this worker, within its deadline, where the watchdog can end it. */
	<T> T awaitRequest(final CompletableFuture<T> request) {
		try (final var inFlight = trackRequest()) {
			return inFlight.await(request);
		}
	}

	/**
	 * Admission opens as the driver starts or restarts: a stop of an earlier cycle is over. The
	 * reset waits for a stop sweep the watchdog has begun, so that the sweep cannot end a request
	 * of the new cycle or flag its grace as over.
	 */
	@Override
	protected void onAdmissionOpened() {
		if (timeouts == null) {
			return;
		}
		synchronized (watchdogLock) {
			stopDeadlineNanos.set(NOT_STOPPING);
			stopGraceOver = false;
			ensureRequestWatchdog();
		}
	}

	/**
	 * The load step closes admission first when it stops, then waits for the requests in flight
	 * before it stops the workers. A request the client has lost would make it wait for the whole
	 * of load.op.wait.limit and leave the operation active, so the requests in flight get
	 * storage.crt.stopTimeoutMs from here to finish, and the watchdog then ends them.
	 */
	@Override
	protected void onAdmissionClosed() {
		if (timeouts == null || !timeouts.cancelAtStopEnabled()) {
			return;
		}
		stopDeadlineNanos.compareAndSet(NOT_STOPPING, System.nanoTime() + timeouts.stopTimeout().toNanos());
		ensureRequestWatchdog();
	}

	/**
	 * Runs the watchdog unless it is running or the driver is closed. One virtual thread per driver
	 * looks at the requests in flight every {@link #WATCHDOG_TICK_MILLIS}: it ends a request whose
	 * deadline has passed, a GET still reading its body included, and once the stop grace is over
	 * it ends them all. No timer is armed per request.
	 */
	private void ensureRequestWatchdog() {
		if ((!timeouts.requestBoundEnabled() && !timeouts.cancelAtStopEnabled()) || requestWatchdogRunning()) {
			// A running watchdog is not waited for: it may be ending the requests in flight.
			return;
		}
		synchronized (watchdogLock) {
			final Thread running = requestWatchdog;
			if (closed || (running != null && running.isAlive())) {
				return;
			}
			requestWatchdog = Thread.ofVirtual().name("s3-aws-request-watchdog-" + stepId).start(() -> {
				while (!closed) {
					try {
						Thread.sleep(WATCHDOG_TICK_MILLIS);
					} catch (final InterruptedException closing) {
						return;
					}
					sweepRequests(System.nanoTime());
				}
			});
		}
	}

	/** Whether the watchdog is running; for tests. */
	boolean requestWatchdogRunning() {
		final Thread running = requestWatchdog;
		return running != null && running.isAlive();
	}

	/**
	 * Ends the requests whose deadline passed before the given time and, once the stop grace is
	 * over, every request in flight. Each then ends its operation on its worker.
	 */
	void sweepRequests(final long nowNanos) {
		if (stopRequestsIfGraceOver(nowNanos)) {
			return;
		}
		for (final S3AwsInFlightRequest request : requestsInFlight) {
			if (request.expired(nowNanos)) {
				request.timeOut();
			}
		}
	}

	/**
	 * Ends every request in flight if the stop grace was over at the given time, under the
	 * watchdog lock: the deadline is read, the grace flagged as over and the requests ended before
	 * a restart can reset the stop, and a restart that has reset it leaves nothing to end.
	 *
	 * @return whether the grace was over
	 */
	private boolean stopRequestsIfGraceOver(final long nowNanos) {
		synchronized (watchdogLock) {
			final long stopAt = stopDeadlineNanos.get();
			if (stopAt == NOT_STOPPING || nowNanos - stopAt < 0) {
				return false;
			}
			stopGraceOver = true;
			final int ended = stopRequestsInFlight();
			if (ended > 0) {
				LOG.warn(
								"{} request(s) still in flight {} ms after the step stopped were cancelled (storage.crt.{})",
								ended, timeouts.stopTimeout().toMillis(), S3AwsClientTimeouts.STOP_TIMEOUT_KEY);
			}
			return true;
		}
	}

	/**
	 * Ends every request in flight because the step stopped, and returns how many it ended. Called
	 * under the watchdog lock; a test may override it to hold a sweep.
	 */
	int stopRequestsInFlight() {
		int ended = 0;
		for (final S3AwsInFlightRequest request : requestsInFlight) {
			if (request.stop()) {
				ended++;
			}
		}
		return ended;
	}

	/**
	 * Timeouts come in bursts when a server or a network path stalls, so only the first one of each
	 * kind is logged above DEBUG. Every failed operation is still counted and written to the errors
	 * log by the load step. Only a connection the stall monitor closed is put down to
	 * storage.crt.socketTimeoutMs: a gateway timeout or a call deadline says nothing about it.
	 *
	 * @return whether this was the first timeout of its kind, which is logged as a warning
	 */
	boolean logTimeoutFailure(final O op, final Throwable failure) {
		if (S3AwsClientTimeouts.isStall(failure)) {
			if (stallFailureReported.compareAndSet(false, true)) {
				LOG.warn(
								"{} {} timed out: {}. The connection moved no data for storage.crt.{}; further stalled"
												+ " requests are logged at DEBUG",
								op.type(), op.item().name(), failure, S3AwsClientTimeouts.SOCKET_TIMEOUT_KEY);
				return true;
			}
		} else if (timeoutFailureReported.compareAndSet(false, true)) {
			LOG.warn(
							"{} {} timed out: {}. Further timeouts of this kind are logged at DEBUG",
							op.type(), op.item().name(), failure);
			return true;
		}
		LOG.debug("{} {} timed out: {}", op.type(), op.item().name(), failure);
		return false;
	}

	/**
	 * A request the driver cancels when it stops has outlived the load step's wait for the
	 * requests in flight, which is worth a warning; only the first one is logged above DEBUG.
	 *
	 * @return whether this was the first cancelled request, which is logged as a warning
	 */
	boolean logCancelledRequest(final O op) {
		final String request = op instanceof DeleteRequestOperation deleteOperation
						? "DELETE request with " + deleteOperation.deleteRequest().targets().size() + " targets"
						: op.type() + " " + op.item().name();
		if (cancellationReported.compareAndSet(false, true)) {
			LOG.warn(
							"{} was still in flight when the driver stopped, so it was cancelled; further cancelled requests are"
											+ " logged at DEBUG",
							request);
			return true;
		}
		LOG.debug("{} was cancelled because the driver stopped", request);
		return false;
	}

	/**
	 * A target that answers a request 2xx without a field the driver needs, such as a multipart
	 * initiation without an upload ID, usually answers every such request of the step that way. So
	 * the first one of each kind, which {@code reported} guards, is logged at WARN to the errors log
	 * and the driver's log, and later ones at DEBUG. Each such operation fails, and the step's counts
	 * name them all.
	 *
	 * @return whether this was the first of its kind, which is logged as a warning
	 */
	boolean logUnusableReply(final O op, final Status status, final Throwable failure, final AtomicBoolean reported) {
		if (reported.compareAndSet(false, true)) {
			ERR_LOG.warn("{}: {} (logged once per step)", op, failure.getMessage());
			LOG.warn(
							"{} {} requested version {} failed: {}: {}; further occurrences are logged at DEBUG",
							op.type(), op.item().name(), op.requestedVersionId(), status, failure.getMessage());
			return true;
		}
		ERR_LOG.debug("{}: {}", op, failure.getMessage());
		LOG.debug(
						"{} {} requested version {} failed: {}: {}",
						op.type(), op.item().name(), op.requestedVersionId(), status, failure.getMessage());
		return false;
	}

	/**
	 * A 2xx reply without a field the driver needs to go on, which it cannot use: the request fails
	 * as {@code RESP_FAIL_NOT_FOUND}, which {@code load.op.retry} does not retry, as on the
	 * {@code s3} driver. The message names the missing field; a subclass stands for each kind.
	 */
	abstract static class UnusableReplyException extends RuntimeException {

		private static final long serialVersionUID = 1L;

		UnusableReplyException(final String message, final Throwable cause) {
			super(message, cause);
		}
	}

	/** A multipart initiation answered 2xx with no usable upload ID, or with a body that is not XML. */
	static final class MissingUploadIdException extends UnusableReplyException {

		private static final long serialVersionUID = 1L;

		static final String MESSAGE = "Upload id not found in the multipart initiation response";

		MissingUploadIdException(final String detail, final Throwable cause) {
			super(detail == null ? MESSAGE : MESSAGE + " (" + detail + ")", cause);
		}
	}

	/**
	 * A multipart part answered 2xx with a missing, empty or blank {@code ETag}, or a completion that
	 * finds such a part: the completion could not name the part.
	 */
	static final class MissingPartETagException extends UnusableReplyException {

		private static final long serialVersionUID = 1L;

		static final String MESSAGE = "ETag not found in the multipart part upload response";

		MissingPartETagException(final int partNumber) {
			super(MESSAGE + " (part number " + partNumber + ")", null);
		}
	}

	/** Whether a part's ETag cannot be named in a completion: missing, empty or blank. A quoted value is used as it is. */
	private static boolean unusablePartETag(final String eTag) {
		return eTag == null || eTag.isBlank();
	}

	private static boolean isXmlParseFailure(final Throwable failure) {
		for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
			if (cause instanceof javax.xml.stream.XMLStreamException) {
				return true;
			}
		}
		return false;
	}

	private void finishStandaloneDeleteOperation(final O op) {
		final var deleteOperation = (DeleteRequestOperation) op;
		try {
			if (deleteOperation.deleteResult() == null) {
				deleteOperation.completeDelete(null);
			}
		} catch (final IllegalStateException e) {
			LOG.debug("Standalone DELETE result finalization failed", e);
			if (deleteOperation.deleteResult() == null) {
				deleteOperation.completeDelete(DeleteTransportResult.failure(
								Status.FAIL_UNKNOWN, DELETE_TRANSPORT_FAILURE));
			} else {
				op.status(Status.FAIL_UNKNOWN);
			}
		}
	}

	/**
	 * An initiated upload is about to be failed without its completion or abort being sent, because
	 * that could not be queued: its abort is sent here, outside the queue, as after a failed completion,
	 * so the upload does not stay open on the target. The request blocks this thread up to its deadline,
	 * as every request of this driver does. The upload is recorded {@code failed_aborted} when the abort
	 * succeeds and {@code failed_orphaned} otherwise.
	 */
	@Override
	protected void recordUploadLeftOpen(final O uploadOp, final boolean aborting, final String cause) {
		final var mpuOp = (CompositeDataOperation) uploadOp;
		final String reason = aborting
						? mpuFailure(mpuOp) + "; abort not queued: " + cause
						: "completion not queued: " + cause;
		try {
			awaitRequest(abortMultipartUpload(mpuOp));
			emitMultipartLifecycle(mpuOp, "failed_aborted", true, true, reason);
		} catch (final Exception abortFailure) {
			emitMultipartLifecycle(mpuOp, "failed_orphaned", true, false,
							reason + "; abort failed: " + failureStatus(abortFailure).name());
		}
	}

	@SuppressWarnings("unchecked")
	private void emitMultipartLifecycle(
					final CompositeDataOperation op,
					final String state,
					final boolean abortAttempted,
					final Boolean abortSucceeded,
					final String error) {
		if (!integrityMetadataEnabled()) {
			return;
		}
		final var bucketAndKey = resolveBucketAndKey((O) op);
		IntegrityCsvArtifacts.logMultipartLifecycleOnce(
						op,
						IntegrityCsvArtifacts.nodeIdentity(),
						stepId,
						driverType(),
						bucketAndKey[0],
						bucketAndKey[1],
						op.get(KEY_UPLOAD_ID),
						state,
						abortAttempted,
						abortSucceeded,
						error);
	}

	private static String mpuFailure(final CompositeDataOperation op) {
		final String failure = op.get(KEY_MPU_FAILURE);
		return failure == null ? "multipart part failed" : "multipart part failed: " + failure;
	}

	/**
	 * A worker is interrupted only to stop it, and whatever a request ends with then, the driver
	 * cancelled it. A request the watchdog ended after the step stopped ended the same way.
	 */
	private static Status failureStatus(final Exception e) {
		if (Thread.currentThread().isInterrupted() || e instanceof S3AwsRequests.RequestStoppedException) {
			return Status.INTERRUPTED;
		}
		return classifyFailure(e);
	}

	/**
	 * Map an exception to the most specific Operation.Status failure code.
	 * Unwraps CompletionException to handle async failures properly.
	 */
	static Status classifyFailure(final Exception e) {
		// Unwrap CompletionException from .join() calls
		Throwable cause = e;
		if (e instanceof java.util.concurrent.CompletionException) {
			cause = e.getCause();
			if (cause == null) {
				cause = e;
			}
		}

		// Convert to Exception for type checking
		if (!(cause instanceof Exception)) {
			return Status.FAIL_UNKNOWN;
		}
		final Exception ex = (Exception) cause;

		if (ex instanceof UnusableReplyException) {
			return Status.RESP_FAIL_NOT_FOUND;
		}
		if (ex instanceof S3Exception) {
			final int statusCode = ((S3Exception) ex).statusCode();
			if (statusCode >= 200 && statusCode < 300) {
				return errorBodyStatus((S3Exception) ex);
			} else if (statusCode == 401 || statusCode == 403) {
				return Status.RESP_FAIL_AUTH;
			} else if (statusCode == 404) {
				return Status.RESP_FAIL_NOT_FOUND;
			} else if (statusCode >= 400 && statusCode < 500) {
				return Status.RESP_FAIL_CLIENT;
			} else if (statusCode == 504) {
				return Status.FAIL_TIMEOUT;
			} else if (statusCode == 507) {
				return Status.RESP_FAIL_SPACE;
			} else if (statusCode >= 500) {
				return Status.RESP_FAIL_SVC;
			}
		}
		if (ex instanceof ApiCallTimeoutException || ex instanceof ApiCallAttemptTimeoutException
						|| ex instanceof TimeoutException || S3AwsClientTimeouts.isStall(ex)
						|| S3AwsClientTimeouts.isSocketTimeout(ex)) {
			return Status.FAIL_TIMEOUT;
		}
		if (ex instanceof IOException || (ex instanceof SdkClientException && ex.getCause() instanceof IOException)) {
			return Status.FAIL_IO;
		}
		if (ex instanceof SdkClientException && ex.getCause() == null && isCrtServerError(ex.getMessage())) {
			return Status.RESP_FAIL_SVC;
		}
		return Status.FAIL_UNKNOWN;
	}

	/**
	 * How the SDK's CRT transfer client reports a request that ended with a CRT error code and no
	 * response status: this prefix, then {@code CRT.awsErrorString(code)}, then
	 * {@code " (SDK Attempt Count: n)"}.
	 */
	static final String CRT_FAILED_REQUEST_PREFIX = "Failed to send the request: ";
	/**
	 * {@code CRT.awsErrorString} of {@code AWS_ERROR_S3_SLOW_DOWN} (14342): the CRT ran out of its own
	 * retries of a 503 or of an error body coded {@code SlowDown}.
	 */
	static final String CRT_SLOW_DOWN_ERROR = "Response code indicates throttling";
	/**
	 * {@code CRT.awsErrorString} of {@code AWS_ERROR_S3_INTERNAL_ERROR} (14341): the CRT ran out of
	 * its own retries of a 500, 502 or 504, or of an error body coded {@code InternalError} or
	 * {@code ServiceUnavailable}. A 504 cannot be told from a 500 here, so it is a service failure,
	 * not a timeout.
	 */
	static final String CRT_INTERNAL_ERROR = "Response code indicates internal server error";
	/**
	 * {@code CRT.awsErrorString} of {@code AWS_ERROR_S3_REQUEST_TIMEOUT} (14369): the CRT ran out of
	 * its own retries of an error body coded {@code RequestTimeout}, whatever its status. The
	 * service reports it timed out waiting for the request, and it is transient, so it is a service
	 * failure, as a completion answered with that code is.
	 */
	static final String CRT_REQUEST_TIMEOUT_ERROR = "RequestTimeout error received from S3.";
	// AWS_ERROR_S3_REQUEST_TIME_TOO_SKEWED (14360), "RequestTimeTooSkewed error received from S3.",
	// stays FAIL_UNKNOWN on purpose: it is the client's clock, not the service, and the status it
	// would get from the ordinary SDK client, RESP_FAIL_AUTH, is not retryable, so mapping it would
	// change which requests load-op-retry retries.

	/** The S3 error codes of a 2xx answer that may succeed if tried again, as the Netty s3 driver's. */
	private static final Set<String> TRANSIENT_ERROR_BODY_CODES = Set.of(
					"InternalError", "ServiceUnavailable", "SlowDown", "RequestTimeout");

	private static boolean isCrtServerError(final String message) {
		if (message == null || !message.startsWith(CRT_FAILED_REQUEST_PREFIX)) {
			return false;
		}
		final int from = CRT_FAILED_REQUEST_PREFIX.length();
		return message.startsWith(CRT_SLOW_DOWN_ERROR, from) || message.startsWith(CRT_INTERNAL_ERROR, from)
						|| message.startsWith(CRT_REQUEST_TIMEOUT_ERROR, from);
	}

	/**
	 * A 2xx answer the SDK reports as failed carries an S3 error body, as a copy or a multipart
	 * completion can: a transient or missing error code is a service failure, any other a client
	 * failure.
	 */
	private static Status errorBodyStatus(final S3Exception e) {
		final var details = e.awsErrorDetails();
		final String code = details == null ? null : details.errorCode();
		if (code == null || code.isEmpty() || TRANSIENT_ERROR_BODY_CODES.contains(code)) {
			return Status.RESP_FAIL_SVC;
		}
		return Status.RESP_FAIL_CLIENT;
	}

	/**
	 * Returns the bucket path of an output path without any request. The driver does not
	 * initialize paths: the controller engine provisions target buckets before slices start.
	 */
	@Override
	protected String requestNewPath(final String path) {
		final String relPath = path.startsWith("/") ? path.substring(1) : path;
		final int slashPos = relPath.indexOf('/');
		return "/" + (slashPos > 0 ? relPath.substring(0, slashPos) : relPath);
	}

	@Override
	protected String requestNewAuthToken(final Credential credential) {
		// Return null, AWS SDK handles authentication
		return null;
	}

	@Override
	public void adjustIoBuffers(final long avgTransferSize, final OpType opType) {
		// No-op, AWS SDK manages its own buffers
	}

	/**
	 * Resolve bucket name and object key from the operation context.
	 *
	 * The framework splits CSV item paths (e.g., "/large/mkk0lurmliru") into:
	 *   op.dstPath() = "/large"  (bucket/prefix)
	 *   op.item().name() = "mkk0lurmliru"  (key)
	 *
	 * When dstPath is available, bucket comes from dstPath and key from item name.
	 * When dstPath is null/empty (e.g., items with full paths in their name),
	 * falls back to parsing the full path from item.name().
	 *
	 * @return a two-element array: [0] = bucket, [1] = key
	 */
	String[] resolveBucketAndKey(final O op) {
		return resolveBucketAndKey(op, null);
	}

	/**
	 * Resolve bucket name and object key from the operation context, with optional version ID.
	 *
	 * @param op the operation
	 * @param versionId the version ID (can be null)
	 * @return a two-element array: [0] = bucket, [1] = key
	 */
	String[] resolveBucketAndKey(final O op, final String versionId) {
		final var dstPath = op.dstPath();
		final var itemName = op.item().name();

		if (dstPath != null && !dstPath.isEmpty()) {
			final var rel = dstPath.startsWith("/") ? dstPath.substring(1) : dstPath;
			// After a recycle cycle buildItemPath() prepends dstPath to the item
			// name, e.g. "mkk0lurmliru" → "/spttest/mkk0lurmliru".  Strip the
			// prefix so we recover the original key.
			var key = itemName;
			if (ItemNamePaths.holdsPath(key, dstPath)) {
				key = ItemNamePaths.relativeToPath(key, dstPath);
			} else if (key.startsWith("/")) {
				key = key.substring(1);
			}
			final var slashPos = rel.indexOf('/');
			if (slashPos > 0) {
				final var bucket = rel.substring(0, slashPos);
				final var prefix = rel.substring(slashPos + 1);
				if (rel.charAt(rel.length() - 1) == '/') {
					return new String[]{bucket, keyUnderSlashPrefix(prefix, key)
					};
				}
				return new String[]{bucket, prefix + "/" + key
				};
			}
			return new String[]{rel, key
			};
		}

		// No dstPath — parse full path from item name
		return parseBucketAndKey(itemName);
	}

	/**
	 * Joins a key to a prefix that ends in a slash, or is empty because the path is "/bucket/". The
	 * prefix already holds the separator, and the key stays whole: "/k" under "a" is the key "a//k".
	 * An empty name is the other case: splitting a listed "/bucket/a//" leaves the path "/bucket/a/"
	 * and no name, and only the separator join gives back the key "a//". Kept out of
	 * {@code resolveBucketAndKey} so that a path without the slash runs the same
	 * code as before.
	 */
	private static String keyUnderSlashPrefix(final String prefix, final String key) {
		return key.isEmpty() ? prefix + "/" : prefix + key;
	}

	/**
	 * Extract bucket name and object key from a full item name path.
	 * Item names follow the pattern "/{bucket}/{key}" — the first path segment
	 * is the bucket and the remainder is the object key. Used as a fallback
	 * when op.dstPath() is not available.
	 *
	 * @return a two-element array: [0] = bucket, [1] = key
	 */
	String[] parseBucketAndKey(final String itemName) {
		final var relPath = itemName.startsWith("/") ? itemName.substring(1) : itemName;
		final var slashPos = relPath.indexOf('/');
		if (slashPos > 0) {
			final var bucket = relPath.substring(0, slashPos);
			final var key = relPath.substring(slashPos + 1);
			return new String[]{bucket, key
			};
		}
		// No slash — entire relPath is treated as the key, use configured bucket
		return new String[]{bucketName, relPath
		};
	}

	/**
	 * Extract version ID from item name if versioning is enabled.
	 * Version IDs are appended with ~ separator: "key~versionId"
	 *
	 * @param itemName the item name
	 * @return array with [0] = key without version, [1] = version ID (or null)
	 */
	String[] extractVersionId(final String itemName) {
		if (!versioningEnabled) {
			return new String[]{itemName, null
			};
		}

		final int tildePos = itemName.lastIndexOf(LEGACY_VERSION_SEPARATOR);
		if (tildePos > 0) {
			final String potentialVersionId = itemName.substring(tildePos + 1);
			if (LEGACY_VERSION_ID_PATTERN.matcher(potentialVersionId).matches()) {
				return new String[]{itemName.substring(0, tildePos), potentialVersionId
				};
			}
		}

		return new String[]{itemName, null
		};
	}

	private VersionedObjectIdentity resolveVersionedObjectIdentity(final O op, final String key) {
		final String requestedVersionId = op.requestedVersionId();
		final String normalizedVersionId = requestedVersionId == null || requestedVersionId.isEmpty()
						? null
						: requestedVersionId;
		// Structured identity is authoritative; the name carrier is only a legacy fallback.
		if (integrityMetadataEnabled() || op.item() instanceof VersionedItem || requestedVersionId != null) {
			return new VersionedObjectIdentity(key, normalizedVersionId);
		}
		final String[] legacyVersion = extractVersionId(key);
		return new VersionedObjectIdentity(legacyVersion[0], legacyVersion[1]);
	}

	CompletableFuture<Void> execute(final O op) {
		if (op instanceof DeleteRequestOperation deleteOperation) {
			return deleteRequest(deleteOperation);
		}

		// Handle composite operations (multipart upload)
		if (op instanceof CompositeDataOperation) {
			return executeCompositeOperation((CompositeDataOperation) op);
		}

		// Handle partial operations (range reads/part uploads)
		if (op instanceof PartialDataOperation) {
			return executePartialOperation((PartialDataOperation) op);
		}

		// Handle standard operations
		switch (op.type()) {
		case NOOP:
			return CompletableFuture.completedFuture(null);

		case CREATE:
			// Check if this is a copy operation (srcPath present)
			if (op.srcPath() != null && !op.srcPath().isEmpty()) {
				return copyObject(op);
			}
			return putObject(op);

		case UPDATE:
			// An UPDATE rewrites the whole object with the item's current content, as before 5.9.0.
			// Its source path is the item's own directory, not a copy source.
			return putObject(op);

		case READ:
			return readObject(op);

		case STAT:
			return headObject(op);

		case DELETE:
			return deleteObject(op);

		case LIST:
			return listObjects(op);

		default:
			return CompletableFuture.failedFuture(new UnsupportedOperationException(op.type().toString()));
		}
	}

	/**
	 * Handle composite operations: a multipart upload, or a read split into ranged GETs.
	 * For CREATE operations, this manages the multipart upload lifecycle:
	 * - Initiate multipart upload if this is the first call
	 * - Abort multipart upload if requested
	 * - Complete multipart upload if all parts are done
	 * For READ operations, see {@link #compositeReadPass}.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> executeCompositeOperation(final CompositeDataOperation op) {
		if (op.type() == OpType.CREATE) {
			// Check if this is an abort request
			// The completion or abort is a request of its own: the parent's timing was reset before it
			// was queued (see timesUploadFinalization()), and the worker stamps only a PENDING operation's
			// request, so it is stamped here. The client sends it within this call, any retries included.
			if (op.get(KEY_MPU_ABORT) != null) {
				op.startRequest();
				op.finishRequest();
				return abortMultipartUpload(op);
			}

			// Check if all sub-operations are done (complete the upload)
			if (op.allSubOperationsDone()) {
				op.startRequest();
				op.finishRequest();
				return completeMultipartUpload(op);
			}

			// Initiate multipart upload (first call)
			return initiateMultipartUpload(op);
		} else if (op.type() == OpType.READ) {
			return compositeReadPass(op);
		} else {
			// Only CREATE and READ have a multipart implementation. Any other type runs as one
			// ordinary request of its own type, as execute() runs it: a DELETE is a delete-object
			// request, never a put.
			return executeStandard((O) op);
		}
	}

	/**
	 * The per-type route of {@link #execute} for an operation that is neither composite nor partial,
	 * used for a composite of a type with no multipart implementation. It repeats execute()'s switch
	 * so that execute() itself, on every operation, stays as it was; keep the two in step.
	 */
	private CompletableFuture<Void> executeStandard(final O op) {
		switch (op.type()) {
		case NOOP:
			return CompletableFuture.completedFuture(null);

		case CREATE:
		case UPDATE:
			if (op.srcPath() != null && !op.srcPath().isEmpty()) {
				return copyObject(op);
			}
			return putObject(op);

		case READ:
			return readObject(op);

		case STAT:
			return headObject(op);

		case DELETE:
			return deleteObject(op);

		case LIST:
			return listObjects(op);

		default:
			return CompletableFuture.failedFuture(new UnsupportedOperationException(op.type().toString()));
		}
	}

	/**
	 * A pass of a read split by the size threshold, which sends no request of its own: its parts are
	 * ranged GETs, as on the Netty driver. The initial pass ends SUCC, so that the driver base sends
	 * the parts. The read normally ends in {@link #finishCompositeRead}, on the worker that completed
	 * its last part; this finalization pass runs only when the driver base queued the read, because
	 * a part could not be queued. The read is counted once, when it ends, from the initial pass's
	 * request start to its response end, and counts no bytes: each part counts its own.
	 */
	private static CompletableFuture<Void> compositeReadPass(final CompositeDataOperation op) {
		// A recycled read is a result() copy, which has no parts and counts them all done. Asking for
		// the parts makes them again, so that only a read whose parts have run is finalized.
		op.subOperations();
		if (op.allSubOperationsDone()) {
			endCompositeRead(op);
		} else {
			op.startResponse();
		}
		return CompletableFuture.completedFuture(null);
	}

	/** Every part has ended: the read ends SUCC, or with the status of a part out of retries. */
	private static void endCompositeRead(final CompositeDataOperation op) {
		final String partFailure = op.get(KEY_MPU_FAILURE);
		op.status(partFailure == null ? Status.SUCC : Status.valueOf(partFailure));
		op.finishResponse();
	}

	@Override
	protected boolean finishCompositeRead(final O compositeRead) {
		if (!(compositeRead instanceof CompositeDataOperation)) {
			return false;
		}
		endCompositeRead((CompositeDataOperation) compositeRead);
		handleCompleted(compositeRead);
		return true;
	}

	/**
	 * Handle partial operations (range reads and part uploads).
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> executePartialOperation(final PartialDataOperation op) {
		if (op.type() == OpType.CREATE) {
			// This is a part upload for multipart upload
			return uploadPart(op);
		} else if (op.type() == OpType.READ) {
			// This is a range read for parallel download
			return readRange(op);
		} else {
			return CompletableFuture.failedFuture(
							new UnsupportedOperationException("Partial " + op.type() + " operations are not implemented"));
		}
	}

	private CompletableFuture<Void> putObject(final O op) {
		final var bk = resolveBucketAndKey(op);
		var reqBuilder = PutObjectRequest.builder()
						.bucket(bk[0])
						.key(bk[1]);
		if (integrityMetadataEnabled() && op.integrityMetadata() != null) {
			reqBuilder.metadata(IntegrityMetadataCodec.logicalMetadata(op.integrityMetadata()));
		}
		if (checksumEnabled && checksumAlgorithm != null) {
			// The CRT client sends an object above its minimum part size as a multipart upload, where a
			// whole-object SHA-256 becomes a full-object checksum that SHA-256 does not support; there it
			// computes a checksum per part instead.
			if (checksumAlgorithm == ChecksumAlgorithm.SHA256 && op.integrityMetadata() != null
							&& !crtSplitsPut(op.item())) {
				reqBuilder.checksumSHA256(Base64.getEncoder().encodeToString(
								HexFormat.of().parseHex(op.integrityMetadata().digest())));
			} else {
				reqBuilder.checksumAlgorithm(checksumAlgorithm);
			}
		}

		if (taggingEnabled && !objectTags.isEmpty()) {
			final var tagSet = objectTags.entrySet().stream()
							.map(entry -> Tag.builder().key(entry.getKey()).value(entry.getValue()).build())
							.collect(Collectors.toList());
			reqBuilder.tagging(Tagging.builder().tagSet(tagSet).build());
		}

		if (op.item() instanceof DataItem) {
			DataItem dataItem = (DataItem) op.item();
			dataItem.position(0);
			try {
				final long size = dataItem.size();
				if (size <= 8 * 1024) {
					ByteBuffer buffer = ByteBuffer.allocate((int) size);
					if (dataItem.read(buffer) != size) {
						// A dedupable item's read stops at the end of the data input ring, so an object
						// that wraps it needs another read for the rest.
						while (buffer.hasRemaining()) {
							if (dataItem.read(buffer) <= 0) {
								return CompletableFuture.failedFuture(new IOException(
												"Unexpected read size: " + buffer.position() + " of " + size + " bytes"));
							}
						}
					}
					buffer.flip();
					return dispatchPutObject(
									op, reqBuilder.build(), AsyncRequestBody.fromByteBuffer(buffer));
				}

				LOG.trace(
								"Streaming {} object upload, size={}B, threshold={}B, partSize={}B",
								size <= smallObjectThresholdBytes ? "small" : "large",
								size,
								smallObjectThresholdBytes,
								partSizeBytes);
				final DataItemInputStream inputStream = new DataItemInputStream(dataItem);
				return dispatchPutObject(
								op,
								reqBuilder.build(),
								AsyncRequestBody.fromInputStream(inputStream, size, uploadExecutor));
			} catch (IOException e) {
				return CompletableFuture.failedFuture(e);
			}
		} else if (op.item() instanceof PathItem) {
			Path path = Path.of(op.item().name());
			return dispatchPutObject(op, reqBuilder.build(), AsyncRequestBody.fromFile(path));
		}
		return CompletableFuture.failedFuture(
						new UnsupportedOperationException("s3-aws PUT requires DataItem or PathItem"));
	}

	/** Whether the CRT client sends a PUT of {@code item} as a multipart upload of its own. */
	private boolean crtSplitsPut(final Item item) {
		if (crtMinimumPartSizeBytes <= 0 || !(item instanceof DataItem dataItem)) {
			return false;
		}
		try {
			return dataItem.size() > crtMinimumPartSizeBytes;
		} catch (final IOException e) {
			return false;
		}
	}

	private CompletableFuture<Void> dispatchPutObject(
					final O op, final PutObjectRequest request, final AsyncRequestBody body) {
		markIntegrityRequestDispatched();
		final var response = awaitRequest(s3AsyncClient.putObject(request, body));
		captureResponseIdentity(op, response.versionId(), requestId(response));
		return CompletableFuture.completedFuture(null);
	}

	private static void captureResponseIdentity(
					final Operation<?> op, final String versionId, final String requestId) {
		op.returnedVersionId(versionId);
		op.responseRequestId(requestId);
	}

	private static String requestId(final S3Response response) {
		return response.responseMetadata() == null
						? null
						: response.responseMetadata().requestId();
	}

	private CompletableFuture<Void> readObject(final O op) {
		final var bk = resolveBucketAndKey(op);
		final VersionedObjectIdentity identity = resolveVersionedObjectIdentity(op, bk[1]);

		var reqBuilder = GetObjectRequest.builder()
						.bucket(bk[0])
						.key(identity.key());
		if (identity.versionId() != null) {
			reqBuilder.versionId(identity.versionId());
		}

		final S3AsyncClient readClient = identity.versionId() == null
						? s3AsyncClient
						: exactVersionS3Client();
		// The response arrives with the headers; the body is read from the stream on this worker.
		// The request stays in flight, with its deadline, until the body has been read.
		try (final var inFlight = trackRequest()) {
			readObject(op, inFlight, readClient, reqBuilder.build());
		}
		return CompletableFuture.completedFuture(null);
	}

	private void readObject(
					final O op, final S3AwsInFlightRequest inFlight, final S3AsyncClient readClient,
					final GetObjectRequest request) {
		try (var response = inFlight.await(readClient.getObject(
						request, AsyncResponseTransformer.toBlockingInputStream()))) {
			inFlight.body(response);
			final GetObjectResponse getResponse = response.response();
			captureResponseIdentity(
							op, getResponse.versionId(), requestId(getResponse));
			final IntegrityResponseObserver integrityObserver = integrityMetadataEnabled()
							? new IntegrityResponseObserver(
											getResponse.metadata().entrySet(), getResponse.contentLength())
							: null;

			op.startResponse();
			long bytesRead = 0;
			byte[] buffer = new byte[8192];
			int n;
			while ((n = response.read(buffer)) != -1) {
				if (bytesRead == 0 && n > 0 && op instanceof DataOperation) {
					((DataOperation) op).startDataResponse();
				}
				if (integrityObserver != null && n > 0) {
					integrityObserver.onBody(ByteBuffer.wrap(buffer, 0, n));
				}
				bytesRead += n;
			}
			if (op instanceof DataOperation) {
				((DataOperation) op).countBytesDone(bytesRead);
			}
			if (integrityObserver != null) {
				final IntegrityVerificationResult result = integrityObserver.finish();
				op.integrityVerificationResult(result);
				recordIntegrityReadResult(result);
				if (!result.verified()) {
					op.status(Operation.Status.RESP_FAIL_CORRUPT);
				}
			}
			op.finishResponse();
		} catch (final IOException | RuntimeException e) {
			throw inFlight.failure(e, "Failed to read S3 object data");
		}
	}

	private synchronized S3AsyncClient exactVersionS3Client() {
		if (exactVersionS3ClientClosed) {
			throw new IllegalStateException("Exact-version S3 client is already closed");
		}
		if (exactVersionS3Client == null) {
			exactVersionS3Client = Objects.requireNonNull(
							exactVersionS3ClientSupplier.get(),
							"Exact-version S3 client supplier returned null");
		}
		return exactVersionS3Client;
	}

	/** Checks the requested current-key or exact-version identity with an SDK HEAD call. */
	@Override
	public Presence presence(final DeleteTarget target) {
		final var request = HeadObjectRequest.builder()
						.bucket(target.bucket())
						.key(target.key());
		if (target.versionId() != null) {
			request.versionId(target.versionId());
		}
		try {
			deleteClient(target.versionId() != null).headObject(request.build()).get();
			return Presence.PRESENT;
		} catch (final InterruptedException interrupted) {
			Thread.currentThread().interrupt();
			throwUncheckedIfInterrupted(interrupted);
			return Presence.UNRESOLVED;
		} catch (final RuntimeException | ExecutionException failure) {
			Throwable cause = failure;
			while (cause.getCause() != null && cause != cause.getCause()) {
				cause = cause.getCause();
			}
			if (cause instanceof NoSuchKeyException
							|| cause instanceof S3Exception s3Failure && s3Failure.statusCode() == 404) {
				return Presence.ABSENT;
			}
			if (cause instanceof InterruptedException interrupted) {
				Thread.currentThread().interrupt();
				throwUncheckedIfInterrupted(interrupted);
			}
			LOG.debug("DELETE verification HEAD was unresolved: {}", cause.toString());
			DeleteVerificationCause.report(unresolvedCause(cause));
			return Presence.UNRESOLVED;
		}
	}

	/** An allowlisted cause for an SDK failure: a numeric status or the failure's class, never its text. */
	static DeleteVerificationCause unresolvedCause(final Throwable rootCause) {
		if (rootCause instanceof AwsServiceException service && service.statusCode() > 0) {
			return DeleteVerificationCause.httpStatus(service.statusCode());
		}
		if (rootCause instanceof ConnectException) {
			return DeleteVerificationCause.connectionFailure(rootCause);
		}
		if (rootCause instanceof IOException) {
			return DeleteVerificationCause.ioError(rootCause);
		}
		return DeleteVerificationCause.probeError(rootCause);
	}

	CompletableFuture<Void> deleteObject(final O op) {
		if (op instanceof DeleteRequestOperation deleteOperation) {
			if (deleteOperation.deleteResult() == null) {
				deleteOperation.completeDelete(DeleteTransportResult.representativeItemFallthrough());
			}
			return CompletableFuture.failedFuture(new IllegalArgumentException(
							"Standalone DELETE requests cannot enter the representative-item request builder"));
		}
		final var bk = resolveBucketAndKey(op);
		final VersionedObjectIdentity identity = resolveVersionedObjectIdentity(op, bk[1]);
		final var request = DeleteObjectRequest.builder()
						.bucket(bk[0])
						.key(identity.key());
		if (identity.versionId() != null) {
			request.versionId(identity.versionId());
		}
		awaitRequest(deleteClient(identity.versionId() != null).deleteObject(request.build()));
		return CompletableFuture.completedFuture(null);
	}

	private CompletableFuture<Void> deleteRequest(final DeleteRequestOperation operation) {
		final var request = operation.deleteRequest();
		if (request.targets().size() == 1) {
			final var target = request.targets().get(0);
			final var sdkRequest = DeleteObjectRequest.builder()
							.bucket(request.bucket())
							.key(target.key())
							.overrideConfiguration(b -> b
											.putExecutionAttribute(DELETE_TIMING_OPERATION_ATTRIBUTE, operation)
											.addPlugin(DELETE_TIMING_SDK_PLUGIN));
			if (target.versionId() != null) {
				sdkRequest.versionId(target.versionId());
			}
			final DeleteObjectRequest builtRequest = sdkRequest.build();
			final S3AsyncClient client = standaloneDeleteClient(target.versionId() != null);
			try {
				awaitRequest(client.deleteObject(builtRequest));
			} catch (final CompletionException failure) {
				failDelete(operation, failure);
				return CompletableFuture.completedFuture(null);
			}
			operation.completeDelete(DeleteTransportResult.success(request.targets()));
			return CompletableFuture.completedFuture(null);
		}

		final var objectIdentifiers = request.targets().stream()
						.map(S3AwsStorageDriver::objectIdentifier)
						.toList();
		final var sdkRequest = DeleteObjectsRequest.builder()
						.bucket(request.bucket())
						.overrideConfiguration(b -> b
										.putExecutionAttribute(DELETE_TIMING_OPERATION_ATTRIBUTE, operation)
										.addPlugin(DELETE_TIMING_SDK_PLUGIN))
						.delete(Delete.builder()
										.objects(objectIdentifiers)
										.quiet(false)
										.build())
						.build();
		final boolean exactVersion = request.targets().stream()
						.anyMatch(target -> target.versionId() != null);
		final S3AsyncClient client = standaloneDeleteClient(exactVersion);
		final DeleteObjectsResponse response;
		try {
			response = awaitRequest(client.deleteObjects(sdkRequest));
		} catch (final CompletionException failure) {
			failDelete(operation, failure);
			return CompletableFuture.completedFuture(null);
		}
		operation.completeDelete(deleteTransportResult(response));
		return CompletableFuture.completedFuture(null);
	}

	private static ObjectIdentifier objectIdentifier(final DeleteTarget target) {
		final var identifier = ObjectIdentifier.builder().key(target.key());
		if (target.versionId() != null) {
			identifier.versionId(target.versionId());
		}
		return identifier.build();
	}

	private static DeleteTransportResult deleteTransportResult(
					final DeleteObjectsResponse response) {
		if (response == null) {
			return null;
		}
		final var targetResults = new ArrayList<DeleteTransportTargetResult>(
						response.deleted().size() + response.errors().size());
		for (final var deleted : response.deleted()) {
			targetResults.add(new DeleteTransportTargetResult(
							deleted.key(), deleted.versionId(), true, null));
		}
		for (final var error : response.errors()) {
			targetResults.add(new DeleteTransportTargetResult(
							error.key(), error.versionId(), false, deleteErrorMessage(error)));
		}
		return new DeleteTransportResult(targetResults, null, null);
	}

	private static String deleteErrorMessage(final S3Error error) {
		final String code = error.code();
		final String message = error.message();
		if (code == null || code.isEmpty()) {
			return message;
		}
		return message == null || message.isEmpty() ? code : code + ": " + message;
	}

	/**
	 * A request that failed gets one conservative failed result. A cancelled request is left to
	 * invokeNio, which gives a DELETE cancelled at stop no result.
	 */
	private static void failDelete(final DeleteRequestOperation operation, final CompletionException failure) {
		final Status status = classifyFailure(failure);
		LOG.debug(
						"Standalone DELETE request with {} targets failed: {}",
						operation.deleteRequest().targets().size(), status);
		operation.completeDelete(DeleteTransportResult.failure(
						status, DELETE_TRANSPORT_FAILURE));
	}

	private S3AsyncClient deleteClient(final boolean exactVersion) {
		return exactVersion ? exactVersionS3Client() : s3AsyncClient;
	}

	private S3AsyncClient standaloneDeleteClient(final boolean exactVersion) {
		if (lazyStandaloneDeleteResources != null) {
			return lazyStandaloneDeleteResources.client();
		}
		return standaloneDeleteS3Client == null ? deleteClient(exactVersion) : standaloneDeleteS3Client;
	}

	private CompletableFuture<Void> headObject(final O op) {
		final var bk = resolveBucketAndKey(op);
		final VersionedObjectIdentity identity = resolveVersionedObjectIdentity(op, bk[1]);
		final var request = HeadObjectRequest.builder()
						.bucket(bk[0])
						.key(identity.key());
		if (identity.versionId() != null) {
			request.versionId(identity.versionId());
		}
		awaitRequest(deleteClient(identity.versionId() != null).headObject(request.build()));
		return CompletableFuture.completedFuture(null);
	}

	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> listObjects(final O op) {
		final var listOp = (ListOperation<? extends PathItem>) op;
		final var options = listOp.options();

		// Resolve bucket from srcPath (e.g. "/spttest" → "spttest")
		String targetBucket = bucketName;
		final var srcPath = op.srcPath();
		if (srcPath != null && !srcPath.isEmpty()) {
			final var rel = srcPath.startsWith("/") ? srcPath.substring(1) : srcPath;
			final var slash = rel.indexOf('/');
			targetBucket = slash > 0 ? rel.substring(0, slash) : rel;
		}

		final var maxKeys = options.maxKeys() > 0 ? Math.min(options.maxKeys(), 1000) : 1000;
		if (options.includeVersions()) {
			return listObjectVersions(op, listOp, options, targetBucket, maxKeys);
		}

		ListObjectsV2Request.Builder reqBuilder = ListObjectsV2Request.builder()
						.bucket(targetBucket)
						.maxKeys(maxKeys)
						.overrideConfiguration(b -> b
										.putExecutionAttribute(LIST_TTFB_OPERATION_ATTRIBUTE, listOp)
										.addPlugin(LIST_TTFB_SDK_PLUGIN));

		// Prefix from the item name (the framework sets item name as the listing prefix)
		final var prefix = op.item().name();
		if (prefix != null && !prefix.isEmpty()) {
			// Strip leading slash — S3 prefixes don't start with /
			reqBuilder.prefix(prefix.startsWith("/") ? prefix.substring(1) : prefix);
		}

		// Delimiter
		final var delimiter = options.delimiter();
		if (delimiter != null && !delimiter.isEmpty()) {
			reqBuilder.delimiter(delimiter);
		}

		// Pagination via continuationToken or startAfter
		final var contToken = options.continuationToken();
		if (contToken != null && !contToken.isEmpty()) {
			reqBuilder.continuationToken(contToken);
		} else {
			final var startAfter = listOp.startAfter();
			if (startAfter != null && !startAfter.isEmpty()) {
				reqBuilder.startAfter(startAfter);
			}
		}

		final ListObjectsV2Response resp = awaitRequest(s3AsyncClient.listObjectsV2(reqBuilder.build()));
		int objectCount = 0;
		long bytesTotal = 0;
		final List<ListedObject> listedObjects = new ArrayList<>(resp.contents().size());
		String firstKey = null;
		String lastKey = null;

		for (S3Object s3obj : resp.contents()) {
			objectCount++;
			if (options.fetchMetadata()) {
				bytesTotal += s3obj.size();
			}
			final var key = s3obj.key();
			listedObjects.add(new ListedObject(key, Math.max(0, s3obj.size())));
			if (firstKey == null) {
				firstKey = key;
			}
			lastKey = key;
		}

		listOp.objectsListed(objectCount);
		listOp.listedObjects(listedObjects);
		listOp.bytesListed(options.fetchMetadata() ? bytesTotal : 0);
		listOp.truncated(Boolean.TRUE.equals(resp.isTruncated()));

		if (firstKey != null) {
			listOp.pageFirstKey(firstKey);
		}
		listOp.continuationToken(resp.nextContinuationToken());

		// Update options with the new continuation token for the next page
		listOp.options(
						options.toBuilder()
										.continuationToken(resp.nextContinuationToken())
										.build());

		if (lastKey != null) {
			listOp.startAfter(lastKey);
		}
		listOp.countBytesDone(listOp.bytesListed());
		if (listOp.respDataTimeStart() == 0) {
			LOG.debug("{}: LIST completed before first body byte was observed; TTFB unavailable", listOp);
		}
		return CompletableFuture.completedFuture(null);
	}

	private CompletableFuture<Void> listObjectVersions(
					final O op,
					final ListOperation<? extends PathItem> listOp,
					final ListOptions options,
					final String targetBucket,
					final int maxKeys) {
		final ListObjectVersionsRequest.Builder request = ListObjectVersionsRequest.builder()
						.bucket(targetBucket)
						.maxKeys(maxKeys)
						.overrideConfiguration(b -> b
										.putExecutionAttribute(LIST_TTFB_OPERATION_ATTRIBUTE, listOp)
										.addPlugin(LIST_TTFB_SDK_PLUGIN));
		final String prefix = op.item().name();
		if (prefix != null && !prefix.isEmpty()) {
			request.prefix(prefix.startsWith("/") ? prefix.substring(1) : prefix);
		}
		if (options.delimiter() != null && !options.delimiter().isEmpty()) {
			request.delimiter(options.delimiter());
		}
		if (options.keyMarker() != null && !options.keyMarker().isEmpty()) {
			request.keyMarker(options.keyMarker());
		}
		if (options.versionIdMarker() != null && !options.versionIdMarker().isEmpty()) {
			request.versionIdMarker(options.versionIdMarker());
		}

		final ListObjectVersionsResponse response = awaitRequest(s3AsyncClient.listObjectVersions(request.build()));
		final boolean truncated = Boolean.TRUE.equals(response.isTruncated());
		if (truncated
						&& (response.nextKeyMarker() == null
										|| response.nextKeyMarker().isEmpty()
										|| response.nextVersionIdMarker() == null
										|| response.nextVersionIdMarker().isEmpty())) {
			throw new IllegalStateException(
							"Truncated S3 version LIST result is missing its next markers");
		}
		final List<ListedObject> listedObjects = new ArrayList<>(response.versions().size());
		long bytesTotal = 0;
		String firstKey = null;
		String lastKey = null;
		for (final ObjectVersion version : response.versions()) {
			final String key = version.key();
			final String versionId = version.versionId();
			if (key == null || key.isEmpty() || versionId == null || versionId.isEmpty()) {
				throw new IllegalStateException(
								"ListObjectVersions returned a data version without an exact identity");
			}
			final Long responseSize = version.size();
			if (responseSize == null) {
				throw new IllegalStateException(
								"S3 LIST entry is missing Size for key \"" + key + "\"");
			}
			final long size = Math.max(0L, responseSize);
			listedObjects.add(new ListedObject(key, size, versionId));
			if (options.fetchMetadata()) {
				bytesTotal = Math.addExact(bytesTotal, size);
			}
			if (firstKey == null || key.compareTo(firstKey) < 0) {
				firstKey = key;
			}
			if (lastKey == null || key.compareTo(lastKey) > 0) {
				lastKey = key;
			}
		}
		for (final DeleteMarkerEntry deleteMarker : response.deleteMarkers()) {
			final String key = deleteMarker.key();
			if (key != null && !key.isEmpty()) {
				if (firstKey == null || key.compareTo(firstKey) < 0) {
					firstKey = key;
				}
				if (lastKey == null || key.compareTo(lastKey) > 0) {
					lastKey = key;
				}
			}
		}
		listOp.objectsListed(listedObjects.size() + response.deleteMarkers().size());
		listOp.listedObjects(listedObjects);
		listOp.deleteMarkersListed(response.deleteMarkers().size());
		listOp.bytesListed(options.fetchMetadata() ? bytesTotal : 0);
		listOp.truncated(truncated);
		if (firstKey != null) {
			listOp.pageFirstKey(firstKey);
		}
		listOp.continuationToken(response.nextKeyMarker());
		listOp.options(
						options.toBuilder()
										.continuationToken(null)
										.keyMarker(response.nextKeyMarker())
										.versionIdMarker(response.nextVersionIdMarker())
										.build());
		if (lastKey != null) {
			listOp.startAfter(lastKey);
		}
		listOp.countBytesDone(listOp.bytesListed());
		if (listOp.respDataTimeStart() == 0) {
			LOG.debug(
							"{}: LIST versions completed before first body byte was observed; TTFB unavailable",
							listOp);
		}
		return CompletableFuture.completedFuture(null);
	}

	private static void markListDataResponseStart(final ListOperation<? extends PathItem> op) {
		if (op.respDataTimeStart() == 0) {
			try {
				op.startDataResponse();
			} catch (final IllegalStateException e) {
				LOG.debug("{}: failed to mark LIST data response start", op, e);
			}
		}
	}

	static Publisher<ByteBuffer> wrapListDataResponsePublisher(
					final Publisher<ByteBuffer> delegate,
					final ListOperation<? extends PathItem> op) {
		final AtomicBoolean firstBodyBytesObserved = new AtomicBoolean(false);
		return subscriber -> delegate.subscribe(new Subscriber<>() {
			@Override
			public void onSubscribe(final Subscription subscription) {
				subscriber.onSubscribe(subscription);
			}

			@Override
			public void onNext(final ByteBuffer byteBuffer) {
				if (byteBuffer != null
								&& byteBuffer.remaining() > 0
								&& firstBodyBytesObserved.compareAndSet(false, true)) {
					markListDataResponseStart(op);
				}
				subscriber.onNext(byteBuffer);
			}

			@Override
			public void onError(final Throwable throwable) {
				subscriber.onError(throwable);
			}

			@Override
			public void onComplete() {
				subscriber.onComplete();
			}
		});
	}

	static final class ListTtfbExecutionInterceptor implements ExecutionInterceptor {
		@Override
		public Optional<Publisher<ByteBuffer>> modifyAsyncHttpResponseContent(
						final Context.ModifyHttpResponse context,
						final ExecutionAttributes executionAttributes) {
			final ListOperation<? extends PathItem> op = executionAttributes.getAttribute(LIST_TTFB_OPERATION_ATTRIBUTE);
			if (op == null) {
				return context.responsePublisher();
			}
			return context.responsePublisher()
							.map(publisher -> wrapListDataResponsePublisher(publisher, op));
		}
	}

	static final class DeleteTimingExecutionInterceptor implements ExecutionInterceptor {
		@Override
		public void beforeTransmission(
						final Context.BeforeTransmission context,
						final ExecutionAttributes executionAttributes) {
			final DeleteRequestOperation op = executionAttributes.getAttribute(
							DELETE_TIMING_OPERATION_ATTRIBUTE);
			if (op != null) {
				final SdkHttpExecutionAttributes current = executionAttributes.getAttribute(
								SdkInternalExecutionAttribute.SDK_HTTP_EXECUTION_ATTRIBUTES);
				final var transportAttributes = current == null
								? SdkHttpExecutionAttributes.builder()
								: current.toBuilder();
				transportAttributes.put(DeleteTimingAsyncHttpClient.DELETE_OPERATION, op);
				executionAttributes.putAttribute(
								SdkInternalExecutionAttribute.SDK_HTTP_EXECUTION_ATTRIBUTES,
								transportAttributes.build());
			}
		}
	}

	static final class ListTtfbSdkPlugin implements SdkPlugin {
		@Override
		public void configureClient(final SdkServiceClientConfiguration.Builder builder) {
			builder.overrideConfiguration(b -> b.addExecutionInterceptor(LIST_TTFB_INTERCEPTOR));
		}
	}

	static final class DeleteTimingSdkPlugin implements SdkPlugin {
		@Override
		public void configureClient(final SdkServiceClientConfiguration.Builder builder) {
			builder.overrideConfiguration(b -> b.addExecutionInterceptor(DELETE_TIMING_INTERCEPTOR));
		}
	}

	/**
	 * List objects in the bucket with optional prefix and options.
	 */
	@Override
	public List<I> list(
					final ItemFactory<I> itemFactory,
					final String path,
					final String prefix,
					final int idRadix,
					final I lastPrevItem,
					final int count,
					final ListOptions options) throws IOException {
		try {
			// Extract bucket from path parameter, falling back to configured bucketName
			String targetBucket = bucketName;
			if (path != null && !path.isEmpty()) {
				String rel = path.startsWith("/") ? path.substring(1) : path;
				int slash = rel.indexOf('/');
				targetBucket = slash > 0 ? rel.substring(0, slash) : rel;
			}

			// Listed items are named "/<bucket>/<key>", as the s3 driver names them, so that every
			// later operation resolves the listed bucket and the whole key.
			final String bucketPath = "/" + targetBucket;

			int maxKeys = Math.min(Math.max(count, 1), 1000);

			ListObjectsV2Request.Builder reqBuilder = ListObjectsV2Request.builder()
							.bucket(targetBucket)
							.maxKeys(maxKeys);
			// Use prefix parameter directly like S3 driver does
			if (prefix != null && !prefix.isEmpty()) {
				reqBuilder.prefix(prefix);
			}

			// Handle pagination: continuationToken → startAfter → lastPrevItem
			if (options != null && options.continuationToken() != null && !options.continuationToken().isEmpty()) {
				reqBuilder.continuationToken(options.continuationToken());
			} else if (options != null && options.startAfter() != null && !options.startAfter().isEmpty()) {
				reqBuilder.startAfter(options.startAfter());
			} else if (lastPrevItem != null) {
				reqBuilder.startAfter(listedKey(lastPrevItem.name(), bucketPath));
			}

			ListObjectsV2Response resp = s3AsyncClient.listObjectsV2(reqBuilder.build()).join();

			List<I> result = new ArrayList<>(maxKeys);
			for (S3Object s3obj : resp.contents()) {
				String itemName = bucketPath + "/" + s3obj.key();

				// Parse offset from object key using idRadix like S3 driver does
				long offset = 0;
				try {
					// Try to parse the key as a number for offset
					String keyWithoutPrefix = s3obj.key();
					// Remove any path prefix to get just the numeric part
					int lastSlash = keyWithoutPrefix.lastIndexOf('/');
					if (lastSlash >= 0) {
						keyWithoutPrefix = keyWithoutPrefix.substring(lastSlash + 1);
					}
					offset = Long.parseLong(keyWithoutPrefix, idRadix);
				} catch (NumberFormatException e) {
					offset = 0;
				}
				I item = itemFactory.getItem(itemName, offset, s3obj.size());
				result.add(item);
			}

			// Add null poison marker if not truncated (matches standard S3 driver)
			if (!Boolean.TRUE.equals(resp.isTruncated())) {
				result.add(null); // poison marker
			}

			return result;
		} catch (Exception e) {
			// Unwrap CompletionException from .join() call
			Throwable cause = e;
			if (e instanceof java.util.concurrent.CompletionException) {
				cause = e.getCause();
				if (cause == null) {
					cause = e;
				}
			}
			if (cause instanceof S3Exception) {
				throw new IOException("Failed to list objects", cause);
			}
			throw new IOException("Failed to list objects", e);
		}
	}

	/**
	 * Returns the key a listed item's name stands for, for the next page's start-after: the name
	 * without its bucket when it holds the listed bucket, otherwise the name without a leading
	 * slash, as before.
	 */
	static String listedKey(final String itemName, final String bucketPath) {
		if (ItemNamePaths.holdsPath(itemName, bucketPath)) {
			return ItemNamePaths.relativeToPath(itemName, bucketPath);
		}
		return itemName.startsWith("/") ? itemName.substring(1) : itemName;
	}

	/**
	 * List objects in the bucket with optional prefix.
	 */
	@Override
	public List<I> list(
					final ItemFactory<I> itemFactory,
					final String path,
					final String prefix,
					final int idRadix,
					final I lastPrevItem,
					final int count) throws IOException {
		return list(itemFactory, path, prefix, idRadix, lastPrevItem, count, ListOptions.DEFAULT);
	}

	@Override
	public com.dell.spt.base.storage.driver.ListDiscoveryProbe.DiscoverResult probeCommonPrefixes(
					final String bucketPath,
					final String prefix,
					final String delimiter,
					final int maxKeys) throws IOException {
		try {
			// Extract bucket name from bucketPath
			String targetBucket = bucketName;
			if (bucketPath != null && !bucketPath.isEmpty()) {
				if (bucketPath.startsWith("/")) {
					targetBucket = bucketPath.substring(1);
				} else {
					targetBucket = bucketPath;
				}
			}

			ListObjectsV2Request.Builder reqBuilder = ListObjectsV2Request.builder()
							.bucket(targetBucket)
							.maxKeys(Math.min(Math.max(maxKeys, 1), 1000));

			if (prefix != null && !prefix.isEmpty()) {
				reqBuilder.prefix(prefix);
			}
			if (delimiter != null && !delimiter.isEmpty()) {
				reqBuilder.delimiter(delimiter);
			}

			ListObjectsV2Response resp = s3AsyncClient.listObjectsV2(reqBuilder.build()).join();

			List<String> commonPrefixes = resp.commonPrefixes().stream()
							.map(CommonPrefix::prefix)
							.collect(Collectors.toList());

			boolean truncated = Boolean.TRUE.equals(resp.isTruncated());
			boolean hasContents = resp.contents() != null && !resp.contents().isEmpty();
			return new com.dell.spt.base.storage.driver.ListDiscoveryProbe.DiscoverResult(
							commonPrefixes, hasContents, truncated);
		} catch (Exception e) {
			// Unwrap CompletionException from .join() call
			Throwable cause = e;
			if (e instanceof java.util.concurrent.CompletionException) {
				cause = e.getCause();
				if (cause == null) {
					cause = e;
				}
			}
			if (cause instanceof S3Exception) {
				throw new IOException("Failed to probe common prefixes", cause);
			}
			throw new IOException("Failed to probe common prefixes", e);
		}
	}

	public String getBucketName() {
		return bucketName;
	}

	// -----------------------------------------------------------------------
	// Multipart Upload Operations
	// -----------------------------------------------------------------------

	/**
	 * Initiate a multipart upload. A 2xx reply without a usable upload ID, or whose body the client
	 * cannot parse as XML, fails the upload with {@link MissingUploadIdException}: no part follows.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> initiateMultipartUpload(final CompositeDataOperation op) {
		final var bk = resolveBucketAndKey((O) op);
		var reqBuilder = CreateMultipartUploadRequest.builder()
						.bucket(bk[0])
						.key(bk[1]);
		if (integrityMetadataEnabled() && op.integrityMetadata() != null) {
			reqBuilder.metadata(IntegrityMetadataCodec.logicalMetadata(op.integrityMetadata()));
		}

		// Add checksum algorithm if enabled
		if (checksumEnabled && checksumAlgorithm != null) {
			reqBuilder.checksumAlgorithm(checksumAlgorithm);
		}

		markIntegrityRequestDispatched();
		final CreateMultipartUploadResponse response;
		try {
			response = awaitRequest(s3AsyncClient.createMultipartUpload(reqBuilder.build()));
		} catch (final RuntimeException e) {
			// A reply cut short by its connection fails in the client before its body is parsed and
			// stays retryable; a whole body that is not XML is the target's answer.
			if (!Thread.currentThread().isInterrupted() && !(e instanceof S3AwsRequests.RequestStoppedException)
							&& isXmlParseFailure(e)) {
				return CompletableFuture.failedFuture(new MissingUploadIdException("the body is not XML", e));
			}
			throw e;
		}
		if (response == null) {
			return CompletableFuture.failedFuture(new MissingUploadIdException("no response", null));
		}
		captureResponseIdentity(op, null, requestId(response));
		final String uploadId = response.uploadId();
		if (uploadId == null || uploadId.isBlank()) {
			return CompletableFuture.failedFuture(
							new MissingUploadIdException(uploadId == null ? null : "it is empty or blank", null));
		}
		op.put(KEY_UPLOAD_ID, uploadId);
		return CompletableFuture.completedFuture(null);
	}

	/**
	 * Upload a single part of a multipart upload.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> uploadPart(final PartialDataOperation op) {
		final var parentOp = op.parent();
		if (parentOp == null) {
			return CompletableFuture.failedFuture(new IllegalArgumentException("Partial operation parent must be CompositeDataOperation"));
		}

		final CompositeDataOperation parent = parentOp;
		final String uploadId = parent.get(KEY_UPLOAD_ID);
		if (uploadId == null) {
			return CompletableFuture.failedFuture(new IllegalStateException("Upload ID not found in parent operation"));
		}

		final var bk = resolveBucketAndKey((O) parent);
		final int partNumber = op.partNumber() + 1; // S3 uses 1-based part numbers

		var reqBuilder = UploadPartRequest.builder()
						.bucket(bk[0])
						.key(bk[1])
						.uploadId(uploadId)
						.partNumber(partNumber);
		// The client computes the part's checksum with the upload's algorithm, so that the part matches
		// the upload and its value can be listed in the completion.
		if (checksumEnabled && checksumAlgorithm != null) {
			reqBuilder.checksumAlgorithm(checksumAlgorithm);
		}

		final DataItem dataItem = op.item();
		if (dataItem != null) {
			dataItem.position(0);
			try {
				final long size = dataItem.size();
				final DataItemInputStream inputStream = new DataItemInputStream(dataItem);
				// Use dedicated upload executor to maximize throughput
				final var response = awaitRequest(s3AsyncClient.uploadPart(
								reqBuilder.build(),
								AsyncRequestBody.fromInputStream(inputStream, size, uploadExecutor)));
				final String eTag = response == null ? null : response.eTag();
				if (unusablePartETag(eTag)) {
					return CompletableFuture.failedFuture(new MissingPartETagException(partNumber));
				}
				// Store the ETag in the parent operation context
				// Key format: part number as string
				parent.put(String.valueOf(partNumber), eTag);
				if (checksumEnabled && checksumAlgorithm != null) {
					final String partChecksum = partChecksum(response, checksumAlgorithm);
					if (partChecksum != null && !partChecksum.isBlank()) {
						parent.put(KEY_PART_CHECKSUM_PREFIX + partNumber, partChecksum);
					}
				}
				return CompletableFuture.completedFuture(null);
			} catch (IOException e) {
				return CompletableFuture.failedFuture(e);
			}
		} else {
			return CompletableFuture.failedFuture(new UnsupportedOperationException("Part upload requires DataItem"));
		}
	}

	/**
	 * Complete a multipart upload.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> completeMultipartUpload(final CompositeDataOperation op) {
		final String uploadId = op.get(KEY_UPLOAD_ID);
		if (uploadId == null) {
			return CompletableFuture.failedFuture(new IllegalStateException("Upload ID not found"));
		}

		final var bk = resolveBucketAndKey((O) op);
		final List<CompletedPart> completedParts = new ArrayList<>();

		// Collect all uploaded parts from the operation context
		for (var subOp : op.subOperations()) {
			if (subOp instanceof PartialDataOperation) {
				final int partNumber = ((PartialDataOperation) subOp).partNumber() + 1;
				final String eTag = op.get(String.valueOf(partNumber));
				if (unusablePartETag(eTag)) {
					return CompletableFuture.failedFuture(new MissingPartETagException(partNumber));
				}
				final var partBuilder = CompletedPart.builder()
								.partNumber(partNumber)
								.eTag(eTag);
				if (checksumEnabled && checksumAlgorithm != null) {
					final String partChecksum = op.get(KEY_PART_CHECKSUM_PREFIX + partNumber);
					// A part whose reply carried no checksum is listed by its ETag alone.
					if (partChecksum != null && !partChecksum.isBlank()) {
						completedPartChecksum(partBuilder, checksumAlgorithm, partChecksum);
					}
				}
				completedParts.add(partBuilder.build());
			}
		}

		if (completedParts.isEmpty()) {
			return CompletableFuture.failedFuture(new IllegalStateException("No parts to complete"));
		}

		var reqBuilder = CompleteMultipartUploadRequest.builder()
						.bucket(bk[0])
						.key(bk[1])
						.uploadId(uploadId)
						.multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build());

		final var response = awaitRequest(s3AsyncClient.completeMultipartUpload(reqBuilder.build()));
		captureResponseIdentity(op, response.versionId(), requestId(response));
		return CompletableFuture.completedFuture(null);
	}

	/** The part checksum of {@code algorithm} that the target returned for a part, or {@code null}. */
	private static String partChecksum(final UploadPartResponse response, final ChecksumAlgorithm algorithm) {
		return switch (algorithm) {
		case CRC32 -> response.checksumCRC32();
		case CRC32_C -> response.checksumCRC32C();
		case SHA1 -> response.checksumSHA1();
		case SHA256 -> response.checksumSHA256();
		case CRC64_NVME -> response.checksumCRC64NVME();
		default -> null;
		};
	}

	/** Lists a part's {@code checksum} of {@code algorithm} in its completion entry. */
	private static void completedPartChecksum(
					final CompletedPart.Builder builder, final ChecksumAlgorithm algorithm, final String checksum) {
		switch (algorithm) {
		case CRC32 -> builder.checksumCRC32(checksum);
		case CRC32_C -> builder.checksumCRC32C(checksum);
		case SHA1 -> builder.checksumSHA1(checksum);
		case SHA256 -> builder.checksumSHA256(checksum);
		case CRC64_NVME -> builder.checksumCRC64NVME(checksum);
		default -> {}
		}
	}

	/**
	 * Abort a multipart upload.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> abortMultipartUpload(final CompositeDataOperation op) {
		final String uploadId = op.get(KEY_UPLOAD_ID);
		if (uploadId == null) {
			return CompletableFuture.failedFuture(new IllegalStateException("Upload ID not found"));
		}

		final var bk = resolveBucketAndKey((O) op);
		awaitRequest(s3AsyncClient.abortMultipartUpload(
						AbortMultipartUploadRequest.builder()
										.bucket(bk[0])
										.key(bk[1])
										.uploadId(uploadId)
										.build()));
		return CompletableFuture.completedFuture(null);
	}

	// -----------------------------------------------------------------------
	// Range Read Operations
	// -----------------------------------------------------------------------

	/**
	 * Read a specific byte range of an object.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> readRange(final PartialDataOperation op) {
		final var parentOp = op.parent();
		final var bk = resolveBucketAndKey((O) parentOp);

		// The part's position in the object, as on the Netty driver. The part item's offset is its
		// position in the data ring, which is the object's offset plus this.
		final long rangeStart = (long) op.partNumber() * parentOp.sizeThreshold();
		final long rangeEnd;
		try {
			rangeEnd = rangeStart + op.item().size() - 1;
		} catch (IOException e) {
			return CompletableFuture.failedFuture(e);
		}

		var reqBuilder = GetObjectRequest.builder()
						.bucket(bk[0])
						.key(bk[1])
						.range("bytes=" + rangeStart + "-" + rangeEnd);

		// Get the response asynchronously - this completes when headers arrive
		// Since invokeNio already blocks, we can wait here and read synchronously
		// This avoids the overhead of thenAcceptAsync and the thread pool bottleneck
		try (final var inFlight = trackRequest()) {
			readRange(op, inFlight, reqBuilder.build());
		}
		return CompletableFuture.completedFuture(null);
	}

	private void readRange(final PartialDataOperation op, final S3AwsInFlightRequest inFlight, final GetObjectRequest request) {
		try (var response = inFlight.await(s3AsyncClient.getObject(
						request, AsyncResponseTransformer.toBlockingInputStream()))) {
			inFlight.body(response);
			op.startResponse();
			// This blocking read runs on the caller thread (virtual thread)
			long bytesRead = 0;
			byte[] buffer = new byte[8192];
			int n;
			while ((n = response.read(buffer)) != -1) {
				if (bytesRead == 0 && n > 0) {
					op.startDataResponse();
				}
				bytesRead += n;
			}
			op.countBytesDone(bytesRead);
			op.finishResponse();
		} catch (final IOException | RuntimeException e) {
			throw inFlight.failure(e, "Failed to read S3 object range");
		}
	}

	// -----------------------------------------------------------------------
	// Copy Operations
	// -----------------------------------------------------------------------

	/**
	 * Copy an object from source to destination. See {@link #copySourcePath} for the source, built
	 * from the item's name as the first attempt had it, which {@link Operation#copySource()} keeps; the
	 * copy lands at the item's name under the destination path, which for a listed item holds the
	 * source bucket.
	 */
	@SuppressWarnings("unchecked")
	private CompletableFuture<Void> copyObject(final O op) {
		final var dstBk = resolveBucketAndKey(op);
		final var srcPath = op.srcPath();
		if (srcPath == null || srcPath.isEmpty()) {
			return CompletableFuture.failedFuture(new IllegalArgumentException("Source path is required for copy operation"));
		}

		// A copy sent again reads by the name its first attempt had, not the one result() rebuilt under
		// the destination path.
		String sourceName = op.copySource();
		if (sourceName == null) {
			sourceName = op.item().name();
			op.copySource(sourceName);
		}
		final String[] srcBk = parseBucketAndKey(copySourcePath(sourceName, srcPath));

		var reqBuilder = CopyObjectRequest.builder()
						.sourceBucket(srcBk[0])
						.sourceKey(srcBk[1])
						.destinationBucket(dstBk[0])
						.destinationKey(dstBk[1]);

		awaitRequest(s3AsyncClient.copyObject(reqBuilder.build()));
		return CompletableFuture.completedFuture(null);
	}

	/**
	 * Returns the full path of the object a copy reads. For a copy step, a CREATE whose source path
	 * is a bucket, {@code /src} or {@code /src/}, that is the item in that bucket: the item's name
	 * when it already holds the path, otherwise the path joined with the name. This is the object
	 * the {@code s3} driver names in {@code x-amz-copy-source}. This driver lists names as
	 * {@code /<bucket>/<key>}, as the {@code s3} driver does, so a listed item of {@code /src} is
	 * read as {@code /src/<key>} and lands at {@code <dst>/src/<key>}.
	 *
	 * <p>Any other source path is the source itself, as before: {@code /src/key} copies that one
	 * object to every item. Only a CREATE is a copy; an UPDATE is a PUT (see {@link #execute}).
	 */
	static String copySourcePath(final String itemName, final String srcPath) {
		if (!isBucketPath(srcPath)) {
			return srcPath;
		}
		return ItemNamePaths.holdsPath(itemName, srcPath) ? itemName : ItemNamePaths.join(srcPath, itemName);
	}

	/** Whether a path names a bucket alone: {@code /bucket}, with or without a trailing slash. */
	private static boolean isBucketPath(final String path) {
		final int end = path.endsWith("/") ? path.length() - 1 : path.length();
		return path.startsWith("/") && end > 1 && path.lastIndexOf('/', end - 1) == 0;
	}

	@Override
	public boolean supportsStandaloneDeleteRequests() {
		return true;
	}

	@Override
	public void prepareStandaloneDelete() {
		standaloneDeleteClient(false);
	}

	@Override
	protected void doClose()
					throws IOException {
		try {
			closeResources();
		} finally {
			// Only now, with the clients closed, may the CRT stop serving Java at a JVM shutdown. A
			// close that throws or is interrupted releases it too, and a repeated close does nothing.
			if (crtShutdownRef != null) {
				crtShutdownRef.release();
			}
		}
	}

	private void closeResources()
					throws IOException {
		closed = true;
		if (watchdogLock != null) {
			synchronized (watchdogLock) {
				final Thread watchdog = requestWatchdog;
				if (watchdog != null) {
					watchdog.interrupt();
				}
				// Closing ends the grace: end what is still in flight now rather than later.
				stopGraceOver = true;
				final int ended = stopRequestsInFlight();
				if (ended > 0) {
					LOG.warn("{} request(s) still in flight when the driver closed were cancelled", ended);
				}
			}
		}
		try {
			if (lazyStandaloneDeleteResources != null) {
				lazyStandaloneDeleteResources.close();
				LOG.info("Standalone DELETE resources closed successfully");
			}
		} catch (final RuntimeException | Error e) {
			LOG.warn("Failed to close standalone DELETE resources: {}", e.getMessage());
		}
		try {
			if (s3AsyncClient != null) {
				s3AsyncClient.close();
				LOG.info("S3AsyncClient closed successfully");
			}
		} catch (Exception e) {
			LOG.warn("Failed to close S3AsyncClient: {}", e.getMessage());
		}
		try {
			final S3AsyncClient exactVersionClient;
			synchronized (this) {
				exactVersionS3ClientClosed = true;
				exactVersionClient = exactVersionS3Client;
			}
			if (exactVersionClient != null && exactVersionClient != s3AsyncClient) {
				exactVersionClient.close();
				LOG.info("Exact-version S3AsyncClient closed successfully");
			}
		} catch (Exception e) {
			LOG.warn("Failed to close exact-version S3AsyncClient: {}", e.getMessage());
		}
		try {
			if (standaloneDeleteS3Client != null
							&& standaloneDeleteS3Client != s3AsyncClient
							&& standaloneDeleteS3Client != exactVersionS3Client) {
				standaloneDeleteS3Client.close();
				LOG.info("Standalone DELETE S3AsyncClient closed successfully");
			}
		} catch (Exception e) {
			LOG.warn("Failed to close standalone DELETE S3AsyncClient: {}", e.getMessage());
		}
		try {
			if (standaloneDeleteHttpClient != null) {
				standaloneDeleteHttpClient.close();
				LOG.info("Standalone DELETE HTTP client closed successfully");
			}
		} catch (Exception e) {
			LOG.warn("Failed to close standalone DELETE HTTP client: {}", e.getMessage());
		}

		try {
			// Shutdown the upload executor service to release thread pool resources
			if (uploadExecutor != null) {
				uploadExecutor.shutdown();
				// Wait for pending tasks to complete (with timeout)
				if (!uploadExecutor.awaitTermination(30, java.util.concurrent.TimeUnit.SECONDS)) {
					LOG.warn("Upload executor service did not terminate gracefully, forcing shutdown");
					uploadExecutor.shutdownNow();
				}
				LOG.info("Upload executor service shutdown successfully");
			}
		} catch (InterruptedException e) {
			// A close on an interrupted thread stops waiting at once. The clients are already closed and
			// nothing depends on the wait, so interrupt the tasks still running rather than leave them.
			uploadExecutor.shutdownNow();
			LOG.warn("Upload executor service shutdown interrupted, forcing shutdown");
			Thread.currentThread().interrupt();
		} catch (Exception e) {
			LOG.warn("Failed to shutdown upload executor service: {}", e.getMessage());
		}

		// Call parent's doClose to clean up base class resources
		super.doClose();
	}
}

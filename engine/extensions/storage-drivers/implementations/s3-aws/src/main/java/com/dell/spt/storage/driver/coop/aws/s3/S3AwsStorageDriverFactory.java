package com.dell.spt.storage.driver.coop.aws.s3;

import com.dell.spt.base.Constants;
import com.dell.spt.base.config.IllegalConfigurationException;
import com.dell.spt.base.data.DataInput;
import com.dell.spt.base.env.ExtensionBase;
import com.dell.spt.base.item.Item;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.storage.driver.StorageDriverFactory;
import com.dell.spt.base.storage.driver.bucket.AwsS3Region;
import com.dell.spt.base.storage.driver.bucket.TargetBucketControl;
import com.dell.spt.base.storage.driver.bucket.TargetBucketControlFactory;
import com.github.akurilov.confuse.Config;
import com.github.akurilov.confuse.SchemaProvider;
import com.github.akurilov.confuse.io.yaml.YamlSchemaProviderBase;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.http.crt.AwsCrtAsyncHttpClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.net.URI;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ServiceLoader entry point for the AWS SDK based S3 storage driver.
 */
public final class S3AwsStorageDriverFactory<I extends Item, O extends Operation<I>>
				extends ExtensionBase
				implements StorageDriverFactory<I, O, S3AwsStorageDriver<I, O>>, TargetBucketControlFactory {

	private static final Logger LOG = LoggerFactory.getLogger(S3AwsStorageDriverFactory.class);
	private static final String NAME = "s3-aws";
	private static final String DEFAULTS_FILE_NAME = "defaults-storage-s3-aws.yaml";
	// Path-style access: S3-compatible stores (SeaweedFS, MinIO) require it, and AWS accepts it.
	private static final boolean PATH_STYLE = true;
	private static final Set<String> REGION_CONFLICT_WARNINGS = ConcurrentHashMap.newKeySet();
	private final S3AwsStandaloneDeleteResources.Factory standaloneDeleteResourcesFactory;
	private final CrtShutdownRef.Counter crtShutdownRefs;

	/** Creates the ServiceLoader-compatible AWS S3 driver factory. */
	public S3AwsStorageDriverFactory() {
		this(S3AwsStandaloneDeleteResources::create);
	}

	S3AwsStorageDriverFactory(
					final S3AwsStandaloneDeleteResources.Factory standaloneDeleteResourcesFactory) {
		this(standaloneDeleteResourcesFactory, CrtShutdownRef.CRT_COUNTER);
	}

	S3AwsStorageDriverFactory(
					final S3AwsStandaloneDeleteResources.Factory standaloneDeleteResourcesFactory,
					final CrtShutdownRef.Counter crtShutdownRefs) {
		this.standaloneDeleteResourcesFactory = Objects.requireNonNull(
						standaloneDeleteResourcesFactory);
		this.crtShutdownRefs = Objects.requireNonNull(crtShutdownRefs);
	}

	@Override
	public String id() {
		return NAME;
	}

	@Override
	public S3AwsStorageDriver<I, O> create(
					final String stepId,
					final DataInput dataInput,
					final Config storageConfig,
					final boolean verifyFlag,
					final int batchSize)
					throws IllegalConfigurationException, InterruptedException {

		return createInternal(stepId, dataInput, storageConfig, verifyFlag, batchSize);
	}

	private S3AwsStorageDriver<I, O> createInternal(
					final String stepId,
					final DataInput dataInput,
					final Config storageConfig,
					final boolean verifyFlag,
					final int batchSize)
					throws IllegalConfigurationException, InterruptedException {

		final var creds = credentials(storageConfig);

		// Note: bucket resolution is handled by the driver constructor,
		// not by the factory — the driver reads it from config directly.

		// ---------------------------
		// Endpoint — mirror the netty driver's config resolution:
		//   storage.net.node.addrs  (list of hostnames or host:port)
		//   storage.net.node.port   (shared port when addrs are bare hostnames)
		//   storage.net.ssl.enabled (scheme selection)
		// ---------------------------
		final String endpoint = resolveEndpoint(storageConfig);
		final String region = effectiveRegion(storageConfig, endpoint);

		final boolean pathStyle = PATH_STYLE;

		// ---------------------------
		// CRT Configuration
		// ---------------------------
		boolean optimizeForSmallObjects = true;
		try {
			optimizeForSmallObjects = storageConfig.configVal("crt").boolVal("optimizeForSmallObjects");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.optimizeForSmallObjects from config, using default: {}", optimizeForSmallObjects);
		}

		double targetThroughputInGbps;
		int maxConcurrency;

		if (optimizeForSmallObjects) {
			targetThroughputInGbps = 10.0;
			maxConcurrency = 512;
		} else {
			targetThroughputInGbps = 20.0;
			maxConcurrency = 256;
		}

		// Allow config override
		try {
			targetThroughputInGbps = storageConfig.configVal("crt").doubleVal("targetThroughputGbps");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.targetThroughputGbps from config, using default: {}", targetThroughputInGbps);
		}

		final long minimumPartSizeInBytes = crtMinimumPartSizeBytes(storageConfig, optimizeForSmallObjects);

		try {
			maxConcurrency = storageConfig.configVal("crt").intVal("maxConcurrency");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.maxConcurrency from config, using default: {}", maxConcurrency);
		}

		long partSizeBytes = 8 * 1024 * 1024L;  // 8MB default part size
		try {
			partSizeBytes = storageConfig.configVal("crt").longVal("partSizeBytes");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.partSizeBytes from config, using default: {}", partSizeBytes);
		}

		long smallObjectThresholdBytes = 100 * 1024L;
		try {
			smallObjectThresholdBytes = storageConfig.configVal("crt").longVal("smallObjectThresholdBytes");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.smallObjectThresholdBytes from config, using default: {}", smallObjectThresholdBytes);
		}

		// Connection and stall bounds, applied to every client below. Both keys ship with defaults,
		// so a value that cannot be used is a configuration error.
		final S3AwsClientTimeouts timeouts = S3AwsClientTimeouts.from(storageConfig);

		// ---------------------------
		// Build AWS S3 Async Client with CRT
		// ---------------------------
		var crtBuilder = S3AsyncClient.crtBuilder()
						.credentialsProvider(StaticCredentialsProvider.create(creds))
						.region(Region.of(region))
						.endpointOverride(URI.create(endpoint))
						.forcePathStyle(pathStyle)
						.targetThroughputInGbps(targetThroughputInGbps)
						.minimumPartSizeInBytes(minimumPartSizeInBytes)
						.maxConcurrency(maxConcurrency)
						.httpConfiguration(timeouts.crtHttpConfiguration());

		// Note: partSizeBytes is used for driver-level multipart decisions
		// The CRT manages part size internally based on minimumPartSizeInBytes

		final var constructionResources = new ConstructionResources();
		try {
			// Held until the driver has closed its clients, so that a JVM shutdown does not stop the
			// CRT serving their requests; released after the clients if the driver is not built.
			final CrtShutdownRef crtShutdownRef = CrtShutdownRef.acquire(crtShutdownRefs);
			constructionResources.own(crtShutdownRef::release);
			final S3AsyncClient s3AsyncClient = constructionResources.own(crtBuilder.build());
			final String exactClientRegion = region;
			final int exactClientMaxConcurrency = maxConcurrency;
			final var standaloneDeleteConfiguration = new S3AwsStandaloneDeleteResources.Configuration(
							StaticCredentialsProvider.create(creds),
							Region.of(region),
							URI.create(endpoint),
							pathStyle,
							maxConcurrency,
							timeouts);
			final S3AwsStorageDriver<I, O> driver = new S3AwsStorageDriver<>(
							stepId,
							dataInput,
							storageConfig,
							verifyFlag,
							batchSize,
							s3AsyncClient,
							() -> {
								// The CRT S3 transfer client may synthesize conditional multipart GETs
								// from a current-object HEAD. Build the ordinary protocol client only
								// when an exact version ID is first requested.
								return S3AsyncClient.builder()
												.credentialsProvider(StaticCredentialsProvider.create(creds))
												.region(Region.of(exactClientRegion))
												.endpointOverride(URI.create(endpoint))
												.forcePathStyle(pathStyle)
												.httpClientBuilder(timeouts.applyTo(AwsCrtAsyncHttpClient.builder()
																.maxConcurrency(exactClientMaxConcurrency)))
												.build();
							},
							() -> standaloneDeleteResourcesFactory.create(
											standaloneDeleteConfiguration),
							smallObjectThresholdBytes,
							partSizeBytes,
							crtShutdownRef);
			constructionResources.release();
			return driver;
		} catch (final RuntimeException | Error failure) {
			constructionResources.closeOnFailure(failure);
			throw failure;
		}
	}

	/**
	 * The object size above which the CRT client splits a PUT into a multipart upload of its own:
	 * {@code storage.crt.minimumPartSizeBytes}, else 8 MiB when {@code storage.crt.optimizeForSmallObjects}
	 * is set (its default) and 16 MiB when it is not.
	 */
	static long crtMinimumPartSizeBytes(final Config storageConfig) {
		boolean optimizeForSmallObjects = true;
		try {
			optimizeForSmallObjects = storageConfig.configVal("crt").boolVal("optimizeForSmallObjects");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.optimizeForSmallObjects from config, using default: {}", optimizeForSmallObjects);
		}
		return crtMinimumPartSizeBytes(storageConfig, optimizeForSmallObjects);
	}

	private static long crtMinimumPartSizeBytes(final Config storageConfig, final boolean optimizeForSmallObjects) {
		long minimumPartSizeInBytes = optimizeForSmallObjects ? 8 * 1024 * 1024L : 16 * 1024 * 1024L;
		try {
			minimumPartSizeInBytes = storageConfig.configVal("crt").longVal("minimumPartSizeBytes");
		} catch (Exception e) {
			LOG.debug("Could not read storage.crt.minimumPartSizeBytes from config, using default: {}", minimumPartSizeInBytes);
		}
		return minimumPartSizeInBytes;
	}

	/**
	 * Opens the controller's target-bucket control client: an ordinary SDK client with the
	 * driver's endpoint, path-style addressing, credentials, region and connection bounds.
	 */
	@Override
	public TargetBucketControl openTargetBucketControl(final String stepId, final Config storageConfig)
					throws IllegalConfigurationException {
		final var creds = credentials(storageConfig);
		final String endpoint = resolveEndpoint(storageConfig);
		final String region = effectiveRegion(storageConfig, endpoint);
		final S3AwsClientTimeouts timeouts = S3AwsClientTimeouts.from(storageConfig);
		final S3AsyncClient client = S3AsyncClient.builder()
						.credentialsProvider(StaticCredentialsProvider.create(creds))
						.region(Region.of(region))
						.endpointOverride(URI.create(endpoint))
						.forcePathStyle(PATH_STYLE)
						.httpClientBuilder(timeouts.applyTo(AwsCrtAsyncHttpClient.builder().maxConcurrency(1)))
						.build();
		return new S3AwsTargetBucketControl(client, region, endpoint, timeouts.requestTimeout());
	}

	/**
	 * Reads the static credentials. Confuse splits "auth-uid" into the path auth→uid, which matches
	 * the standard storage.auth.uid config path.
	 */
	static AwsBasicCredentials credentials(final Config storageConfig) throws IllegalConfigurationException {
		final String accessKey;
		final String secretKey;
		try {
			accessKey = storageConfig.stringVal("auth-uid");
		} catch (Exception e) {
			throw IllegalConfigurationException.publicFailure(
							"Missing required config: storage.auth.uid (access key)");
		}
		try {
			secretKey = storageConfig.stringVal("auth-secret");
		} catch (Exception e) {
			throw IllegalConfigurationException.publicFailure(
							"Missing required config: storage.auth.secret (secret key)");
		}
		return AwsBasicCredentials.create(accessKey, secretKey);
	}

	/**
	 * Returns the signing region: {@code storage.region}, else the region a standard AWS endpoint
	 * names, else us-east-1, the same order as the other S3 drivers.
	 */
	static String effectiveRegion(final Config storageConfig, final String endpoint) {
		String configured;
		try {
			configured = storageConfig.stringVal("region");
		} catch (Exception e) {
			configured = null;
		}
		return AwsS3Region.effective(configured, endpoint, S3AwsStorageDriverFactory::warnRegionConflictOnce);
	}

	private static void warnRegionConflictOnce(final String warning) {
		if (REGION_CONFLICT_WARNINGS.add(warning)) {
			LOG.warn(warning);
		}
	}

	/** Reverse-order cleanup transaction for clients created before driver ownership transfers. */
	static final class ConstructionResources {
		private final LinkedList<AutoCloseable> resources = new LinkedList<>();

		<T extends AutoCloseable> T own(final T resource) {
			if (resource != null) {
				resources.push(resource);
			}
			return resource;
		}

		void release() {
			resources.clear();
		}

		void closeOnFailure(final Throwable constructionFailure) {
			resources.forEach(resource -> {
				try {
					resource.close();
				} catch (final Exception | Error closeFailure) {
					constructionFailure.addSuppressed(closeFailure);
				}
			});
			resources.clear();
		}
	}

	/**
	 * Resolve the S3 endpoint URL from storage config, mirroring the netty
	 * driver's config paths: storage.net.node.addrs, storage.net.node.port,
	 * and storage.net.ssl.enabled.
	 *
	 * @return fully-qualified endpoint URL (e.g. "http://10.0.0.1:8333")
	 * @throws IllegalConfigurationException if no endpoint can be resolved
	 */
	static String resolveEndpoint(final Config storageConfig)
					throws IllegalConfigurationException {
		String endpoint = null;
		boolean sslEnabled = false;

		try {
			final Config netConfig = storageConfig.configVal("net");
			final Config nodeConfig = netConfig.configVal("node");
			final List<String> addrs = nodeConfig.listVal("addrs");

			int port = 0;
			try {
				port = nodeConfig.intVal("port");
			} catch (Exception e) {
				LOG.debug("Could not read storage.net.node.port from config", e);
			}

			try {
				sslEnabled = netConfig.configVal("ssl").boolVal("enabled");
			} catch (Exception e) {
				LOG.debug("Could not read storage.net.ssl.enabled from config", e);
			}

			if (addrs != null && !addrs.isEmpty()) {
				final String addr = addrs.get(0);
				final String scheme = sslEnabled ? "https" : "http";

				if (addr.startsWith("http://") || addr.startsWith("https://")) {
					endpoint = addr;
				} else if (!addr.contains(":") && port > 0) {
					endpoint = scheme + "://" + addr + ":" + port;
				} else {
					endpoint = scheme + "://" + addr;
				}
			}
		} catch (Exception e) {
			LOG.debug("Could not resolve endpoint from storage.net config", e);
		}

		if (endpoint == null) {
			throw IllegalConfigurationException.publicFailure(
							"Missing required config: storage.net.node.addrs " +
											"(S3 endpoint address)");
		}
		return endpoint;
	}

	@Override
	public SchemaProvider schemaProvider() {
		return new YamlSchemaProviderBase() {
			@Override
			protected InputStream schemaInputStream() {
				return getClass().getResourceAsStream(
								"/config-schema-storage-s3-aws.yaml");
			}

			@Override
			public String id() {
				return Constants.APP_NAME;
			}
		};
	}

	@Override
	protected String defaultsFileName() {
		return DEFAULTS_FILE_NAME;
	}

	@Override
	protected List<String> resourceFilesToInstall() {
		return List.of("config/" + DEFAULTS_FILE_NAME);
	}
}

package constants

// Environment variable keys used by spt
const (
	EnvSptImage        = "SPT_IMAGE"
	EnvSptGitHubToken  = "SPT_GITHUB_TOKEN" // #nosec G101 -- env var name only
	EnvHosts           = "HOSTS"
	EnvS3Endpoint      = "S3_ENDPOINT"
	EnvS3Endpoints     = "S3_ENDPOINTS"
	EnvThreads         = "THREADS"
	EnvInterfaces      = "SPT_INTERFACES"
	EnvHostInterfaces  = "SPT_HOST_INTERFACES"
	EnvS3AccessKey     = "S3_ACCESS_KEY" // #nosec G101 -- env var names only
	EnvS3SecretKey     = "S3_SECRET_KEY" // #nosec G101 -- env var names only
	EnvS3Bucket        = "S3_BUCKET"
	EnvS3Buckets       = "S3_BUCKETS" // comma-separated target bucket names, as --buckets
	EnvS3AuthVersion   = "S3_AUTH_VERSION"
	EnvS3Region        = "S3_REGION"
	EnvSkipImagePull   = "SPT_SKIP_IMAGE_PULL"
	EnvSptJavaOpts     = "SPT_JAVA_OPTS"
	EnvSptLogDir       = "SPT_LOG_DIR"
	EnvRdmaEnabled     = "SPT_RDMA"
	EnvS3Driver        = "SPT_S3_DRIVER"
	EnvServiceThreads  = "SPT_SERVICE_THREADS"
	EnvEngineOverrides = "SPT_ENGINE_OVERRIDES"

	// Multipart upload configuration
	EnvPartSize = "SPT_PART_SIZE"

	// Checksum configuration
	EnvChecksum                 = "SPT_CHECKSUM"
	EnvIntegrityMaxConsoleFails = "SPT_INTEGRITY_MAX_CONSOLE_FAILURES"
	EnvIntegrityRuntimeIdentity = "SPT_INTEGRITY_RUNTIME_IDENTITY_TIER"
	EnvDeferVerification        = "SPT_DEFER_VERIFICATION"

	// Object data shaping configuration
	EnvObjectDataCompressibility = "SPT_OBJECT_DATA_COMPRESSIBILITY"
	EnvObjectDataDedupable       = "SPT_OBJECT_DATA_DEDUPABLE"
	EnvObjectDataDedupeRatio     = "SPT_OBJECT_DATA_DEDUPE_RATIO"
	EnvObjectDataDedupeUnit      = "SPT_OBJECT_DATA_DEDUPE_UNIT"
	EnvObjectDataDedupeSalt      = "SPT_OBJECT_DATA_DEDUPE_SALT"

	// RDMA configuration environment variables
	EnvRdmaLocalIP   = "RDMA_LOCAL_IP"
	EnvRdmaThreshold = "RDMA_THRESHOLD_BYTES"
	EnvRdmaFallback  = "RDMA_FALLBACK_ENABLED"
	EnvRdmaDevice    = "RDMA_DEVICE"
	EnvRdmaLogLevel  = "RDMA_LOG_LEVEL"
	EnvRdmaTimeout   = "RDMA_TIMEOUT_MS"
	// EnvRdmaAllowMissingBytesHeader enables the legacy acceptance of RDMA GET successes without
	// an x-amz-rdma-bytes-transferred header.
	EnvRdmaAllowMissingBytesHeader = "RDMA_ALLOW_MISSING_BYTES_HEADER"
	// EnvRdmaBufferPool controls reuse of registered RDMA buffers across operations.
	EnvRdmaBufferPool = "RDMA_BUFFER_POOL"
	// EnvRdmaCopyThreads sets how many threads copy one RDMA PUT payload into its buffer.
	EnvRdmaCopyThreads = "RDMA_COPY_THREADS"
	// EnvRdmaPoolShortfall sets what a short RDMA pool does with a NIC set: fail or warn.
	EnvRdmaPoolShortfall = "RDMA_POOL_SHORTFALL"
)

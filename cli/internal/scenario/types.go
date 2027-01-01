package scenario

import "github.com/dell/storage-performance-tool/cli/internal/nicplan"

import "time"

// Params holds all parameters needed to generate a Spt scenario.
type Params struct {
	WorkloadType string
	Endpoint     string
	Endpoints    []string
	Region       string // Optional AWS region; empty lets the engine infer it from an AWS endpoint, else us-east-1.

	// TargetBucketProvisionDisabled forbids creating a missing target bucket
	// (--provision-target-bucket=false); target buckets are still checked.
	TargetBucketProvisionDisabled bool
	// BucketMetricsDisabled turns off per-bucket counts and timings (--bucket-metrics=false).
	BucketMetricsDisabled bool

	// EndpointSelection is the opt-in per-request endpoint selection; the zero value keeps the default.
	EndpointSelection EndpointSelection
	AccessKey         string
	SecretKey         string
	Bucket            string
	Prefix            string
	Threads           int
	ObjectSize        string
	PartSize          string // Multipart upload part size (e.g. "64MB"); empty = single PUT
	MpuObjects        int    // Max multipart uploads in flight, or split reads being started (0 = derived from --threads)
	MpuParts          int    // Max concurrent parts or ranges in flight per multipart upload or split read (0 = derived from --threads)
	ObjectCount       int
	Duration          string
	AuthVersion       int
	Cleanup           bool // Automatically delete created objects after test
	KeepScenario      bool // Keep the scenario file after test completes
	// Engine tuning
	ServiceThreads  int      // VT carrier thread parallelism (0 = JVM default)
	EngineOverrides []string // Advanced engine defaults overrides as YAML path=value entries
	PrefixShards    int      // Optional count of fixed-width object-key prefix directories (0 = disabled)
	BucketCount     int      // storage.targetBucket.count when greater than 1; 0 or 1 targets the bucket alone
	RMIRegistryPort int      // Engine RMI registry port for the run (0 = engine default 1099)

	// BucketNames is storage.targetBucket.names when two or more buckets are listed; Bucket is then the
	// first name, which item.output.path carries as a placeholder. A one-name list is Bucket alone.
	BucketNames []string `json:",omitempty"`

	// Multi-endpoint controls
	SliceEndpoints bool // Partition endpoint list across nodes in distributed runs

	// Interfaces is the run's NIC set (--interfaces): auto, or interface names, IPv4 addresses or
	// RDMA devices. Empty writes no storage.net.interfaces, so the shipped empty default applies.
	Interfaces []string
	// HostInterfaces are the --host-interfaces values. They reach the engine as the Entry Node's
	// arguments, built from the workers that started (NodeInterfacesArgs), so the defaults never
	// hold them, and run metadata stores them under its own field.
	HostInterfaces []nicplan.HostInterfaces `json:"-"`

	// Read workload
	RangeSize             string // Empty disables partial reads.
	RangeOffset           string // Empty selects random offsets; explicit "0" selects fixed zero.
	RangeAlign            string // Empty or zero means byte alignment.
	SeedCount             int    // Number of seed objects; zero resolves to the public seed default.
	ItemsFile             string // Path to a local items.csv for read workload (skips seed phase)
	ReadShuffle           bool   // Enable batch-local item shuffling for the read phase
	ReadShuffleBatchSize  int    // Read-phase batch size override used when ReadShuffle is enabled
	ReadRandomObjects     bool   // Pick each read's object at random, with replacement, from the item list
	ReadPhasePauseSeconds int    // Seconds to settle between read scenario phases

	// Standalone DELETE workload.
	DeleteBatchSize        int
	DeleteExisting         bool
	AllowEmptyPrefix       bool
	SelectionSourceCount   int
	SelectionUniqueCount   int
	SelectionSelectedCount int
	SelectionSHA256        string
	SelectionOrder         string
	// DeleteSavedItems is set when --items-file was read as a saved items file; nil for a
	// canonical manifest.
	DeleteSavedItems        *SavedItemsSource
	FailureBudgetMode       string
	MaxFailedObjects        int64
	MaxFailurePercent       float64
	FailureBudgetGrace      time.Duration
	ValidateDeleteInventory bool
	VerifyDelete            bool
	VerifyDeleteExplicit    bool
	VerificationTimeout     time.Duration

	// External item files bind-mounted into the engine container.
	ItemFileMounts  []FileMount
	ItemStagingDirs []string

	// Write workload
	SaveItems bool // Save items.csv to the step log directory for later retrieval

	// RDMA acceleration
	S3Driver           string // Storage driver selection: "default"/"netty" → s3, "aws" → s3-aws, "rdma" → s3-rdma
	RdmaLocalIP        string // Local RDMA interface IP (required for RDMA)
	RdmaThresholdBytes int64  // Min object size for RDMA (default: 1048576)
	RdmaFallback       bool   // Fall back to HTTP if RDMA init fails (default: false)
	RdmaDevice         string // RDMA device name (default: "auto")
	RdmaLogLevel       string // Native RDMA log level (default: "WARN")
	RdmaTimeoutMs      int64  // RDMA operation timeout (default: 30000)
	// RdmaAllowMissingBytesHeader accepts RDMA GET successes without x-amz-rdma-bytes-transferred
	// and counts the requested size (legacy servers; default: false).
	RdmaAllowMissingBytesHeader bool
	// RdmaDisableBufferPool registers a buffer per operation instead of reusing registered
	// buffers (default: false, so the pool is used).
	RdmaDisableBufferPool bool
	// RdmaCopyThreads is the number of threads copying one PUT payload into its buffer, the
	// dispatcher included (default: 1; 0 leaves the engine default). With a NIC set it counts per NIC.
	RdmaCopyThreads int
	// RdmaPoolShortfall is storage.rdma.poolShortfall, fail or warn; empty leaves the engine default.
	RdmaPoolShortfall string

	// Checksum validation
	Checksum string // Checksum algorithm: crc32, crc32c, sha1, sha256, crc64-nvme (empty = disabled)

	ObjectDataCompressibility float64 // Object data compressibility percentage [0..100]
	ObjectDataDedupable       bool    // True keeps repeating ring-buffer data dedupe-friendly; false enables anti-dedupe stamping
	// ObjectDataDedupeRatio is the target dedupe ratio N (N:1); 0 is off and omitted from artifacts.
	ObjectDataDedupeRatio float64 `json:",omitempty"`
	// ObjectDataDedupeUnit is the dedupe block unit in space-free IEC form (128KiB); empty when off.
	ObjectDataDedupeUnit string `json:",omitempty"`
	// ObjectDataDedupeSalt is the run salt as "0x%016x"; empty when off.
	ObjectDataDedupeSalt string `json:",omitempty"`
	// ObjectDataDedupeEffective is the dedupe shape the engine receives when an engine override
	// changed the one above; nil when none did.
	ObjectDataDedupeEffective *DedupeShape `json:",omitempty"`

	// Stable timestamp for step IDs.  When set, all Generate*Scenario
	// functions use this value instead of calling time.Now(), ensuring that
	// repeated generation from the same Params produces identical step IDs.
	BaseTimestamp string
	Label         string // Output directory and step-ID prefix; empty defaults to mt.
	RunID         int64  // Positive public-run identity shared by generated steps, defaults, and staged input markers

	// TUI layout
	MinimalTUI                  bool
	AllowEmptySelection         bool
	DeferVerification           bool
	Versions                    string // read-verify discovery policy: current or all
	IntegrityMaxConsoleFailures int    // Start TUI with graphs and messages panels collapsed

	// S3 Tables workload
	Tables TablesParams

	// Mixed workload distribution (integer percentages, must sum to 100)
	GetDistrib    int // Percentage of GET (read) operations (default: 45)
	PutDistrib    int // Percentage of PUT (create) operations (default: 15)
	DeleteDistrib int // Percentage of DELETE operations (default: 10)
	StatDistrib   int // Percentage of STAT (HEAD) operations (default: 30)

	// External item files for mixed workload (optional)
	ReadItemsFile   string // Pre-created items for the READ+STAT pool (skips seed phase)
	DeleteItemsFile string // Pre-created items to pre-populate DELETE queue (relaxes delete<=put constraint)
}

// TablesParams holds parameters specific to the S3 Tables workload.
type TablesParams struct {
	TestVector          string // tps | compaction | catalog
	TableBucket         string // table bucket name
	Namespace           string // namespace within the bucket
	TableName           string // target table name
	ConcurrentWriters   int    // concurrent Iceberg commit threads
	CommitFreqMs        int    // target ms between commits per writer
	TargetFileSizeBytes int64  // target Parquet file size in bytes
	IngestFileSizeBytes int64  // small file size for compaction seed in bytes
	TotalIngestBytes    int64  // total data volume for compaction seed in bytes
	NamespaceCount      int    // namespaces to seed for catalog test
	TablesPerNs         int    // tables per namespace for catalog test
	ReadConcurrency     int    // concurrent catalog readers
	CompactionTimeoutMs int64  // max wait for compaction in milliseconds
	NoProvision         bool   // skip provision phase (reuse existing resources)
}

// ScenarioParams is a temporary alias for Params kept for backward
// compatibility while the codebase migrates away from the stuttered name.
// TODO: remove alias after dependent code is updated.
//
//nolint:revive // compatibility alias retained during migration away from stuttered name
type ScenarioParams = Params

// IsIntegrityWorkload reports whether params require the persisted-data integrity engine contract.
func IsIntegrityWorkload(params Params) bool {
	return params.WorkloadType == WorkloadTypeWriteVerify || params.WorkloadType == WorkloadTypeReadVerify
}

// resolveStorageDriverType maps the user-facing S3Driver value to the engine
// storage-driver-type string. An empty value (or "default"/"netty") resolves
// to the standard Netty-based "s3" driver.
func resolveStorageDriverType(s3Driver string) string {
	switch s3Driver {
	case S3DriverAws:
		return storageDriverTypeS3Aws
	case S3DriverRdma:
		return storageDriverTypeS3Rdma
	case S3DriverDefault, S3DriverNetty, "":
		return storageDriverTypeS3
	default:
		return storageDriverTypeS3
	}
}

// BucketSetSize returns the number of buckets in the target bucket set: the listed names, the
// generated count, or 1.
func (p Params) BucketSetSize() int {
	if len(p.BucketNames) > 0 {
		return len(p.BucketNames)
	}
	if p.BucketCount > 1 {
		return p.BucketCount
	}
	return 1
}

// SavedItemsSource describes a DELETE --items-file read as the items file an S3 write saved: the
// rows converted to current-key records, the first few distinct buckets in file order, the number
// of distinct buckets, and whether there were more than the CLI counts.
type SavedItemsSource struct {
	Rows        int
	Buckets     []string
	BucketCount int
	MoreBuckets bool
}

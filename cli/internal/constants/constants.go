/*
Copyright © 2025 Dell Technologies
*/
//revive:disable:package-comments
// Package constants defines shared constants used across the application.
package constants

// Docker command constants
const (
	DockerCommand       = "docker"
	DockerCmdPull       = "pull"
	DockerCmdRun        = "run"
	DockerCmdExec       = "exec"
	DockerCmdPS         = "ps"
	DockerCmdRM         = "rm"
	DockerCmdLogs       = "logs"
	DockerCmdImages     = "images"
	DockerCmdImage      = "image"
	DockerCmdInspect    = "inspect"
	DockerCmdVersion    = "version"
	DockerImageIDPrefix = "sha256:"
	DockerCmdStop       = "stop"
)

// Docker CLI flag constants
const (
	DockerFlagDetached   = "-d"
	DockerFlagName       = "--name"
	DockerFlagEnv        = "-e"
	DockerFlagNetwork    = "--network"
	DockerFlagPort       = "-p"
	DockerFlagForce      = "-f"
	DockerFlagQuiet      = "-q"
	DockerFlagFilter     = "--filter"
	DockerFlagFormat     = "--format"
	DockerFlagAll        = "-a"
	DockerFlagNoTrunc    = "--no-trunc"
	DockerFlagTimestamps = "--timestamps"
	DockerFlagSince      = "--since"
	DockerFlagFollow     = "--follow"
	DockerFlagTail       = "--tail"
	DockerFlagRemove     = "--rm"
	DockerFlagReadOnly   = "--read-only"
	DockerFlagEntrypoint = "--entrypoint"
)

// SSH connection constants
const (
	SSHCommand        = "ssh"
	SCPCommand        = "scp"
	SSHConnectTimeout = "ConnectTimeout=10"
	SSHBatchMode      = "BatchMode=yes"
	// Every SSH session SPT opens carries these keepalives, so a quiet or stalled
	// session detects a dead peer about 60 s after its last reply instead of hanging.
	SSHServerAliveInterval = "ServerAliveInterval=15"
	SSHServerAliveCountMax = "ServerAliveCountMax=3"
	// Streams need stderr kept separate and stdin kept open whatever the client
	// config says: -T refuses a pty, and StdinNull=no (OpenSSH 8.7+) keeps stdin.
	SSHFlagNoTTY   = "-T"
	SSHStdinNullNo = "StdinNull=no"
)

// Docker format string constants
const (
	DockerVersionFormat   = "{{.Server.Version}}"
	DockerContainerFormat = "{{.ID}}|{{.Names}}|{{.Image}}|{{.Status}}|{{.Ports}}"
	DockerIPAddressFormat = "{{range.NetworkSettings.Networks}}{{.IPAddress}}{{end}}"
	DockerConflictFormat  = "{{.ID}}\\\\t{{.Names}}\\\\t{{.Image}}\\\\t{{.State}}\\\\t{{.Ports}}\\\\t{{.CreatedAt}}"
	// DockerVerifyCleanupFormat lists a verify container's ID and creation time. Like the formats
	// above it has no spaces or shell metacharacters, so it reaches docker as one word both locally
	// and through SSH's remote shell; "@" separates the fields because CreatedAt holds spaces. It
	// prints no label text: a label value can hold a newline, and a listing that printed it could be
	// made to show a row for any container.
	DockerVerifyCleanupFormat = "{{.ID}}@{{.CreatedAt}}"
	// DockerContainerStateFormat has no space, comma or pipe, so it passes unchanged through
	// the remote shell an SSH command runs in.
	DockerContainerStateFormat = "{{.State.Status}}:{{.State.ExitCode}}:{{.State.OOMKilled}}"
)

// Port number constants
const (
	DefaultRMIRegistryPort = 1099
	DefaultSptAPIPort      = 9999
)

// Timeout constants (in seconds)
const (
	SSHConnectTimeoutSecs     = 10
	DockerDaemonTimeoutSecs   = 10
	ContainerStartTimeoutSecs = 30
	PortCheckTimeoutSecs      = 2
	HTTPRequestTimeoutSecs    = 5
	ContainerReadyPollSecs    = 1
	NicPlanTimeoutSecs        = 60
)

// Container configuration constants
const (
	DefaultProtocol          = "tcp"
	ContainerIDDisplayLength = 12
	JavaOptsEnvVar           = "JAVA_OPTS"
	JavaToolOptionsEnvVar    = "JAVA_TOOL_OPTIONS"
	JavaRMIHostnamePrefix    = "-Djava.rmi.server.hostname="
	ManagedContainerLogRoot  = "/tmp/spt-node-home"
	SptNodeCommand           = "--run-node"
	// SptNicPlanCommand prints the host's NIC inventory and plan as spt.nic-plan JSON (SPT 5.17 and later images).
	SptNicPlanCommand = "/opt/spt/spt-nic-plan"
	// EngineNodePortArgPrefix sets the engine's RMI registry port (load.step.node.port).
	EngineNodePortArgPrefix = "--load-step-node-port="
	// EngineRunPortArgPrefix sets the engine's REST API port (run.port).
	EngineRunPortArgPrefix = "--run-port="

	DockerLabelManaged = "spt.managed"
	DockerLabelRole    = "spt.role"
	DockerLabelHost    = "spt.host"
	DockerLabelRunID   = "spt.run.id"

	// DockerLabelVerify marks every container spt verify starts; DockerLabelVerifyHost names the
	// host it verifies; DockerLabelVerifyRun carries the id of the spt verify invocation that
	// started it, so a verify never removes another invocation's container.
	DockerLabelVerify     = "spt.verify"
	DockerLabelVerifyHost = "spt.verify.host"
	DockerLabelVerifyRun  = "spt.verify.run"

	DockerRoleEntry  = "entry"
	DockerRoleWorker = "worker"
	DockerRoleVerify = "verify"
	DockerRoleNode   = "node"
)

// Docker image references
const (
	// DefaultSptImage is the official GHCR image for SPT
	DefaultSptImage = "ghcr.io/dell/storage-performance-tool"
)

// RDMA container configuration
const (
	// RdmaDevicePath is the host device directory passed to --device for RDMA access
	RdmaDevicePath = "/dev/infiniband/"
	// RdmaCapIpcLock is the Linux capability required for ibv_reg_mr memory pinning
	RdmaCapIpcLock = "IPC_LOCK"
	// RdmaUlimitMemlock removes the locked-memory limit so RDMA buffers can be pinned
	RdmaUlimitMemlock = "memlock=-1:-1"
)

// REST API endpoint constants
const (
	SptMetricsEndpoint      = "/metrics/json"
	SptFleetMetricsEndpoint = "/metrics/fleet/json"
	SptConfigSchemaEndpoint = "/config/schema"
)

// Engine log artifact constants
const (
	// EngineLogArtifactPageSize mirrors LogServlet.LOG_PAGE_SIZE_LIMIT.
	EngineLogArtifactPageSize      = 1024 * 1024
	EnginePlainLogArtifactMaxBytes = EngineLogArtifactPageSize - 1
)

// Binary byte-unit constants.
const (
	BytesPerKiB int64 = 1024
	BytesPerMiB       = BytesPerKiB * 1024
	BytesPerGiB       = BytesPerMiB * 1024
	BytesPerTiB       = BytesPerGiB * 1024
	BytesPerPiB       = BytesPerTiB * 1024
	BytesPerEiB       = BytesPerPiB * 1024

	UnitByte         = "B"
	UnitKiB          = "KiB"
	UnitMiB          = "MiB"
	UnitGiB          = "GiB"
	UnitTiB          = "TiB"
	UnitPiB          = "PiB"
	UnitEiB          = "EiB"
	UnitMiBPerSecond = "MiB/s"
)

// Read shuffle tuning constants
const (
	// ReadShuffleDefaultBatchSize is the implicit read-phase batch size when --shuffle is enabled without an explicit override.
	ReadShuffleDefaultBatchSize = 512000
	// ReadShuffleMaxBatchSize bounds --shuffle-batch-size to avoid pathological engine buffer growth.
	ReadShuffleMaxBatchSize = 1000000
)

// Read-ahead bound of a --random-objects read step: its load.batch.size and its
// storage.driver.limit.queue.input, per engine. The random input never ends, so without them the
// engine builds reads until its 1,000,000-operation driver queue is full. While the queue is full
// the generator's back-off parks for up to 1 ms, so the driver can idle only when one engine
// completes more reads in 1 ms than the queue holds: over 1,024,000 reads/s at the minimum, however
// fast the storage answers.
const (
	RandomObjectsReadAheadPerThread = 16
	RandomObjectsReadAheadMin       = 1024
	// RandomObjectsReadAheadMax is the engine's default load.batch.size.
	RandomObjectsReadAheadMax = 32768
)

// Progress indicator constants
const (
	ProgressSpinner = "⏳"
	ProgressSuccess = "✅"
	ProgressFailure = "❌"
)

// Parsing separator constants
const (
	DockerOutputSeparator       = "|"
	ContainerNameDotReplacement = "-"
)

// Netstat command constants
const (
	// Prefer ss (modern) with process info; fallback to netstat with PIDs. printf twice for port.
	PortCheckCommand = "command -v ss >/dev/null 2>&1 && ss -ltnp | grep ':%d ' || netstat -lnp | grep ':%d '"
	// Snapshot all listeners once; used to parse locally instead of grepping per port
	PortSnapshotCommand = "command -v ss >/dev/null 2>&1 && ss -ltnp || netstat -lnp"
)

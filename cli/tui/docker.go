/*
Copyright © 2025 Dell Technologies
*/

package tui

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/docker/command"
	"github.com/dell/storage-performance-tool/cli/internal/hostparse"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/secretmask"
	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
	"github.com/docker/go-connections/nat"
	units "github.com/docker/go-units"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	dockerBindAllInterfaces    = "0.0.0.0"
	dockerCgroupPermissionsRWM = "rwm"
	dockerLabelTrue            = "true"
	dockerMemlockUlimitName    = "memlock"
	dockerNodeModeArg          = "--run-node=true"
	nodeErrorLogCopyTimeout    = 5 * time.Second
	nodeErrorLogMaxFileBytes   = 1 << 20 // 1 MiB cap per errors.log read
	// inContainerDiagnosticsDirMode is drwxrwxrwt, as for /tmp.
	inContainerDiagnosticsDirMode = 0o1777
	itemFileCreateMode            = 0o600
	itemFileMountMode             = 0o444
	itemFileStagingDirPattern     = "spt-items-*"
)

// DockerManager handles Docker operations for the TUI
// dockerClient defines the subset of the Docker SDK we use, enabling tests to mock behavior.
type dockerClient interface {
	ImageInspect(ctx context.Context, imageID string, inspectOpts ...client.ImageInspectOption) (image.InspectResponse, error)
	ImagePull(ctx context.Context, ref string, options image.PullOptions) (io.ReadCloser, error)
	ContainerLogs(ctx context.Context, container string, options container.LogsOptions) (io.ReadCloser, error)
	CopyFromContainer(ctx context.Context, containerID, srcPath string) (io.ReadCloser, container.PathStat, error)
	CopyToContainer(ctx context.Context, containerID, dstPath string, content io.Reader, options container.CopyToContainerOptions) error
	ContainerInspect(ctx context.Context, containerID string) (container.InspectResponse, error)
	ContainerCreate(ctx context.Context, config *container.Config, hostConfig *container.HostConfig, networkingConfig *network.NetworkingConfig, platform *ocispec.Platform, containerName string) (container.CreateResponse, error)
	ContainerStart(ctx context.Context, containerID string, options container.StartOptions) error
	ContainerStop(ctx context.Context, containerID string, options container.StopOptions) error
	ContainerRemove(ctx context.Context, containerID string, options container.RemoveOptions) error
	ServerVersion(ctx context.Context) (types.Version, error)
	Close() error
}

// DockerManager provides Docker operations for the TUI. It wraps a minimal
// dockerClient interface for easier testing and can delegate to a
// RemoteDockerManager when managing remote hosts.
type DockerManager struct {
	client              dockerClient
	containerID         string
	ctx                 context.Context
	cancel              context.CancelFunc
	hostInfo            *hostparse.HostInfo  // New field to track host information
	remote              *RemoteDockerManager // When non-nil, delegate operations to remote CLI manager
	diagnosticsRoot     string
	diagnosticsDir      string
	diagnosticsRole     string
	diagnosticsDone     bool
	diagnosticsRec      *diagnosticsRecord
	diagnosticsStopDone bool
	// diagnosticsInContainer is set when SPT_JAVA_OPTS is set without a results folder: the
	// diagnostics directory is created inside the container and no host folder is made.
	diagnosticsInContainer bool
	fileMounts             []scenario.FileMount
	itemFileStagingDir     string
}

// HasManagedResources reports container or remote staging ownership after cleanup.
func (dm *DockerManager) HasManagedResources() bool {
	if dm.remote != nil {
		return dm.remote.HasManagedResources()
	}
	return dm.containerID != "" || dm.itemFileStagingDir != ""
}

func skipImagePull(image string) bool {
	// Local-only dev images (spt_dev) are never in a registry; never try to pull them.
	if constants.IsDevImage(image) {
		return true
	}
	val := strings.TrimSpace(os.Getenv(constants.EnvSkipImagePull))
	if val == "" {
		return false
	}
	parsed, err := strconv.ParseBool(val)
	if err != nil {
		return false
	}
	return parsed
}

// ContainerID returns the current container ID
func (dm *DockerManager) ContainerID() string {
	if dm.remote != nil {
		return dm.remote.ContainerID()
	}
	return dm.containerID
}

// SetFileMounts configures read-only external files that must be visible inside SPT containers.
func (dm *DockerManager) SetFileMounts(mounts []scenario.FileMount) error {
	return dm.SetFileMountsContext(dm.ctx, mounts)
}

// SetFileMountsContext stages external files within the launch lifecycle.
func (dm *DockerManager) SetFileMountsContext(ctx context.Context, mounts []scenario.FileMount) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if dm.remote != nil {
		return dm.remote.SetFileMountsContext(ctx, mounts)
	}
	if err := dm.cleanupItemFileStagingDir(); err != nil {
		return err
	}
	if len(mounts) == 0 {
		return nil
	}

	stagingDir, err := os.MkdirTemp("", itemFileStagingDirPattern)
	if err != nil {
		return fmt.Errorf("create local item file staging directory: %w", err)
	}
	dm.itemFileStagingDir = stagingDir
	stagingRoot, err := os.OpenRoot(stagingDir)
	if err != nil {
		return errors.Join(
			fmt.Errorf("open local item file staging directory: %w", err),
			dm.cleanupItemFileStagingDir(),
		)
	}
	defer func() { _ = stagingRoot.Close() }()
	stagedMounts := make([]scenario.FileMount, 0, len(mounts))
	for _, mount := range mounts {
		stagedName := filepath.Base(mount.ContainerPath)
		stagedPath := filepath.Join(stagingDir, stagedName)
		if err := stageItemFile(ctx, mount.HostPath, stagingRoot, stagedName); err != nil {
			return errors.Join(
				fmt.Errorf("stage item file %q: %w", mount.HostPath, err),
				dm.cleanupItemFileStagingDir(),
			)
		}
		stagedMounts = append(stagedMounts, scenario.FileMount{
			HostPath:      stagedPath,
			ContainerPath: mount.ContainerPath,
		})
	}
	dm.fileMounts = stagedMounts
	return nil
}

type contextCheckingReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextCheckingReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func stageItemFile(ctx context.Context, sourcePath string, stagingRoot *os.Root, stagedName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	source, err := os.Open(sourcePath) // #nosec G304 -- user-selected item input file
	if err != nil {
		return fmt.Errorf("open source: %w", err)
	}
	defer func() { _ = source.Close() }()

	staged, err := stagingRoot.OpenFile(stagedName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, itemFileCreateMode)
	if err != nil {
		return fmt.Errorf("create staged copy: %w", err)
	}
	if _, err = io.Copy(staged, contextCheckingReader{ctx: ctx, reader: source}); err != nil {
		_ = staged.Close()
		return fmt.Errorf("copy staged file: %w", err)
	}
	if err = staged.Close(); err != nil {
		return fmt.Errorf("close staged file: %w", err)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = stagingRoot.Chmod(stagedName, itemFileMountMode); err != nil { // #nosec G302 -- container user must be able to read the mounted item file.
		return fmt.Errorf("make staged file container-readable: %w", err)
	}
	return nil
}

func (dm *DockerManager) cleanupItemFileStagingDir() error {
	if dm.itemFileStagingDir == "" {
		dm.fileMounts = nil
		return nil
	}
	if err := os.RemoveAll(dm.itemFileStagingDir); err != nil {
		logging.LogWarn("docker", "failed to remove item file staging directory", "path", dm.itemFileStagingDir, "error", err.Error())
		return fmt.Errorf("remove local item file staging directory %q: %w", dm.itemFileStagingDir, err)
	}
	dm.itemFileStagingDir = ""
	dm.fileMounts = nil
	return nil
}

func (dm *DockerManager) itemFileBindSpecs() []string {
	if len(dm.fileMounts) == 0 {
		return nil
	}
	binds := make([]string, 0, len(dm.fileMounts))
	for _, mount := range dm.fileMounts {
		binds = append(binds, fmt.Sprintf("%s:%s:ro", mount.HostPath, mount.ContainerPath))
	}
	return binds
}

// HostInfo returns the host information for this Docker manager
func (dm *DockerManager) HostInfo() *hostparse.HostInfo {
	return dm.hostInfo
}

func (dm *DockerManager) baseLabels(role string) map[string]string {
	hostName := diagnosticsDefaultHost
	if dm.hostInfo != nil && strings.TrimSpace(dm.hostInfo.Host) != "" {
		hostName = dm.hostInfo.Host
	}
	return map[string]string{
		constants.DockerLabelManaged: dockerLabelTrue,
		constants.DockerLabelRole:    role,
		constants.DockerLabelHost:    hostName,
	}
}

// NewDockerManager creates a new Docker manager
func NewDockerManager() (*DockerManager, error) {
	ctx, cancel := context.WithCancel(context.Background())

	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create Docker client: %w", err)
	}

	return &DockerManager{
		client:   cli,
		ctx:      ctx,
		cancel:   cancel,
		hostInfo: nil, // No host info for legacy single-host mode
	}, nil
}

func (dm *DockerManager) ensureImageAvailableContext(ctx context.Context, imageName string) error {
	ctx = normalizeContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if !skipImagePull(imageName) {
		logging.LogInfo("docker", "Pulling Docker image before start", "image", imageName)
		return dm.pullImageContext(ctx, imageName)
	}

	if _, err := dm.client.ImageInspect(ctx, imageName); err == nil {
		logging.LogInfo("docker", "Using cached Docker image", "image", imageName)
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if constants.IsDevImage(imageName) {
		return fmt.Errorf("dev image %s not present locally; build it with `make docker-local` inside the engine directory", imageName)
	}

	logging.LogInfo("docker", "Cached Docker image missing; pulling despite skip request", "image", imageName)
	return dm.pullImageContext(ctx, imageName)
}

func (dm *DockerManager) pullImageContext(ctx context.Context, imageName string) error {
	pullCtx, cancel := context.WithTimeout(normalizeContext(ctx), 5*time.Minute)
	defer cancel()

	rc, err := dm.client.ImagePull(pullCtx, imageName, image.PullOptions{})
	if err != nil {
		logging.LogError("docker", "failed to initiate image pull", err, "image", imageName)
		return fmt.Errorf("failed to pull image %s: %w", imageName, err)
	}
	defer func() { _ = rc.Close() }()

	if _, err := io.Copy(io.Discard, rc); err != nil {
		logging.LogError("docker", "failed reading image pull output", err, "image", imageName)
		return fmt.Errorf("failed to complete pull for image %s: %w", imageName, err)
	}

	logging.LogInfo("docker", "Docker image pulled successfully", "image", imageName)
	return nil
}

func (dm *DockerManager) setDiagnosticsResultsRoot(resultsRoot string) {
	dm.diagnosticsRoot = strings.TrimSpace(resultsRoot)
	if dm.remote != nil {
		dm.remote.setDiagnosticsResultsRoot(resultsRoot)
	}
}

// prepareDiagnosticsCapture readies the engine's diagnostics directory when SPT_JAVA_OPTS is set.
// With a results folder, the host folder there is bind-mounted and kept with the results. Without
// one, the diagnostics would be discarded at cleanup, and a host folder the container writes into
// can hold engine-owned subdirectories the invoking user cannot remove; so the directory stays
// inside the container instead (see prepareInContainerDiagnosticsDir) and no host folder is made.
func (dm *DockerManager) prepareDiagnosticsCapture(role string) []string {
	dm.releaseDiagnosticsCapture()
	if !diagnosticsEnabled() {
		return nil
	}
	if dm.diagnosticsRoot == "" {
		dm.diagnosticsInContainer = true
		return nil
	}
	host := diagnosticsDefaultHost
	if dm.hostInfo != nil {
		host = dm.hostInfo.Host
	}
	dir, err := filepath.Abs(diagnosticsLocalDir(dm.diagnosticsRoot, host, role))
	if err != nil {
		logging.LogWarn("docker", "failed to resolve diagnostics directory", "path", dm.diagnosticsRoot, "error", err.Error())
		return nil
	}
	if err = os.RemoveAll(dir); err != nil {
		logging.LogWarn("docker", "failed to reset diagnostics directory", "path", dir, "error", err.Error())
		return nil
	}
	if err = os.MkdirAll(dir, 0o777); err != nil { // #nosec G301 -- container user must be able to write JVM diagnostics.
		logging.LogWarn("docker", "failed to create diagnostics directory", "error", err.Error())
		return nil
	}
	if err := os.Chmod(dir, 0o777); err != nil { // #nosec G302 -- container user must be able to write JVM diagnostics.
		logging.LogWarn("docker", "failed to prepare diagnostics directory permissions", "path", dir, "error", err.Error())
		return nil
	}
	dm.diagnosticsDir = dir
	dm.diagnosticsRole = role
	dm.diagnosticsDone = false
	dm.diagnosticsRec = nil
	dm.diagnosticsStopDone = false
	return []string{fmt.Sprintf("%s:%s", dir, dockerDiagnosticsMount)}
}

// prepareInContainerDiagnosticsDir creates the diagnostics directory inside a created, not yet
// started container when there is no results folder to bind-mount. The directory is world-writable
// with the sticky bit, like /tmp, so the engine can write there whatever user the image runs as.
// It goes away with the container.
func (dm *DockerManager) prepareInContainerDiagnosticsDir(ctx context.Context, containerID string) {
	if !dm.diagnosticsInContainer || containerID == "" {
		return
	}
	if err := dm.client.CopyToContainer(normalizeContext(ctx), containerID, "/", inContainerDiagnosticsDirArchive(), container.CopyToContainerOptions{}); err != nil {
		logging.LogWarn("docker", "failed to create the diagnostics directory in the container", "container_id", containerID, "path", dockerDiagnosticsMount, "error", err.Error())
	}
}

func inContainerDiagnosticsDirArchive() io.Reader {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	_ = tw.WriteHeader(&tar.Header{
		Name:     strings.TrimPrefix(dockerDiagnosticsMount, "/") + "/",
		Typeflag: tar.TypeDir,
		Mode:     inContainerDiagnosticsDirMode,
		ModTime:  time.Now(),
	})
	_ = tw.Close()
	return &buf
}

// releaseDiagnosticsCapture forgets the current diagnostics directory. A results-backed directory
// is kept on purpose, and its record stays available to the caller after cleanup.
func (dm *DockerManager) releaseDiagnosticsCapture() {
	dm.diagnosticsDir = ""
	dm.diagnosticsInContainer = false
}

func (dm *DockerManager) collectDiagnostics(ctx context.Context) (*diagnosticsRecord, error) {
	if dm.remote != nil {
		return dm.remote.collectDiagnostics(ctx)
	}
	if dm.diagnosticsDir == "" {
		return nil, nil
	}
	if dm.diagnosticsDone && dm.diagnosticsRec != nil {
		return dm.diagnosticsRec, nil
	}
	host := diagnosticsDefaultHost
	if dm.hostInfo != nil {
		host = dm.hostInfo.Original
	}
	record := diagnosticsRecord{
		Host:         host,
		Role:         dm.diagnosticsRole,
		ContainerID:  dm.containerID,
		ContainerDir: dockerDiagnosticsMount,
		LocalDir:     dm.diagnosticsDir,
	}
	files, err := listDiagnosticFiles(dm.diagnosticsDir)
	if err != nil {
		record.Error = err.Error()
		_ = writeDiagnosticsRecordManifest(dm.diagnosticsDir, record)
		dm.diagnosticsRec = &record
		return &record, fmt.Errorf("list local diagnostics: %w", err)
	}
	record.Files = files
	record.Collected = true
	if err := writeDiagnosticsRecordManifest(dm.diagnosticsDir, record); err != nil {
		dm.diagnosticsRec = &record
		return &record, fmt.Errorf("write diagnostics manifest: %w", err)
	}
	dm.diagnosticsDone = true
	dm.diagnosticsRec = &record
	return &record, nil
}

func (dm *DockerManager) diagnosticsRecord() *diagnosticsRecord {
	if dm.remote != nil {
		return dm.remote.diagnosticsRecord()
	}
	return dm.diagnosticsRec
}

// gracefulStopForDiagnostics stops the container (if still running) before
// diagnostics are collected. JFR/GC artifacts (dumponexit) are only
// guaranteed to exist once the JVM has exited, so this must run before
// collectDiagnostics regardless of call site (Cleanup or a standalone
// diagnostics-only collection pass, e.g. MultiHostOrchestrator.CollectDiagnostics).
func (dm *DockerManager) gracefulStopForDiagnostics(ctx context.Context) error {
	if dm.remote != nil {
		return dm.remote.gracefulStopForDiagnostics(ctx)
	}
	if dm.diagnosticsDone || dm.diagnosticsStopDone {
		return nil
	}
	if dm.containerID == "" || dm.diagnosticsDir == "" {
		return nil
	}
	timeout := dockerDiagnosticsStopTimeoutSeconds
	err := dm.client.ContainerStop(ctx, dm.containerID, container.StopOptions{
		Timeout: &timeout,
	})
	if err != nil && !isContainerAlreadyStoppedOrGone(err) {
		return fmt.Errorf("failed to stop container for diagnostics: %w", err)
	}
	dm.diagnosticsStopDone = true
	return nil
}

// ContainerDiagnosticTail returns recent container startup diagnostics from Docker logs
// plus engine error logs copied from the container's managed log root.
func (dm *DockerManager) ContainerDiagnosticTail(containerID string, maxLines int) (string, error) {
	var parts []string
	if dockerLogs, err := dm.ContainerLogTail(containerID, maxLines); err == nil && strings.TrimSpace(dockerLogs) != "" {
		parts = append(parts, "Docker logs:\n"+strings.TrimSpace(dockerLogs))
	} else if err != nil {
		parts = append(parts, fmt.Sprintf("Docker logs unavailable: %v", err))
	}
	if errorLogs := dm.nodeErrorLogTail(containerID, maxLines); strings.TrimSpace(errorLogs) != "" {
		parts = append(parts, "Engine errors.log:\n"+strings.TrimSpace(errorLogs))
	}
	if len(parts) == 0 {
		return "", nil
	}
	return secretmask.Text(strings.Join(parts, "\n\n")), nil
}

// ContainerLogTail returns recent stdout/stderr lines from Docker logs.
func (dm *DockerManager) ContainerLogTail(containerID string, maxLines int) (string, error) {
	return dm.containerLogTailContext(dm.ctx, containerID, maxLines)
}

// containerLogTailContext returns recent stdout/stderr lines from Docker logs within ctx.
func (dm *DockerManager) containerLogTailContext(ctx context.Context, containerID string, maxLines int) (string, error) {
	if containerID == "" {
		return "", nil
	}
	if maxLines <= 0 {
		maxLines = 80
	}
	out, err := dm.client.ContainerLogs(normalizeContext(ctx), containerID, container.LogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Tail:       strconv.Itoa(maxLines),
	})
	if err != nil {
		return "", err
	}
	defer func() {
		if closeErr := out.Close(); closeErr != nil {
			slog.Warn("Failed to close container logs reader", "component", "docker", "error", closeErr)
		}
	}()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, out); err != nil {
		return "", err
	}
	return tailLines(strings.Join([]string{stdout.String(), stderr.String()}, "\n"), maxLines), nil
}

// nodeErrorLogTail copies the engine's log folder out of the container (running or exited, before
// it is removed) and returns the last maxLines lines of each step's errors.log. Only regular files
// at log/<step>/errors.log count, and at most nodeErrorLogMaxFileBytes of each file's tail is read.
func (dm *DockerManager) nodeErrorLogTail(containerID string, maxLines int) string {
	if dm.client == nil || containerID == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(normalizeContext(dm.ctx), nodeErrorLogCopyTimeout)
	defer cancel()

	srcPath := path.Join(constants.ManagedContainerLogRoot, "log")
	rc, _, err := dm.client.CopyFromContainer(ctx, containerID, srcPath)
	if err != nil {
		return ""
	}
	defer func() { _ = rc.Close() }()

	type stepErrorLog struct {
		step    string
		content string
	}
	var found []stepErrorLog
	tr := tar.NewReader(rc)
	for {
		hdr, err := tr.Next()
		if err != nil { // io.EOF, or a truncated archive: keep what was read
			break
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		clean := path.Clean(strings.TrimPrefix(hdr.Name, "./"))
		parts := strings.Split(clean, "/")
		if len(parts) != 3 || parts[0] != "log" || parts[1] == "" || parts[1] == "." || parts[1] == ".." || parts[2] != "errors.log" {
			continue
		}
		data, err := readTailBytes(tr, hdr.Size, nodeErrorLogMaxFileBytes)
		if err != nil {
			continue
		}
		content := strings.TrimSpace(tailLines(string(data), maxLines))
		if content == "" {
			continue
		}
		found = append(found, stepErrorLog{step: parts[1], content: content})
	}
	if len(found) == 0 {
		return ""
	}
	sort.Slice(found, func(i, j int) bool {
		return found[i].step < found[j].step
	})
	var b strings.Builder
	for _, entry := range found {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(entry.step)
		b.WriteString("/errors.log\n")
		b.WriteString(entry.content)
	}
	return b.String()
}

// readTailBytes returns the last maxBytes bytes of a reader that holds size bytes, such as a tar
// entry, skipping the rest without keeping it.
func readTailBytes(r io.Reader, size, maxBytes int64) ([]byte, error) {
	if size > maxBytes {
		if _, err := io.CopyN(io.Discard, r, size-maxBytes); err != nil {
			return nil, err
		}
	}
	return io.ReadAll(io.LimitReader(r, maxBytes))
}

func tailLines(content string, maxLines int) string {
	content = strings.TrimSpace(content)
	if content == "" {
		return ""
	}
	if maxLines <= 0 {
		return content
	}
	lines := strings.Split(content, "\n")
	if len(lines) <= maxLines {
		return strings.Join(lines, "\n")
	}
	return strings.Join(lines[len(lines)-maxLines:], "\n")
}

// StartContainer creates and starts a new container
func (dm *DockerManager) StartContainer(image string, cmd []string) (string, error) {
	return dm.StartContainerContext(dm.ctx, image, cmd)
}

// StartContainerContext creates and starts a container within the caller's context.
func (dm *DockerManager) StartContainerContext(ctx context.Context, image string, cmd []string) (string, error) {
	ctx = normalizeContext(ctx)
	if dm.remote != nil {
		return dm.remote.StartContainerContext(ctx, image, cmd)
	}
	logging.LogContainerEvent("creating", "", "image", image, "cmd", cmd)

	if err := dm.ensureImageAvailableContext(ctx, image); err != nil {
		return "", err
	}

	var envVars []string
	if v := os.Getenv(constants.EnvSptJavaOpts); v != "" {
		envVars = append(envVars, constants.EnvSptJavaOpts+"="+v)
	}
	envVars = withEngineOptions(envVars)
	diagnosticBinds := dm.prepareDiagnosticsCapture(constants.DockerRoleNode)

	// Create container
	resp, err := dm.client.ContainerCreate(ctx, &container.Config{
		Image:        image,
		Cmd:          cmd,
		Tty:          false,
		AttachStdout: true,
		AttachStderr: true,
		Env:          envVars,
	}, &container.HostConfig{Binds: diagnosticBinds}, nil, nil, "")

	if err != nil {
		logging.LogError("docker", "failed to create container", err, "image", image)
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to create container: %w", err)
	}

	dm.containerID = resp.ID
	logging.LogContainerEvent("created", resp.ID)
	dm.prepareInContainerDiagnosticsDir(ctx, resp.ID)

	// Start container
	if err := dm.client.ContainerStart(ctx, resp.ID, container.StartOptions{}); err != nil {
		logging.LogError("docker", "failed to start container", err, "container_id", resp.ID)
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to start container: %w", err)
	}

	logging.LogContainerEvent("started", resp.ID)
	return resp.ID, nil
}

// StartContainerWithScenario creates and starts a container with a scenario file
func (dm *DockerManager) StartContainerWithScenario(image string, scenarioPath string, additionalArgs []string) (string, error) {
	return dm.StartContainerWithScenarioContext(dm.ctx, image, scenarioPath, additionalArgs)
}

// StartContainerWithScenarioContext starts a scenario container within the caller's context.
func (dm *DockerManager) StartContainerWithScenarioContext(
	ctx context.Context, image string, scenarioPath string, additionalArgs []string,
) (string, error) {
	ctx = normalizeContext(ctx)
	if dm.remote != nil {
		return dm.remote.StartContainerWithScenarioContext(ctx, image, scenarioPath, additionalArgs)
	}
	logging.LogContainerEvent("creating", "", "image", image, "scenario", scenarioPath)

	if err := dm.ensureImageAvailableContext(ctx, image); err != nil {
		return "", err
	}

	// Get absolute path for the scenario file
	absScenarioPath, err := filepath.Abs(scenarioPath)
	if err != nil {
		return "", fmt.Errorf("failed to get absolute path for scenario: %w", err)
	}

	// Build command with scenario file and additional CLI arguments
	cmd := make([]string, 0, 1+len(additionalArgs))
	cmd = append(cmd, "--run-scenario=/tmp/scenario.js")
	cmd = append(cmd, additionalArgs...)
	logging.LogContainerEvent("creating", "", "image", image, "mode", "scenario", "cmd", cmd)

	// Forward SPT_JAVA_OPTS to the container so the entrypoint can append it to JAVA_OPTS
	var envVars []string
	if v := os.Getenv(constants.EnvSptJavaOpts); v != "" {
		envVars = append(envVars, constants.EnvSptJavaOpts+"="+v)
	}
	envVars = withEngineOptions(envVars)
	diagnosticBinds := dm.prepareDiagnosticsCapture(constants.DockerRoleNode)

	// Create container with volume mount
	resp, err := dm.client.ContainerCreate(ctx, &container.Config{
		Image:        image,
		Cmd:          cmd,
		Tty:          false,
		AttachStdout: true,
		AttachStderr: true,
		Env:          envVars,
	}, &container.HostConfig{
		Binds: append(append([]string{
			fmt.Sprintf("%s:/tmp/scenario.js:ro", absScenarioPath),
		}, diagnosticBinds...), dm.itemFileBindSpecs()...),
	}, nil, nil, "")

	if err != nil {
		logging.LogError("docker", "failed to create container", err, "image", image)
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to create container: %w", err)
	}

	dm.containerID = resp.ID
	logging.LogContainerEvent("created", resp.ID)
	dm.prepareInContainerDiagnosticsDir(ctx, resp.ID)

	// Start container
	if err := dm.client.ContainerStart(ctx, resp.ID, container.StartOptions{}); err != nil {
		logging.LogError("docker", "failed to start container", err, "container_id", resp.ID)
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to start container: %w", err)
	}

	logging.LogContainerEvent("started", resp.ID)
	return resp.ID, nil
}

// StartContainerInNodeMode starts a Spt container in API server mode.
func (dm *DockerManager) StartContainerInNodeMode(image string, apiPort string, networkMode string, additionalArgs []string) (string, error) {
	return dm.StartContainerInNodeModeContext(dm.ctx, image, apiPort, networkMode, additionalArgs)
}

// StartContainerInNodeModeContext starts an API node within the caller's context.
func (dm *DockerManager) StartContainerInNodeModeContext(
	ctx context.Context, image string, apiPort string, networkMode string, additionalArgs []string,
) (string, error) {
	ctx = normalizeContext(ctx)
	if dm.remote != nil {
		return dm.remote.StartContainerInNodeModeContext(ctx, image, apiPort, networkMode, additionalArgs)
	}

	if err := dm.ensureImageAvailableContext(ctx, image); err != nil {
		return "", err
	}

	// Build command for node mode
	cmd := make([]string, 0, 2+len(additionalArgs))
	cmd = append(cmd,
		dockerNodeModeArg,
		"--run-port="+apiPort,
	)
	cmd = append(cmd, additionalArgs...)

	logging.LogContainerEvent("creating", "", "image", image, "mode", "node", "port", apiPort, "cmd", cmd)

	// Configure port binding
	hostPort := nat.Port(apiPort + "/tcp")
	portBinding := nat.PortMap{
		hostPort: []nat.PortBinding{{
			HostIP:   "127.0.0.1",
			HostPort: apiPort,
		}},
	}

	// Optional: force JVM RMI hostname to loopback for single-node local runs
	var envVars []string
	if v := os.Getenv("SPT_LOCAL_RMI_LOOPBACK"); v == "1" || strings.EqualFold(v, "true") {
		envVars = append(envVars,
			"JAVA_OPTS=-Djava.rmi.server.hostname=127.0.0.1",
			"JAVA_TOOL_OPTIONS=-Djava.rmi.server.hostname=127.0.0.1",
		)
	}

	// Forward SPT_JAVA_OPTS to the container so the entrypoint can append it to JAVA_OPTS
	if v := os.Getenv(constants.EnvSptJavaOpts); v != "" {
		envVars = append(envVars, constants.EnvSptJavaOpts+"="+v)
	}
	envVars = withEngineOptions(envVars)
	envVars = append(envVars, constants.EnvSptLogDir+"="+constants.ManagedContainerLogRoot)
	diagnosticBinds := dm.prepareDiagnosticsCapture(constants.DockerRoleNode)

	labels := dm.baseLabels(constants.DockerRoleNode)

	useHostNetwork := selectedNodeNetworkMode(networkMode) == command.NetworkModeHost
	hostConfig := &container.HostConfig{
		Binds: append(diagnosticBinds, dm.itemFileBindSpecs()...),
	}
	if useHostNetwork {
		hostConfig.NetworkMode = container.NetworkMode(command.NetworkModeHost)
	} else {
		hostConfig.PortBindings = portBinding
	}

	// RDMA device passthrough when SPT_RDMA is enabled
	if constants.IsRdmaEnabled() {
		hostConfig.Devices = append(hostConfig.Devices, container.DeviceMapping{
			PathOnHost:        constants.RdmaDevicePath,
			PathInContainer:   constants.RdmaDevicePath,
			CgroupPermissions: dockerCgroupPermissionsRWM,
		})
		hostConfig.CapAdd = append(hostConfig.CapAdd, constants.RdmaCapIpcLock)
		hostConfig.Ulimits = append(hostConfig.Ulimits, &units.Ulimit{
			Name: dockerMemlockUlimitName,
			Soft: -1,
			Hard: -1,
		})
		logging.LogInfo("docker", "RDMA device passthrough enabled for node mode",
			"device", constants.RdmaDevicePath, "cap_add", constants.RdmaCapIpcLock)
	}

	containerConfig := &container.Config{
		Image:        image,
		Cmd:          cmd,
		AttachStdout: true,
		AttachStderr: true,
		Env:          envVars,
		Labels:       labels,
	}
	if !useHostNetwork {
		containerConfig.ExposedPorts = nat.PortSet{hostPort: struct{}{}}
	}

	// Create container with the selected network mode.
	resp, err := dm.client.ContainerCreate(ctx, containerConfig, hostConfig, nil, nil, "")

	if err != nil {
		logging.LogError("docker", "failed to create container in node mode", err, "image", image, "port", apiPort)
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to create container: %w", err)
	}

	dm.containerID = resp.ID
	logging.LogContainerEvent("created", dm.containerID)
	dm.prepareInContainerDiagnosticsDir(ctx, dm.containerID)

	// Start the container
	if err := dm.client.ContainerStart(ctx, dm.containerID, container.StartOptions{}); err != nil {
		logging.LogError("docker", "failed to start container in node mode", err, "container_id", dm.containerID)

		// Clean up the created container since start failed
		if removeErr := dm.client.ContainerRemove(ctx, dm.containerID, container.RemoveOptions{Force: true}); removeErr != nil && !isNoSuchContainer(removeErr) {
			logging.LogError("docker", "failed to clean up container after start failure", removeErr, "container_id", dm.containerID)
		} else {
			logging.LogContainerEvent("cleaned up after start failure", dm.containerID)
			dm.containerID = ""
		}
		dm.releaseDiagnosticsCapture()

		return "", fmt.Errorf("failed to start container: %w", err)
	}

	logging.LogContainerEvent("started", dm.containerID, "mode", "node", "port", apiPort)
	return dm.containerID, nil
}

// StartWorkerNodeContainer starts a container in RMI worker node mode
func (dm *DockerManager) StartWorkerNodeContainer(image string, rmiHostname string, rmiPortStart, rmiPortCount int, additionalArgs []string) (string, error) {
	return dm.StartWorkerNodeContainerContext(dm.ctx, image, rmiHostname, rmiPortStart, rmiPortCount, additionalArgs)
}

// StartWorkerNodeContainerContext starts an RMI worker on the default engine ports within the
// caller's context.
func (dm *DockerManager) StartWorkerNodeContainerContext(ctx context.Context, image string, rmiHostname string, rmiPortStart, rmiPortCount int, additionalArgs []string) (string, error) {
	return dm.startWorkerNodeOnPorts(ctx, image, rmiHostname, defaultEnginePorts(), rmiPortStart, rmiPortCount, additionalArgs)
}

// startWorkerNodeOnPorts starts an RMI worker that serves, and publishes, the run's API and RMI
// registry ports. Those are the only ports the engine listens on: it exports its RMI services on
// the registry port, so the --rmi-port-start range is accepted for compatibility and not published.
func (dm *DockerManager) startWorkerNodeOnPorts(
	ctx context.Context, image string, rmiHostname string, ports enginePorts, rmiPortStart, rmiPortCount int, additionalArgs []string,
) (string, error) {
	ctx = normalizeContext(ctx)
	if dm.remote != nil {
		return dm.remote.startWorkerNodeOnPorts(ctx, image, rmiHostname, ports, rmiPortStart, rmiPortCount, additionalArgs)
	}

	// Build command for worker node mode
	cmd := make([]string, 0, 3+len(additionalArgs))
	cmd = append(cmd,
		dockerNodeModeArg,
		ports.runPortArg(), // REST API port
	)
	cmd = append(cmd, nonDefaultNodePortArgs(ports)...)
	cmd = append(cmd, additionalArgs...)

	logging.LogContainerEvent("creating", "", "image", image, "mode", "worker_node", "rmi_hostname", rmiHostname, "cmd", cmd)

	// Configure port bindings
	registryPort, apiPort := strconv.Itoa(ports.registry), strconv.Itoa(ports.api)
	portBindings := nat.PortMap{
		// RMI Registry port
		nat.Port(registryPort + "/tcp"): []nat.PortBinding{{
			HostIP:   dockerBindAllInterfaces,
			HostPort: registryPort,
		}},
		// REST API port
		nat.Port(apiPort + "/tcp"): []nat.PortBinding{{
			HostIP:   dockerBindAllInterfaces,
			HostPort: apiPort,
		}},
	}

	// Prepare exposed ports
	exposedPorts := nat.PortSet{}
	for port := range portBindings {
		exposedPorts[port] = struct{}{}
	}

	// Ensure image present
	if err := dm.ensureImageAvailableContext(ctx, image); err != nil {
		return "", err
	}

	// Create container configuration
	labels := dm.baseLabels(constants.DockerRoleWorker)
	workerEnv := []string{
		// Critical: Tell RMI what hostname to advertise
		fmt.Sprintf("JAVA_OPTS=-Djava.rmi.server.hostname=%s", rmiHostname),
		fmt.Sprintf("JAVA_TOOL_OPTIONS=-Djava.rmi.server.hostname=%s", rmiHostname),
	}
	// Forward SPT_JAVA_OPTS to the container so the entrypoint can append it to JAVA_OPTS
	if v := os.Getenv(constants.EnvSptJavaOpts); v != "" {
		workerEnv = append(workerEnv, constants.EnvSptJavaOpts+"="+v)
	}
	workerEnv = withEngineOptions(workerEnv)
	diagnosticBinds := dm.prepareDiagnosticsCapture(constants.DockerRoleWorker)
	containerConfig := &container.Config{
		Image:        image,
		Cmd:          cmd,
		ExposedPorts: exposedPorts,
		AttachStdout: true,
		AttachStderr: true,
		Env:          workerEnv,
		Labels:       labels,
	}

	hostConfig := &container.HostConfig{
		PortBindings: portBindings,
		Binds:        append(diagnosticBinds, dm.itemFileBindSpecs()...),
	}

	// RDMA device passthrough when SPT_RDMA is enabled
	if constants.IsRdmaEnabled() {
		hostConfig.Devices = append(hostConfig.Devices, container.DeviceMapping{
			PathOnHost:        constants.RdmaDevicePath,
			PathInContainer:   constants.RdmaDevicePath,
			CgroupPermissions: dockerCgroupPermissionsRWM,
		})
		hostConfig.CapAdd = append(hostConfig.CapAdd, constants.RdmaCapIpcLock)
		hostConfig.Ulimits = append(hostConfig.Ulimits, &units.Ulimit{
			Name: dockerMemlockUlimitName,
			Soft: -1,
			Hard: -1,
		})
		logging.LogInfo("docker", "RDMA device passthrough enabled for worker node",
			"device", constants.RdmaDevicePath, "cap_add", constants.RdmaCapIpcLock)
	}

	// Create container
	resp, err := dm.client.ContainerCreate(ctx, containerConfig, hostConfig, nil, nil, "")
	if err != nil {
		logging.LogError("docker", "failed to create worker node container", err, "image", image, "rmi_hostname", rmiHostname)
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to create container: %w", err)
	}

	dm.containerID = resp.ID
	logging.LogContainerEvent("created", dm.containerID)
	dm.prepareInContainerDiagnosticsDir(ctx, dm.containerID)

	// Start the container
	if err := dm.client.ContainerStart(ctx, dm.containerID, container.StartOptions{}); err != nil {
		logging.LogError("docker", "failed to start worker node container", err, "container_id", dm.containerID)

		// Clean up the created container since start failed
		if removeErr := dm.client.ContainerRemove(ctx, dm.containerID, container.RemoveOptions{Force: true}); removeErr != nil && !isNoSuchContainer(removeErr) {
			logging.LogError("docker", "failed to clean up container after start failure", removeErr, "container_id", dm.containerID)
		} else {
			logging.LogContainerEvent("cleaned up after start failure", dm.containerID)
			dm.containerID = ""
		}
		dm.releaseDiagnosticsCapture()

		return "", fmt.Errorf("failed to start container: %w", err)
	}

	logging.LogContainerEvent("started", dm.containerID, "mode", "worker_node", "rmi_hostname", rmiHostname)
	return dm.containerID, nil
}

// StartEntryNodeContainer starts a container as RMI entry node with worker addresses
func (dm *DockerManager) StartEntryNodeContainer(image string, workerAddresses []string, additionalArgs []string, networkMode string) (string, error) {
	return dm.StartEntryNodeContainerContext(dm.ctx, image, workerAddresses, additionalArgs, networkMode)
}

// StartEntryNodeContainerContext starts an RMI entry node on the default engine ports within the
// caller's context.
func (dm *DockerManager) StartEntryNodeContainerContext(ctx context.Context, image string, workerAddresses []string, additionalArgs []string, networkMode string) (string, error) {
	return dm.startEntryNodeOnPorts(ctx, image, defaultEnginePorts(), workerAddresses, additionalArgs, networkMode)
}

// startEntryNodeOnPorts starts an RMI entry node that serves the run's API and RMI registry
// ports, and publishes the API port in bridge mode.
func (dm *DockerManager) startEntryNodeOnPorts(
	ctx context.Context, image string, ports enginePorts, workerAddresses []string, additionalArgs []string, networkMode string,
) (string, error) {
	ctx = normalizeContext(ctx)
	if dm.remote != nil {
		return dm.remote.startEntryNodeOnPorts(ctx, image, ports, workerAddresses, additionalArgs, networkMode)
	}
	logging.LogContainerEvent("creating", "", "image", image, "mode", "entry_node", "workers", len(workerAddresses))

	if err := dm.ensureImageAvailableContext(ctx, image); err != nil {
		return "", err
	}

	// Build command for entry node (API server mode with RMI coordination)
	cmd := make([]string, 0, 4+len(additionalArgs))
	cmd = append(cmd,
		"--load-step-node-addrs="+strings.Join(workerAddresses, ","),
		dockerNodeModeArg,
		ports.runPortArg(),
	)
	cmd = append(cmd, nonDefaultNodePortArgs(ports)...)

	// Add additional arguments (e.g., S3 endpoint parameters)
	cmd = append(cmd, additionalArgs...)

	// Create container configuration
	logging.LogContainerEvent("creating", "", "image", image, "mode", "entry_node", "workers", len(workerAddresses), "cmd", cmd)

	labels := dm.baseLabels(constants.DockerRoleEntry)
	useHostNetwork := selectedNodeNetworkMode(networkMode) == command.NetworkModeHost
	var envVars []string
	if v := os.Getenv(constants.EnvSptJavaOpts); v != "" {
		envVars = append(envVars, constants.EnvSptJavaOpts+"="+v)
	}
	envVars = withEngineOptions(envVars)
	diagnosticBinds := dm.prepareDiagnosticsCapture(constants.DockerRoleEntry)
	containerConfig := &container.Config{
		Image:        image,
		Cmd:          cmd,
		AttachStdout: true,
		AttachStderr: true,
		Env:          envVars,
		Labels:       labels,
	}
	apiPort := strconv.Itoa(ports.api)
	if !useHostNetwork {
		containerConfig.ExposedPorts = nat.PortSet{
			nat.Port(apiPort + "/tcp"): struct{}{}, // Only REST API port needed for entry node
		}
	}

	hostConfig := &container.HostConfig{Binds: append(diagnosticBinds, dm.itemFileBindSpecs()...)}
	if useHostNetwork {
		hostConfig.NetworkMode = container.NetworkMode(command.NetworkModeHost)
	} else {
		// No file mounting needed - scenario content sent via API
		// Only REST API port binding for entry node
		hostConfig.PortBindings = nat.PortMap{
			nat.Port(apiPort + "/tcp"): []nat.PortBinding{{
				HostIP:   dockerBindAllInterfaces,
				HostPort: apiPort,
			}},
		}
	}

	// RDMA device passthrough when SPT_RDMA is enabled
	if constants.IsRdmaEnabled() {
		hostConfig.Devices = append(hostConfig.Devices, container.DeviceMapping{
			PathOnHost:        constants.RdmaDevicePath,
			PathInContainer:   constants.RdmaDevicePath,
			CgroupPermissions: dockerCgroupPermissionsRWM,
		})
		hostConfig.CapAdd = append(hostConfig.CapAdd, constants.RdmaCapIpcLock)
		hostConfig.Ulimits = append(hostConfig.Ulimits, &units.Ulimit{
			Name: dockerMemlockUlimitName,
			Soft: -1,
			Hard: -1,
		})
		logging.LogInfo("docker", "RDMA device passthrough enabled for entry node",
			"device", constants.RdmaDevicePath, "cap_add", constants.RdmaCapIpcLock)
	}

	// Create container
	resp, err := dm.client.ContainerCreate(ctx, containerConfig, hostConfig, nil, nil, "")
	if err != nil {
		logging.LogError("docker", "failed to create entry node container", err, "image", image, "workers", len(workerAddresses))
		dm.releaseDiagnosticsCapture()
		return "", fmt.Errorf("failed to create container: %w", err)
	}

	dm.containerID = resp.ID
	logging.LogContainerEvent("created", dm.containerID)
	dm.prepareInContainerDiagnosticsDir(ctx, dm.containerID)

	// Start the container
	if err := dm.client.ContainerStart(ctx, dm.containerID, container.StartOptions{}); err != nil {
		logging.LogError("docker", "failed to start entry node container", err, "container_id", dm.containerID)

		// Clean up the created container since start failed
		if removeErr := dm.client.ContainerRemove(ctx, dm.containerID, container.RemoveOptions{Force: true}); removeErr != nil && !isNoSuchContainer(removeErr) {
			logging.LogError("docker", "failed to clean up container after start failure", removeErr, "container_id", dm.containerID)
		} else {
			logging.LogContainerEvent("cleaned up after start failure", dm.containerID)
			dm.containerID = ""
		}
		dm.releaseDiagnosticsCapture()

		return "", fmt.Errorf("failed to start container: %w", err)
	}

	logging.LogContainerEvent("started", dm.containerID, "mode", "entry_node", "workers", len(workerAddresses))
	return dm.containerID, nil
}

// StreamOutput starts streaming container output with callback functions
func (dm *DockerManager) StreamOutput(containerID string, stdoutCallback func(string), stderrCallback func(string)) {
	if dm.remote != nil {
		dm.remote.StreamOutput(containerID, stdoutCallback, stderrCallback)
		return
	}
	go func() {
		if containerID == "" {
			stderrCallback("Error: No container ID")
			return
		}

		// Get container logs
		options := container.LogsOptions{
			ShowStdout: true,
			ShowStderr: true,
			Follow:     true,
			Timestamps: false,
		}

		out, err := dm.client.ContainerLogs(dm.ctx, containerID, options)
		if err != nil {
			reportContainerLogsOpenError(dm.ctx, err, stderrCallback)
			return
		}
		defer func() {
			if err := out.Close(); err != nil {
				slog.Warn("Failed to close container logs reader", "component", "docker", "error", err)
			}
		}()

		dm.readContainerLogs(dm.ctx, out, stdoutCallback, stderrCallback)
	}()
}

// streamCancelledByManager reports whether a log-stream error comes from the
// manager's own context being cancelled (DockerManager.Close), which is a
// normal end of the stream rather than a failure.
func streamCancelledByManager(ctx context.Context, err error) bool {
	return errors.Is(err, context.Canceled) || ctx.Err() != nil
}

// reportContainerLogsOpenError reports a failure to open the log stream,
// unless the manager's own cancellation caused it.
func reportContainerLogsOpenError(ctx context.Context, err error, stderrCallback func(string)) {
	if streamCancelledByManager(ctx, err) {
		return
	}
	stderrCallback(fmt.Sprintf("Error getting container logs: %v", err))
}

// readContainerLogs reads Docker's multiplexed log stream until it ends and
// passes each parsed line to its callback. A read error is reported unless it
// is io.EOF or the manager's own cancellation.
func (dm *DockerManager) readContainerLogs(ctx context.Context, out io.Reader, stdoutCallback func(string), stderrCallback func(string)) {
	buffer := make([]byte, 4096)
	for {
		n, err := out.Read(buffer)
		if err != nil {
			if err != io.EOF && !streamCancelledByManager(ctx, err) {
				stderrCallback(fmt.Sprintf("Error reading container logs: %v", err))
			}
			return
		}

		if n > 0 {
			result := dm.processDockerOutput(buffer[:n])

			// Send stdout lines to stdout callback
			for _, line := range result.StdoutLines {
				stdoutCallback(line)
			}

			// Send stderr lines to stderr callback
			for _, line := range result.StderrLines {
				stderrCallback(line)
			}
		}
	}
}

// DockerStreamResult holds the parsed stdout and stderr lines
type DockerStreamResult struct {
	StdoutLines []string
	StderrLines []string
}

// processDockerOutput handles Docker's multiplexed stream format
// Returns separate stdout and stderr lines
func (dm *DockerManager) processDockerOutput(data []byte) DockerStreamResult {
	result := DockerStreamResult{
		StdoutLines: make([]string, 0),
		StderrLines: make([]string, 0),
	}
	offset := 0

	for offset < len(data) {
		// Check if we have enough bytes for a Docker header (8 bytes)
		if offset+8 > len(data) {
			// Not enough data for a complete header, treat as raw text (assume stdout)
			remaining := string(data[offset:])
			if remaining != "" {
				lines := strings.Split(strings.TrimSpace(remaining), "\n")
				for _, line := range lines {
					if line != "" {
						result.StdoutLines = append(result.StdoutLines, line)
					}
				}
			}
			break
		}

		// Extract stream type from byte 0 (0=stdin, 1=stdout, 2=stderr)
		streamType := data[offset]

		// Extract the payload size from the Docker header (bytes 4-7, big-endian)
		payloadSize := int(data[offset+4])<<24 | int(data[offset+5])<<16 | int(data[offset+6])<<8 | int(data[offset+7])

		// Skip the 8-byte header
		offset += 8

		// Check if we have the complete payload
		if offset+payloadSize > len(data) {
			// Don't have complete payload, treat remaining as raw text (assume stdout)
			remaining := string(data[offset-8:]) // Include header in raw text
			if remaining != "" {
				lines := strings.Split(strings.TrimSpace(remaining), "\n")
				for _, line := range lines {
					if line != "" {
						result.StdoutLines = append(result.StdoutLines, line)
					}
				}
			}
			break
		}

		// Extract the payload
		if payloadSize > 0 {
			payload := string(data[offset : offset+payloadSize])
			// Split into lines and add to appropriate stream
			payloadLines := strings.Split(strings.TrimRight(payload, "\n\r"), "\n")
			for _, line := range payloadLines {
				if line != "" {
					switch streamType {
					case 1: // stdout
						result.StdoutLines = append(result.StdoutLines, line)
					case 2: // stderr
						result.StderrLines = append(result.StderrLines, line)
					default: // stdin or unknown, treat as stdout
						result.StdoutLines = append(result.StdoutLines, line)
					}
				}
			}
		}

		offset += payloadSize
	}

	return result
}

// Cleanup stops and removes the container
func (dm *DockerManager) Cleanup() error {
	return dm.CleanupContext(dm.ctx)
}

// CleanupContext stops and removes the container within the caller's budget.
func (dm *DockerManager) CleanupContext(ctx context.Context) error {
	return dm.cleanupContext(ctx, true)
}

// CleanupResourcesContext removes containers and staging without attempting
// diagnostics again. Canonical finalization uses this after its independently
// bounded diagnostics phase.
func (dm *DockerManager) CleanupResourcesContext(ctx context.Context) error {
	return dm.cleanupContext(ctx, false)
}

func (dm *DockerManager) cleanupContext(ctx context.Context, collectDiagnostics bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if dm.remote != nil {
		if collectDiagnostics {
			return dm.remote.CleanupContext(ctx)
		}
		return dm.remote.CleanupResourcesContext(ctx)
	}
	if dm.containerID == "" {
		dm.releaseDiagnosticsCapture()
		return dm.cleanupItemFileStagingDir()
	}

	logging.LogContainerEvent("stopping", dm.containerID)

	// Stop the container
	timeout := constants.ContainerStopTimeoutSeconds
	if collectDiagnostics && dm.diagnosticsDir != "" {
		timeout = dockerDiagnosticsStopTimeoutSeconds
	}
	err := dm.client.ContainerStop(ctx, dm.containerID, container.StopOptions{
		Timeout: &timeout,
	})
	if err != nil && !isContainerAlreadyStoppedOrGone(err) {
		logging.LogError("docker", "failed to stop container", err, "container_id", dm.containerID)
		return fmt.Errorf("failed to stop container: %w", err)
	}
	dm.diagnosticsStopDone = true

	logging.LogContainerEvent("stopped", dm.containerID)

	var cleanupErrs []error
	var diagnosticsRecords []diagnosticsRecord
	if collectDiagnostics && dm.diagnosticsDir != "" && !dm.diagnosticsDone {
		record, err := dm.collectDiagnostics(ctx)
		if record != nil {
			diagnosticsRecords = append(diagnosticsRecords, *record)
		}
		if err != nil {
			logging.LogWarn("docker", "diagnostics collection failed", "path", dm.diagnosticsDir, "error", err.Error())
			cleanupErrs = append(cleanupErrs, err)
		}
	}

	// Remove the container
	err = dm.client.ContainerRemove(ctx, dm.containerID, container.RemoveOptions{
		Force: true,
	})
	if err != nil && !isNoSuchContainer(err) {
		logging.LogError("docker", "failed to remove container", err, "container_id", dm.containerID)
		cleanupErrs = append(cleanupErrs, fmt.Errorf("failed to remove container: %w", err))
		return errors.Join(cleanupErrs...)
	}

	logging.LogContainerEvent("removed", dm.containerID)
	dm.containerID = ""
	dm.releaseDiagnosticsCapture()
	if err := dm.cleanupItemFileStagingDir(); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}
	if err := writeDiagnosticsAggregateManifest(dm.diagnosticsRoot, diagnosticsRecords); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}
	return errors.Join(cleanupErrs...)
}

func isContainerAlreadyStoppedOrGone(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "already stopped") || isNoSuchContainer(err)
}

func isNoSuchContainer(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "No such container")
}

// Close cleans up resources
func (dm *DockerManager) Close() {
	_ = dm.cleanupItemFileStagingDir()
	if dm.cancel != nil {
		dm.cancel()
	}
	if dm.client != nil {
		if err := dm.client.Close(); err != nil {
			slog.Warn("Failed to close Docker client", "component", "docker", "error", err)
		}
	}
}

// GetDockerVersion returns the Docker daemon version
func (dm *DockerManager) GetDockerVersion(ctx context.Context) (string, error) {
	version, err := dm.client.ServerVersion(ctx)
	if err != nil {
		return "", err
	}
	return version.Version, nil
}

// CreateContainer creates a container with the given configuration
func (dm *DockerManager) CreateContainer(containerConfig *container.Config, hostConfig *container.HostConfig, containerName string) (string, error) {
	resp, err := dm.client.ContainerCreate(dm.ctx, containerConfig, hostConfig, nil, nil, containerName)
	if err != nil {
		return "", fmt.Errorf("failed to create container: %w", err)
	}

	logging.LogContainerEvent("created", resp.ID)
	return resp.ID, nil
}

// StartContainerByID starts an existing container by ID
func (dm *DockerManager) StartContainerByID(containerID string) error {
	if err := dm.client.ContainerStart(dm.ctx, containerID, container.StartOptions{}); err != nil {
		logging.LogError("docker", "failed to start container", err, "container_id", containerID)
		return fmt.Errorf("failed to start container: %w", err)
	}

	logging.LogContainerEvent("started", containerID)
	return nil
}

// StopContainer stops a container by ID
func (dm *DockerManager) StopContainer(containerID string, timeoutSeconds int) error {
	if containerID == "" {
		return nil
	}

	logging.LogContainerEvent("stopping", containerID)

	err := dm.client.ContainerStop(dm.ctx, containerID, container.StopOptions{
		Timeout: &timeoutSeconds,
	})
	if err != nil && !strings.Contains(err.Error(), "already stopped") {
		logging.LogError("docker", "failed to stop container", err, "container_id", containerID)
		return fmt.Errorf("failed to stop container: %w", err)
	}

	logging.LogContainerEvent("stopped", containerID)
	return nil
}

// RemoveContainer removes a container by ID
func (dm *DockerManager) RemoveContainer(containerID string) error {
	if containerID == "" {
		return nil
	}

	err := dm.client.ContainerRemove(dm.ctx, containerID, container.RemoveOptions{
		Force: true,
	})
	if err != nil {
		logging.LogError("docker", "failed to remove container", err, "container_id", containerID)
		return fmt.Errorf("failed to remove container: %w", err)
	}

	logging.LogContainerEvent("removed", containerID)
	return nil
}

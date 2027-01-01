/*
Copyright © 2025 Dell Technologies
*/
//revive:disable:package-comments
// Package cmd implements validation helpers for CLI flags.
package cmd

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/secretmask"
	"github.com/dell/storage-performance-tool/cli/internal/sizeparse"
	"github.com/dell/storage-performance-tool/cli/internal/workload"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// ValidateWorkloadType checks if the provided workload type is valid
func ValidateWorkloadType(workloadType string) error {
	if spec, ok := workload.Lookup(workloadType); !ok {
		return fmt.Errorf(ErrInvalidWorkloadType, workloadType)
	} else if !spec.Implemented {
		return fmt.Errorf(ErrWorkloadNotImplemented, workloadType)
	}
	return nil
}

// ValidateS3Flags ensures all required S3 flags are present for non-mock workloads
func ValidateS3Flags(cmd *cobra.Command, workloadType string) error {
	// Mock mode doesn't require S3 flags
	if workloadType == WorkloadTypeMock {
		return nil
	}

	endpoints := collectNormalizedEndpoints(cmd)
	if len(endpoints) == 0 {
		return fmt.Errorf(ErrMissingEndpoint, workloadType)
	}

	accessKey, _ := cmd.Flags().GetString("access-key")
	if accessKey == "" {
		return fmt.Errorf(ErrMissingAccessKey, workloadType)
	}

	secretKey, _ := cmd.Flags().GetString("secret-key")
	if secretKey == "" {
		return fmt.Errorf(ErrMissingSecretKey, workloadType)
	}

	return validateTargetBucketRequired(cmd, workloadType)
}

// validateTargetBucketRequired resolves the run's bucket set and requires a bucket where the
// workload needs one. The bucket list flags and S3_BUCKETS meet the requirement, so the set is
// resolved here, before the scenario parameters, and nothing writes a listed name into --bucket.
func validateTargetBucketRequired(cmd *cobra.Command, workloadType string) error {
	targetBuckets, err := resolveBucketSet(cmd)
	if err != nil {
		return err
	}
	// Tables workload uses --table-bucket instead of --bucket
	itemsFile := ""
	if flag := cmd.Flags().Lookup("items-file"); flag != nil {
		itemsFile, _ = cmd.Flags().GetString("items-file")
	}
	if workloadType != WorkloadTypeTables &&
		(workloadType != WorkloadTypeDelete || strings.TrimSpace(itemsFile) == "") &&
		targetBuckets.Bucket == "" {
		return fmt.Errorf(ErrMissingBucket, workloadType)
	}
	return nil
}

// ValidateDurationOrCount ensures duration and object-count are not both specified
func ValidateDurationOrCount(cmd *cobra.Command) error {
	objectCount, _ := cmd.Flags().GetInt("object-count")
	duration, _ := cmd.Flags().GetString("duration")
	if objectCount < 0 {
		return errors.New("--object-count must be >= 0")
	}

	// Workload-specific preparation resolves the omitted count or duration after validation.
	if objectCount != 0 && duration != "" {
		return errors.New("cannot specify both --object-count and --duration")
	}
	return nil
}

// ValidateMixedFlags validates flags specific to the mixed workload.
func ValidateMixedFlags(cmd *cobra.Command) error {
	get, _ := cmd.Flags().GetInt("get-distrib")
	put, _ := cmd.Flags().GetInt("put-distrib")
	del, _ := cmd.Flags().GetInt("delete-distrib")
	stat, _ := cmd.Flags().GetInt("stat-distrib")
	readItems, _ := cmd.Flags().GetString("read-items-file")
	deleteItems, _ := cmd.Flags().GetString("delete-items-file")
	duration, _ := cmd.Flags().GetString("duration")
	seedObjects, _ := cmd.Flags().GetInt("seed-objects")
	cleanup, _ := cmd.Flags().GetBool("cleanup")

	// Reject negative values before any sum check
	for name, v := range map[string]int{"get": get, "put": put, "delete": del, "stat": stat} {
		if v < 0 {
			return fmt.Errorf("negative distribution value for --%s-distrib (%d)", name, v)
		}
	}

	// Distribution must sum to exactly 100
	sum := get + put + del + stat
	if sum != 100 {
		return fmt.Errorf("distribution percentages sum to %d, must equal 100 (got: --get-distrib %d --put-distrib %d --delete-distrib %d --stat-distrib %d)",
			sum, get, put, del, stat)
	}

	// At least two non-zero distributions required
	nonZero := 0
	for _, v := range []int{get, put, del, stat} {
		if v > 0 {
			nonZero++
		}
	}
	if nonZero < 2 {
		return errors.New("at least two operation types must have a non-zero distribution")
	}

	// delete-distrib <= put-distrib unless an external delete seed file is provided
	if del > put && deleteItems == "" {
		return fmt.Errorf("delete-distrib (%d) exceeds put-distrib (%d): PUT must sustain the DELETE queue (use --delete-items-file to relax this constraint)", del, put)
	}

	// Duration is required — mixed workloads are time-based only
	if strings.TrimSpace(duration) == "" {
		return errors.New("--duration is required for mixed workload (e.g. --duration 2m)")
	}

	// Seed objects required unless an external read items file is provided
	if readItems == "" && seedObjects <= 0 {
		return errors.New("--seed-objects must be > 0 when --read-items-file is not provided")
	}

	// --cleanup is incompatible with external item files (we didn't create them)
	if cleanup && (readItems != "" || deleteItems != "") {
		return errors.New("--cleanup cannot be used with --read-items-file or --delete-items-file: spt did not create those objects")
	}

	return nil
}

// validatePrefixFlag rejects explicit namespace requests that a workload would ignore.
func validatePrefixFlag(cmd *cobra.Command, workloadType string) error {
	if !cmd.Flags().Changed("prefix") {
		return nil
	}
	switch workloadType {
	case WorkloadTypeWrite, WorkloadTypeWriteVerify, WorkloadTypeDelete, WorkloadTypeList, WorkloadTypeReadVerify:
		return nil
	default:
		return fmt.Errorf("--prefix is not supported for '%s'; supported: write, write-verify, delete, list, read-verify", workloadType)
	}
}

func validateReadShuffleFlags(cmd *cobra.Command, workloadType string) error {
	shuffleChanged := cmd.Flags().Changed(flagReadShuffle)
	batchChanged := cmd.Flags().Changed(flagReadShuffleBatchSize)

	if workloadType != WorkloadTypeRead {
		if shuffleChanged {
			return fmt.Errorf(ErrFlagNotSupported, "--"+flagReadShuffle, workloadType)
		}
		if batchChanged {
			return fmt.Errorf(ErrFlagNotSupported, "--"+flagReadShuffleBatchSize, workloadType)
		}
		return nil
	}

	shuffleEnabled, _ := cmd.Flags().GetBool(flagReadShuffle)
	batchSize, _ := cmd.Flags().GetInt(flagReadShuffleBatchSize)

	if batchChanged && !shuffleEnabled {
		return errors.New(ErrReadShuffleBatchRequiresToggle)
	}
	if batchChanged && batchSize <= 0 {
		return errors.New(ErrReadShuffleBatchPositive)
	}
	if batchChanged && batchSize > constants.ReadShuffleMaxBatchSize {
		return fmt.Errorf(ErrReadShuffleBatchTooLarge, constants.ReadShuffleMaxBatchSize)
	}

	return nil
}

// validateRandomObjectsFlag accepts --random-objects only for read, where it replaces the in-order
// read of the item list, and refuses it with --shuffle, which reorders the same reads another way,
// whether set by the flag or by an engine override. The engine would refuse the override only when
// the read step starts, after a seeded read has written its objects, and skip the cleanup. An
// override that turns recycle on is refused too, rather than overridden on the read step unseen.
func validateRandomObjectsFlag(cmd *cobra.Command, workloadType string) error {
	if !cmd.Flags().Changed(flagRandomObjects) {
		return nil
	}
	if workloadType == WorkloadTypeMixed {
		return errors.New(ErrRandomObjectsMixed)
	}
	if workloadType != WorkloadTypeRead {
		return fmt.Errorf(ErrFlagNotSupported, "--"+flagRandomObjects, workloadType)
	}
	randomObjects, _ := cmd.Flags().GetBool(flagRandomObjects)
	if !randomObjects {
		return nil
	}
	if shuffle, _ := cmd.Flags().GetBool(flagReadShuffle); shuffle {
		return errors.New(ErrRandomObjectsWithShuffle)
	}
	for _, path := range []string{readShuffleEngineOverridePath, readRecycleEngineOverridePath} {
		if scenario.EngineOverridesTurnOn(engineOverrideFlag(cmd), path) {
			return fmt.Errorf(ErrRandomObjectsOverride, path)
		}
	}
	return nil
}

const (
	// randomItemsEngineOverridePath is the engine setting that --random-objects sets on a read step.
	randomItemsEngineOverridePath = "load.op.randomItems"
	readShuffleEngineOverridePath = "load.op.shuffle"
	readRecycleEngineOverridePath = "load.op.recycle.mode"
)

// validateRandomItemsEngineOverride refuses load.op.randomItems in an engine override on every
// workload, whatever its value, whether set by its path or through a map value of load or load.op.
// An engine override reaches every step of the run, and the setting suits only the read step, which
// --random-objects sets it on. --engine-override holds SPT_ENGINE_OVERRIDES when the flag is not given.
func validateRandomItemsEngineOverride(cmd *cobra.Command) error {
	for _, override := range engineOverrideFlag(cmd) {
		if scenario.EngineOverrideSets(override, strings.Split(randomItemsEngineOverridePath, ".")...) {
			return fmt.Errorf(ErrRandomItemsOverride, secretmask.EngineOverride(override))
		}
	}
	return nil
}

func validateReadPhasePauseFlag(cmd *cobra.Command, workloadType string) error {
	if !cmd.Flags().Changed(flagReadPhasePauseSeconds) {
		return nil
	}
	if workloadType != WorkloadTypeRead {
		return fmt.Errorf(ErrFlagNotSupported, "--"+flagReadPhasePauseSeconds, workloadType)
	}
	seconds, _ := cmd.Flags().GetInt(flagReadPhasePauseSeconds)
	if seconds <= 0 {
		return errors.New(ErrReadPhasePausePositive)
	}
	return nil
}

func validateIntegrityWorkloadFlags(cmd *cobra.Command, workloadType string) error {
	verification := workloadType == WorkloadTypeWriteVerify || workloadType == WorkloadTypeReadVerify
	deleteExisting := false
	if flag := cmd.Flags().Lookup(flagDeleteExisting); flag != nil {
		deleteExisting, _ = cmd.Flags().GetBool(flagDeleteExisting)
	}
	requiresRuntimeIdentity := verification ||
		(workloadType == WorkloadTypeDelete && deleteExisting)
	changed := func(name string) bool {
		flag := cmd.Flags().Lookup(name)
		if flag == nil || !flag.Changed {
			return false
		}
		_, appliedFromEnv := cmd.Annotations[envAppliedAnnotationPrefix+name]
		return !appliedFromEnv
	}
	deferVerification, _ := cmd.Flags().GetBool(flagDeferVerification)
	versions, _ := cmd.Flags().GetString(flagVersions)
	if versions == "" {
		versions = scenario.VersionsCurrent
	}
	if workloadType != WorkloadTypeReadVerify && changed(flagVersions) {
		return fmt.Errorf(ErrFlagNotSupported, "--"+flagVersions, workloadType)
	}
	if workloadType != WorkloadTypeWriteVerify &&
		(changed(flagDeferVerification) || deferVerification) {
		return fmt.Errorf(ErrFlagNotSupported, "--"+flagDeferVerification, workloadType)
	}
	if !verification {
		if changed("allow-empty-selection") {
			return fmt.Errorf(ErrFlagNotSupported, "--allow-empty-selection", workloadType)
		}
		if changed("integrity-max-console-failures") {
			return fmt.Errorf(ErrFlagNotSupported, "--integrity-max-console-failures", workloadType)
		}
		if changed(flagIntegrityRuntimeIdentityTier) && !requiresRuntimeIdentity {
			return fmt.Errorf(ErrFlagNotSupported, "--"+flagIntegrityRuntimeIdentityTier, workloadType)
		}
		if !requiresRuntimeIdentity {
			return nil
		}
	}
	identityTier, _ := cmd.Flags().GetString(flagIntegrityRuntimeIdentityTier)
	switch identityTier {
	case constants.IntegrityRuntimeIdentityTierImage, constants.IntegrityRuntimeIdentityTierPayload:
	default:
		return fmt.Errorf("--%s must be %q or %q", flagIntegrityRuntimeIdentityTier,
			constants.IntegrityRuntimeIdentityTierImage, constants.IntegrityRuntimeIdentityTierPayload)
	}
	if !verification {
		return nil
	}
	if flag := cmd.Flags().Lookup("auto-results"); flag != nil {
		enabled, _ := cmd.Flags().GetBool("auto-results")
		if !enabled {
			return errors.New("verification workloads require --auto-results=true")
		}
	}
	maxFailures, _ := cmd.Flags().GetInt("integrity-max-console-failures")
	if maxFailures < 0 {
		return errors.New("--integrity-max-console-failures must be >= 0")
	}
	if workloadType == WorkloadTypeWriteVerify {
		if changed("allow-empty-selection") {
			return errors.New("--allow-empty-selection is valid only for read-verify")
		}
		if items, _ := cmd.Flags().GetString("items-file"); items != "" {
			return errors.New("--items-file is not supported for write-verify")
		}
		if cleanup, _ := cmd.Flags().GetBool("cleanup"); deferVerification && cleanup {
			return errors.New("--defer-verification cannot be used with --cleanup")
		}
	}
	for _, override := range engineOverrideFlag(cmd) {
		path, value, _ := strings.Cut(override, "=")
		normalized := normalizeEngineOverridePath(path)
		if _, excluded := integrityExcludedEngineOverridePaths[normalized]; excluded {
			return fmt.Errorf(
				"engine override %q is excluded from verification workloads",
				secretmask.EngineOverride(path+"="+value))
		}
	}
	if workloadType != WorkloadTypeReadVerify {
		return nil
	}
	switch versions {
	case scenario.VersionsCurrent, scenario.VersionsAll:
	default:
		return fmt.Errorf("--%s must be %q or %q", flagVersions,
			scenario.VersionsCurrent, scenario.VersionsAll)
	}
	itemsFile, _ := cmd.Flags().GetString("items-file")
	if itemsFile != "" && changed(flagVersions) {
		return errors.New("--versions is valid only for read-verify bucket/prefix discovery; omit it with --items-file")
	}
	unsupported := []string{
		"duration", "part-size", "mpu-concurrent-objects", "mpu-concurrent-parts",
		"cleanup", "save-items", "object-size", "object-data-compressibility",
		"object-data-dedupable", flagObjectDataDedupeRatio, flagObjectDataDedupeUnit, flagObjectDataDedupeSalt,
		"seed-objects", flagCreatePrefix, flagPrefixShards,
	}
	for _, name := range unsupported {
		// Applicability is based on the effective configuration, irrespective
		// of whether Cobra received it from argv, OS environment, or .env.
		if flag := cmd.Flags().Lookup(name); flag != nil && flag.Changed {
			return fmt.Errorf(ErrFlagNotSupported, "--"+name, workloadType)
		}
	}
	return nil
}

var integrityExcludedEngineOverridePaths = map[string]struct{}{
	"item.data.input.file":           {},
	"item.input.file":                {},
	"item.data.ranges.concat":        {},
	"item.data.ranges.random":        {},
	"item.data.ranges.fixed":         {},
	"load.op.recycle.mode":           {},
	"load.op.recycle.content.update": {},
	"load.op.type":                   {},
	"load.op.randomItems":            {},
}

var standaloneDeleteExcludedEngineOverridePaths = map[string]struct{}{
	"load.op.shuffle":     {},
	"load.op.randomItems": {},
}

func normalizeEngineOverridePath(path string) string {
	return strings.ReplaceAll(strings.TrimSpace(path), "-", ".")
}

// validateStandaloneDeleteEngineOverrides refuses engine overrides that a standalone DELETE step
// cannot run with. --engine-override holds SPT_ENGINE_OVERRIDES, from the environment or .env, when
// the flag is not given.
func validateStandaloneDeleteEngineOverrides(cmd *cobra.Command) error {
	overrides := engineOverrideFlag(cmd)
	for _, override := range overrides {
		path, value, _ := strings.Cut(override, "=")
		if _, excluded := standaloneDeleteExcludedEngineOverridePaths[normalizeEngineOverridePath(path)]; excluded {
			return fmt.Errorf(
				"engine override %q is excluded from standalone DELETE",
				secretmask.EngineOverride(path+"="+value))
		}
	}
	// The engine refuses it when the DELETE step starts, after a seeded DELETE has written its objects.
	if scenario.EngineOverridesPersistOpTraces(overrides) {
		return fmt.Errorf(
			"operation tracing (%s=true) is not supported for standalone DELETE; "+
				"remove it from --%s or %s", scenario.OpTracePersistPath, flagEngineOverride,
			constants.EnvEngineOverrides)
	}
	return nil
}

// engineOverrideFlag returns the --engine-override values, or none on a command without the flag.
func engineOverrideFlag(cmd *cobra.Command) []string {
	if cmd.Flags().Lookup(flagEngineOverride) == nil {
		return nil
	}
	values, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	return values
}

// ValidateRunCommand performs all validation for the run command. Each error is a command-line
// argument error and exits 2.
func ValidateRunCommand(cmd *cobra.Command, args []string) error {
	return argumentError(validateRunCommandFlags(cmd, args))
}

func validateRunCommandFlags(cmd *cobra.Command, args []string) error {
	workloadType := args[0]

	if err := validateRunWorkloadTypeFunc(workloadType); err != nil {
		return err
	}

	if err := validatePrefixFlag(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	// Validate S3 flags
	if err := ValidateS3Flags(cmd, workloadType); err != nil {
		// For validation errors, show usage to help the user
		cmd.SilenceUsage = false
		return err
	}

	if err := validateAuthVersion(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	if workloadType == WorkloadTypeList {
		if err := validateListFlagCompatibility(cmd); err != nil {
			cmd.SilenceUsage = false
			return err
		}
	}

	if workloadType == WorkloadTypeMixed {
		if err := ValidateMixedFlags(cmd); err != nil {
			cmd.SilenceUsage = false
			return err
		}
	}
	if err := validateDeleteManifestFlags(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	if err := validateReadShuffleFlags(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	if err := validateRandomObjectsFlag(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}
	if err := validateRandomItemsEngineOverride(cmd); err != nil {
		cmd.SilenceUsage = false
		return err
	}
	if err := validateReadPhasePauseFlag(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}
	if err := validateIntegrityWorkloadFlags(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	// Validate duration vs object-count
	if err := ValidateDurationOrCount(cmd); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	// Validate part-size if specified
	if err := validatePartSize(cmd, workloadType); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	if err := validateObjectDataFlags(cmd); err != nil {
		cmd.SilenceUsage = false
		return err
	}

	return nil
}

func validateDeleteManifestFlags(cmd *cobra.Command, workloadType string) error {
	batchFlag := cmd.Flags().Lookup(flagDeleteBatchSize)
	deleteExistingFlag := cmd.Flags().Lookup(flagDeleteExisting)
	allowEmptyPrefixFlag := cmd.Flags().Lookup(flagAllowEmptyPrefix)
	maxFailedObjectsFlag := cmd.Flags().Lookup(flagMaxFailedObjects)
	maxFailurePercentFlag := cmd.Flags().Lookup(flagMaxFailurePercent)
	failureBudgetGraceFlag := cmd.Flags().Lookup(flagFailureBudgetGrace)
	validateInventoryFlag := cmd.Flags().Lookup(flagValidateInventory)
	verifyDeleteFlag := cmd.Flags().Lookup(flagVerifyDelete)
	verificationTimeoutFlag := cmd.Flags().Lookup(flagVerificationTimeout)
	if workloadType != WorkloadTypeDelete {
		if batchFlag != nil && batchFlag.Changed {
			return fmt.Errorf(ErrFlagNotSupported, "--"+flagDeleteBatchSize, workloadType)
		}
		if deleteExistingFlag != nil && deleteExistingFlag.Changed {
			return fmt.Errorf(ErrFlagNotSupported, "--"+flagDeleteExisting, workloadType)
		}
		if allowEmptyPrefixFlag != nil && allowEmptyPrefixFlag.Changed {
			return fmt.Errorf(ErrFlagNotSupported, "--"+flagAllowEmptyPrefix, workloadType)
		}
		for _, flag := range []*pflag.Flag{
			maxFailedObjectsFlag, maxFailurePercentFlag, failureBudgetGraceFlag,
			validateInventoryFlag, verifyDeleteFlag, verificationTimeoutFlag,
		} {
			if flag != nil && flag.Changed {
				return fmt.Errorf(ErrFlagNotSupported, "--"+flag.Name, workloadType)
			}
		}
		return nil
	}
	if err := validateStandaloneDeleteEngineOverrides(cmd); err != nil {
		return err
	}
	if maxFailedObjectsFlag != nil && maxFailurePercentFlag != nil &&
		maxFailedObjectsFlag.Changed && maxFailurePercentFlag.Changed {
		return errors.New("--max-failed-objects and --max-failure-percent are mutually exclusive")
	}
	if maxFailedObjectsFlag != nil {
		maxFailedObjects, _ := cmd.Flags().GetInt64(flagMaxFailedObjects)
		if maxFailedObjects < 0 {
			return errors.New("--max-failed-objects must be greater than or equal to zero")
		}
	}
	maxFailurePercent := 0.0
	if maxFailurePercentFlag != nil {
		maxFailurePercent, _ = cmd.Flags().GetFloat64(flagMaxFailurePercent)
		if math.IsNaN(maxFailurePercent) || math.IsInf(maxFailurePercent, 0) ||
			maxFailurePercent < 0 || maxFailurePercent > 100 {
			return errors.New("--max-failure-percent must be between 0 and 100 inclusive")
		}
	}
	if failureBudgetGraceFlag != nil {
		failureBudgetGrace, _ := cmd.Flags().GetDuration(flagFailureBudgetGrace)
		if failureBudgetGrace < 0 {
			return errors.New("--failure-budget-grace must be greater than or equal to zero")
		}
		if failureBudgetGrace%time.Second != 0 {
			return errors.New("--failure-budget-grace must be a whole number of seconds")
		}
		if failureBudgetGraceFlag.Changed &&
			(maxFailurePercentFlag == nil || !maxFailurePercentFlag.Changed || maxFailurePercent <= 0) {
			return errors.New("--failure-budget-grace requires a positive --max-failure-percent")
		}
	}
	if verificationTimeoutFlag != nil {
		verificationTimeout, _ := cmd.Flags().GetDuration(flagVerificationTimeout)
		if verificationTimeout <= 0 {
			return errors.New("--verification-timeout must be greater than zero")
		}
		if verificationTimeout%time.Millisecond != 0 {
			return errors.New("--verification-timeout must use whole milliseconds")
		}
	}
	if autoTerminate, _ := cmd.Flags().GetInt("auto-terminate-seconds"); autoTerminate > 0 {
		return errors.New("standalone DELETE does not support --auto-terminate-seconds; use --duration and provide enough live inventory for the full interval")
	}
	batchSize := scenario.DefaultDeleteBatchSize
	if batchFlag != nil {
		batchSize, _ = cmd.Flags().GetInt(flagDeleteBatchSize)
	}
	if batchSize < scenario.MinDeleteBatchSize || batchSize > scenario.MaxDeleteBatchSize {
		return fmt.Errorf("--%s must be between %d and %d", flagDeleteBatchSize,
			scenario.MinDeleteBatchSize, scenario.MaxDeleteBatchSize)
	}
	itemsFile := ""
	if flag := cmd.Flags().Lookup("items-file"); flag != nil {
		itemsFile, _ = cmd.Flags().GetString("items-file")
	}
	deleteExisting := false
	if deleteExistingFlag != nil {
		deleteExisting, _ = cmd.Flags().GetBool(flagDeleteExisting)
	}
	allowEmptyPrefix := false
	if allowEmptyPrefixFlag != nil {
		allowEmptyPrefix, _ = cmd.Flags().GetBool(flagAllowEmptyPrefix)
	}
	if strings.TrimSpace(itemsFile) != "" && deleteExisting {
		return errors.New("DELETE --items-file and --delete-existing are mutually exclusive source modes")
	}
	if allowEmptyPrefix && !deleteExisting {
		return errors.New("DELETE --allow-empty-prefix requires --delete-existing")
	}
	if deleteExisting {
		cleanup, _ := cmd.Flags().GetBool("cleanup")
		if cleanup {
			return errors.New("DELETE --delete-existing cannot be used with --cleanup because SPT did not create those objects")
		}
		prefixFlag := cmd.Flags().Lookup("prefix")
		if prefixFlag == nil || !prefixFlag.Changed {
			return errors.New("DELETE --delete-existing requires an explicit --prefix; use --prefix='' with --allow-empty-prefix only for intentional whole-bucket selection")
		}
		prefix, _ := cmd.Flags().GetString("prefix")
		if prefix == "" && !allowEmptyPrefix {
			return errors.New("DELETE whole-bucket selection requires both --prefix='' and --allow-empty-prefix")
		}
		if strings.HasPrefix(prefix, "/") {
			return errors.New("DELETE existing-prefix --prefix must not start with '/' because S3 LIST removes that slash")
		}
		return nil
	}
	if strings.TrimSpace(itemsFile) == "" {
		duration, _ := cmd.Flags().GetString("duration")
		if strings.TrimSpace(duration) != "" {
			seedObjects, _ := cmd.Flags().GetInt("seed-objects")
			if seedObjects <= 0 {
				return errors.New("DELETE duration mode requires --seed-objects to be greater than zero")
			}
		}
		return nil
	}
	prefix, _ := cmd.Flags().GetString("prefix")
	if strings.TrimSpace(prefix) != "" {
		return errors.New("DELETE --items-file cannot be combined with --prefix")
	}
	cleanup, _ := cmd.Flags().GetBool("cleanup")
	if cleanup {
		return errors.New("DELETE --items-file cannot be used with --cleanup because SPT did not create those objects")
	}
	return nil
}

func validateObjectDataFlags(cmd *cobra.Command) error {
	compressibility, _ := cmd.Flags().GetFloat64("object-data-compressibility")
	if compressibility < 0.0 || compressibility > 100.0 {
		return fmt.Errorf("--object-data-compressibility must be in range [0, 100]")
	}
	return nil
}

func validateListFlagCompatibility(cmd *cobra.Command) error {
	cleanup, _ := cmd.Flags().GetBool("cleanup")
	if cleanup {
		return fmt.Errorf(ErrFlagNotSupported, "--cleanup", WorkloadTypeList)
	}

	if createPrefixFlag := cmd.Flags().Lookup(flagCreatePrefix); createPrefixFlag != nil {
		createPrefix, _ := cmd.Flags().GetBool(flagCreatePrefix)
		if createPrefix {
			return fmt.Errorf(ErrFlagNotSupported, "--create-prefix", WorkloadTypeList)
		}
	}

	return nil
}

func validateAuthVersion(cmd *cobra.Command, workloadType string) error {
	if workloadType == WorkloadTypeMock {
		return nil
	}

	authVersion, _ := cmd.Flags().GetInt("auth-version")
	if authVersion == 0 {
		authVersion = 4
	}
	if authVersion != 2 && authVersion != 4 {
		return fmt.Errorf(ErrInvalidAuthVersion, authVersion)
	}
	return nil
}

func collectNormalizedEndpoints(cmd *cobra.Command) []string {
	endpoint, _ := cmd.Flags().GetString("endpoint")
	var endpoints []string
	if f := cmd.Flags().Lookup("endpoints"); f != nil {
		endpoints, _ = cmd.Flags().GetStringSlice("endpoints")
	}

	combined := make([]string, 0, len(endpoints)+1)
	seen := make(map[string]struct{}, len(endpoints)+1)
	appendEndpoint := func(val string) {
		trimmed := strings.TrimSpace(val)
		if trimmed == "" {
			return
		}
		if _, ok := seen[trimmed]; ok {
			return
		}
		seen[trimmed] = struct{}{}
		combined = append(combined, trimmed)
	}

	appendEndpoint(endpoint)
	for _, ep := range endpoints {
		appendEndpoint(ep)
	}

	return combined
}

// validatePartSize checks that --part-size, when provided, is a valid parseable
// size and is smaller than --object-size (multipart with a single part is pointless).
// We intentionally do NOT enforce a minimum part size here — different S3-compatible
// storage systems have varying constraints, so we let the storage system reject
// invalid values at runtime rather than blocking up front. A read of an items file ignores a part
// size from SPT_PART_SIZE, so that value is not compared with --object-size.
func validatePartSize(cmd *cobra.Command, workloadType string) error {
	partSize, _ := cmd.Flags().GetString("part-size")

	mpuObjects, _ := cmd.Flags().GetInt("mpu-concurrent-objects")
	if mpuObjects < 0 {
		return fmt.Errorf("--mpu-concurrent-objects must be >= 0")
	}
	if mpuObjects > 0 && partSize == "" {
		return fmt.Errorf("--mpu-concurrent-objects can only be used when --part-size is set")
	}

	mpuParts, _ := cmd.Flags().GetInt("mpu-concurrent-parts")
	if mpuParts < 0 {
		return fmt.Errorf("--mpu-concurrent-parts must be >= 0")
	}
	if mpuParts > 0 && partSize == "" {
		return fmt.Errorf("--mpu-concurrent-parts can only be used when --part-size is set")
	}

	if partSize == "" {
		return nil
	}

	partBytes, err := sizeparse.Parse(partSize)
	if err != nil {
		return fmt.Errorf("invalid --part-size value %q: %w", partSize, err)
	}
	if partBytes <= 0 {
		return fmt.Errorf("--part-size must be a positive size (got %s)", partSize)
	}

	// If object size is set, part size must be smaller (otherwise MPU is pointless)
	objectSize, _ := cmd.Flags().GetString("object-size")
	ignoredEnvValue := workloadType == WorkloadTypeRead && ignoredPartSizeSource(cmd, workloadType) == constants.EnvPartSize
	if objectSize != "" && !ignoredEnvValue {
		objBytes, err := sizeparse.Parse(objectSize)
		if err == nil && objBytes > 0 && partBytes >= objBytes {
			return fmt.Errorf("--part-size (%s) must be smaller than --object-size (%s)", partSize, objectSize)
		}
	}

	return nil
}

package cmd

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/sizeparse"
	"github.com/spf13/cobra"
)

// envAppliedAnnotationPrefix marks cmd.Annotations entries recording which
// flags applyEnvDefaultsToRunFlags set from .env/OS env rather than an
// explicit CLI argument. pflag's FlagSet.Set() marks a flag Changed=true
// regardless of who called it, so without this, spt_run_params.json's
// captured "changed flags" can't distinguish what the user actually typed
// from what env defaults silently injected (see captureChangedFlags).
const envAppliedAnnotationPrefix = "envApplied."

// markEnvApplied records that flag's value came from an env default, not an
// explicit CLI argument.
func markEnvApplied(cmd *cobra.Command, flag, value string) {
	if cmd.Annotations == nil {
		cmd.Annotations = map[string]string{}
	}
	cmd.Annotations[envAppliedAnnotationPrefix+flag] = value
}

// applyEnvDefaultsToRunFlags injects environment-provided defaults into run flags
// when the user did not explicitly set them. This allows .env/OS env to satisfy
// required S3 settings and optional multi-host inputs.
//
// Env variables honored:
//
//	S3_ENDPOINTS (CSV) or S3_ENDPOINT (single)
//	S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKETS (CSV) or S3_BUCKET, S3_REGION
//	HOSTS (equivalent to --test-hosts)
//	SPT_INTERFACES (equivalent to --interfaces)
//	SPT_HOST_INTERFACES (equivalent to --host-interfaces, with ; between hosts)
func applyEnvDefaultsToRunFlags(cmd *cobra.Command) error {
	// setFromEnv sets a flag's value and records that it came from env, not
	// an explicit CLI argument (see markEnvApplied).
	setFromEnv := func(flag, value string) error {
		if err := cmd.Flags().Set(flag, value); err != nil {
			return err
		}
		markEnvApplied(cmd, flag, value)
		return nil
	}

	// Helper to set simple string flags if not changed
	setIf := func(flag, envKey string) error {
		if cmd.Flags().Lookup(flag) == nil || cmd.Flags().Changed(flag) {
			return nil
		}
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			return setFromEnv(flag, v)
		}
		return nil
	}

	// Prefer multi-endpoints if provided in env
	if f := cmd.Flags().Lookup("endpoints"); f != nil && !cmd.Flags().Changed("endpoints") {
		if !cmd.Flags().Changed("endpoint") {
			if v := strings.TrimSpace(os.Getenv(constants.EnvS3Endpoints)); v != "" {
				// Cobra accepts CSV for StringSlice Set
				if err := setFromEnv("endpoints", v); err != nil {
					return err
				}
			} else if v := strings.TrimSpace(os.Getenv(constants.EnvS3Endpoint)); v != "" {
				if err := setFromEnv("endpoints", v); err != nil {
					return err
				}
			}
		}
	}

	// S3 auth/bucket
	_ = setIf("access-key", "S3_ACCESS_KEY")
	_ = setIf("secret-key", "S3_SECRET_KEY")
	if err := applyBucketEnvDefaults(cmd, setIf, setFromEnv); err != nil {
		return err
	}
	_ = setIf("region", constants.EnvS3Region)

	if f := cmd.Flags().Lookup("auth-version"); f != nil && !cmd.Flags().Changed("auth-version") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvS3AuthVersion)); v != "" {
			if _, err := strconv.Atoi(v); err != nil {
				return fmt.Errorf("invalid S3_AUTH_VERSION value %q: %w", v, err)
			}
			if err := setFromEnv("auth-version", v); err != nil {
				return err
			}
		}
	}

	// Multi-host settings
	_ = setIf("test-hosts", "HOSTS")

	// Image pull behavior
	if f := cmd.Flags().Lookup(flagSkipImagePull); f != nil && !cmd.Flags().Changed(flagSkipImagePull) {
		if v := strings.TrimSpace(os.Getenv(constants.EnvSkipImagePull)); v != "" {
			if b, err := strconv.ParseBool(v); err == nil {
				if err := setFromEnv(flagSkipImagePull, strconv.FormatBool(b)); err != nil {
					return err
				}
			}
		}
	}

	// Concurrency (THREADS): allow .env/OS to set default when --threads not provided
	if f := cmd.Flags().Lookup("threads"); f != nil && !cmd.Flags().Changed("threads") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvThreads)); v != "" {
			if _, err := strconv.Atoi(v); err != nil {
				return fmt.Errorf("invalid THREADS value %q: %w", v, err)
			}
			if err := setFromEnv("threads", v); err != nil {
				return err
			}
		}
	}

	// RDMA opt-in: --use-rdma flag or SPT_RDMA env var
	if f := cmd.Flags().Lookup("use-rdma"); f != nil && !cmd.Flags().Changed("use-rdma") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvRdmaEnabled)); v != "" {
			if b, err := strconv.ParseBool(v); err == nil {
				_ = setFromEnv("use-rdma", strconv.FormatBool(b))
			}
		}
	}

	// S3 driver selection: SPT_S3_DRIVER env var (values: default, netty, aws, rdma)
	_ = setIf("s3-driver", constants.EnvS3Driver)

	// Multipart upload part size (accepts humanized sizes like "64MB")
	if f := cmd.Flags().Lookup("part-size"); f != nil && !cmd.Flags().Changed("part-size") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvPartSize)); v != "" {
			if _, err := sizeparse.Parse(v); err != nil {
				return fmt.Errorf("invalid %s value %q: %w", constants.EnvPartSize, v, err)
			}
			_ = setFromEnv("part-size", v)
		}
	}

	// Engine VT parallelism: --service-threads or SPT_SERVICE_THREADS
	if f := cmd.Flags().Lookup("service-threads"); f != nil && !cmd.Flags().Changed("service-threads") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvServiceThreads)); v != "" {
			if _, err := strconv.Atoi(v); err != nil {
				return fmt.Errorf("invalid %s value %q: %w", constants.EnvServiceThreads, v, err)
			}
			if err := setFromEnv("service-threads", v); err != nil {
				return err
			}
		}
	}

	// Advanced engine config overrides. Multiple env values are separated by semicolons or newlines.
	if f := cmd.Flags().Lookup(flagEngineOverride); f != nil && !cmd.Flags().Changed(flagEngineOverride) {
		if v := strings.TrimSpace(os.Getenv(constants.EnvEngineOverrides)); v != "" {
			overrides := splitEngineOverridesEnv(v)
			for _, override := range overrides {
				if err := cmd.Flags().Set(flagEngineOverride, override); err != nil {
					return err
				}
			}
			if len(overrides) > 0 {
				markEnvApplied(cmd, flagEngineOverride, strings.Join(overrides, "; "))
			}
		}
	}

	_ = setIf(flagInterfaces, constants.EnvInterfaces)
	if err := applyHostInterfacesEnv(cmd); err != nil {
		return err
	}

	// RDMA string settings
	_ = setIf("rdma-local-ip", constants.EnvRdmaLocalIP)
	_ = setIf("rdma-device", constants.EnvRdmaDevice)
	_ = setIf("rdma-log-level", constants.EnvRdmaLogLevel)
	_ = setIf(flagRdmaPoolShortfall, constants.EnvRdmaPoolShortfall)

	// RDMA threshold (accepts humanized sizes like "1MB" or plain bytes "1048576")
	if f := cmd.Flags().Lookup("rdma-threshold"); f != nil && !cmd.Flags().Changed("rdma-threshold") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvRdmaThreshold)); v != "" {
			if _, err := sizeparse.Parse(v); err != nil {
				return fmt.Errorf("invalid %s value %q: %w", constants.EnvRdmaThreshold, v, err)
			}
			_ = setFromEnv("rdma-threshold", v)
		}
	}
	// RDMA timeout (milliseconds, integer only)
	if f := cmd.Flags().Lookup("rdma-timeout-ms"); f != nil && !cmd.Flags().Changed("rdma-timeout-ms") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvRdmaTimeout)); v != "" {
			if _, err := strconv.ParseInt(v, 10, 64); err != nil {
				return fmt.Errorf("invalid %s value %q: %w", constants.EnvRdmaTimeout, v, err)
			}
			_ = setFromEnv("rdma-timeout-ms", v)
		}
	}
	// RDMA copy threads (integer, at least 1)
	if f := cmd.Flags().Lookup("rdma-copy-threads"); f != nil && !cmd.Flags().Changed("rdma-copy-threads") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvRdmaCopyThreads)); v != "" {
			if n, err := strconv.Atoi(v); err != nil || n < 1 {
				return fmt.Errorf("invalid %s value %q: must be an integer of at least 1", constants.EnvRdmaCopyThreads, v)
			}
			_ = setFromEnv("rdma-copy-threads", v)
		}
	}

	// RDMA bool settings
	for flag, env := range map[string]string{
		"rdma-fallback":                   constants.EnvRdmaFallback,
		"rdma-allow-missing-bytes-header": constants.EnvRdmaAllowMissingBytesHeader,
		"rdma-buffer-pool":                constants.EnvRdmaBufferPool,
	} {
		if f := cmd.Flags().Lookup(flag); f != nil && !cmd.Flags().Changed(flag) {
			if v := strings.TrimSpace(os.Getenv(env)); v != "" {
				if b, err := strconv.ParseBool(v); err == nil {
					_ = setFromEnv(flag, strconv.FormatBool(b))
				}
			}
		}
	}

	// Checksum algorithm: SPT_CHECKSUM env var (values: crc32, crc32c, sha1, sha256, crc64-nvme)
	_ = setIf("checksum", constants.EnvChecksum)
	_ = setIf("integrity-max-console-failures", constants.EnvIntegrityMaxConsoleFails)
	_ = setIf(flagIntegrityRuntimeIdentityTier, constants.EnvIntegrityRuntimeIdentity)
	if f := cmd.Flags().Lookup(flagDeferVerification); f != nil && !cmd.Flags().Changed(flagDeferVerification) {
		if value := strings.TrimSpace(os.Getenv(constants.EnvDeferVerification)); value != "" {
			enabled, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("invalid %s value %q: %w", constants.EnvDeferVerification, value, err)
			}
			if err := setFromEnv(flagDeferVerification, strconv.FormatBool(enabled)); err != nil {
				return err
			}
		}
	}

	// Object data shaping
	if f := cmd.Flags().Lookup("object-data-compressibility"); f != nil && !cmd.Flags().Changed("object-data-compressibility") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvObjectDataCompressibility)); v != "" {
			if _, err := strconv.ParseFloat(v, 64); err != nil {
				return fmt.Errorf("invalid %s value %q: %w", constants.EnvObjectDataCompressibility, v, err)
			}
			if err := setFromEnv("object-data-compressibility", v); err != nil {
				return err
			}
		}
	}
	if f := cmd.Flags().Lookup("object-data-dedupable"); f != nil && !cmd.Flags().Changed("object-data-dedupable") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvObjectDataDedupable)); v != "" {
			if b, err := strconv.ParseBool(v); err == nil {
				if err := setFromEnv("object-data-dedupable", strconv.FormatBool(b)); err != nil {
					return err
				}
			}
		}
	}
	if err := setIf(flagObjectDataDedupeRatio, constants.EnvObjectDataDedupeRatio); err != nil {
		return err
	}
	if err := setIf(flagObjectDataDedupeUnit, constants.EnvObjectDataDedupeUnit); err != nil {
		return err
	}
	if err := setIf(flagObjectDataDedupeSalt, constants.EnvObjectDataDedupeSalt); err != nil {
		return err
	}

	return nil
}

// applyBucketEnvDefaults applies S3_BUCKETS and S3_BUCKET. An explicit --buckets or --buckets-file
// suppresses both. An explicit --bucket or --bucket-count suppresses S3_BUCKETS, and S3_BUCKET then
// still supplies a missing --bucket, the generated set's base. When only the environment names
// buckets, S3_BUCKETS wins over S3_BUCKET, with one line saying so. A command without --buckets,
// such as replay, reads S3_BUCKET alone.
func applyBucketEnvDefaults(cmd *cobra.Command, setIf func(flag, envKey string) error,
	setFromEnv func(flag, value string) error) error {
	flags := cmd.Flags()
	if flags.Changed(flagBuckets) || flags.Changed(flagBucketsFile) {
		return nil
	}
	buckets := strings.TrimSpace(os.Getenv(constants.EnvS3Buckets))
	if buckets == "" || flags.Lookup(flagBuckets) == nil || flags.Changed("bucket") || flags.Changed(flagBucketCount) {
		_ = setIf("bucket", constants.EnvS3Bucket)
		return nil
	}
	if err := setFromEnv(flagBuckets, buckets); err != nil {
		return fmt.Errorf("invalid %s value %q: %w", constants.EnvS3Buckets, buckets, err)
	}
	if strings.TrimSpace(os.Getenv(constants.EnvS3Bucket)) != "" {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "Using %s for the target buckets; %s is ignored\n",
			constants.EnvS3Buckets, constants.EnvS3Bucket)
	}
	return nil
}

func splitEngineOverridesEnv(value string) []string {
	fields := strings.FieldsFunc(value, func(r rune) bool {
		return r == ';' || r == '\n' || r == '\r'
	})
	overrides := make([]string, 0, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field != "" {
			overrides = append(overrides, field)
		}
	}
	return overrides
}

// applyEnvHostsDefault injects HOSTS env into a command's --test-hosts when not provided.
func applyEnvHostsDefault(cmd *cobra.Command) error {
	if !cmd.Flags().Changed("test-hosts") {
		if v := strings.TrimSpace(os.Getenv("HOSTS")); v != "" {
			if err := cmd.Flags().Set("test-hosts", v); err != nil {
				return err
			}
		}
	}
	return nil
}

// applyEnvDefaultsToVerifyFlags injects HOSTS env into verify flags when not provided, and
// SPT_INTERFACES. With a NIC set it also injects the run's S3_ENDPOINTS or S3_ENDPOINT, and THREADS.
func applyEnvDefaultsToVerifyFlags(cmd *cobra.Command) error {
	if err := applyEnvHostsDefault(cmd); err != nil {
		return err
	}

	if !cmd.Flags().Changed(flagInterfaces) {
		if v := strings.TrimSpace(os.Getenv(constants.EnvInterfaces)); v != "" {
			if err := cmd.Flags().Set(flagInterfaces, v); err != nil {
				return err
			}
		}
	}
	if err := applyHostInterfacesEnv(cmd); err != nil {
		return err
	}
	// Listing NICs needs no endpoints or concurrency, so their variables are read only for a plan.
	interfaces, _ := cmd.Flags().GetString(flagInterfaces)
	hostOverrides, _ := cmd.Flags().GetStringArray(flagHostInterfaces)
	if strings.TrimSpace(interfaces) != "" || len(hostOverrides) > 0 {
		if err := applyNicPlanEnvDefaults(cmd); err != nil {
			return err
		}
	}

	// RDMA opt-in for verify
	if f := cmd.Flags().Lookup("use-rdma"); f != nil && !cmd.Flags().Changed("use-rdma") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvRdmaEnabled)); v != "" {
			if b, err := strconv.ParseBool(v); err == nil {
				_ = cmd.Flags().Set("use-rdma", strconv.FormatBool(b))
			}
		}
	}

	return nil
}

// applyNicPlanEnvDefaults injects the endpoints and THREADS a verify NIC plan uses, as a run reads them.
func applyNicPlanEnvDefaults(cmd *cobra.Command) error {
	if !cmd.Flags().Changed("endpoints") {
		endpoints := strings.TrimSpace(os.Getenv(constants.EnvS3Endpoints))
		if endpoints == "" {
			endpoints = strings.TrimSpace(os.Getenv(constants.EnvS3Endpoint))
		}
		if endpoints != "" {
			if err := cmd.Flags().Set("endpoints", endpoints); err != nil {
				return err
			}
		}
	}
	if !cmd.Flags().Changed("threads") {
		if v := strings.TrimSpace(os.Getenv(constants.EnvThreads)); v != "" {
			if _, err := strconv.Atoi(v); err != nil {
				return fmt.Errorf("invalid THREADS value %q: %w", v, err)
			}
			if err := cmd.Flags().Set("threads", v); err != nil {
				return err
			}
		}
	}
	return nil
}

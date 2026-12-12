package cmd

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
	"github.com/dell/storage-performance-tool/cli/internal/sizeparse"
	"github.com/spf13/cobra"
)

const (
	flagObjectDataDedupeRatio = "object-data-dedupe-ratio"
	flagObjectDataDedupeUnit  = "object-data-dedupe-unit"
	flagObjectDataDedupeSalt  = "object-data-dedupe-salt"
	flagObjectDataDedupable   = "object-data-dedupable"
)

// dedupeFlags is what the user asked for: the effective values after env defaults, and which of
// them the user typed on the command line (not from the environment).
type dedupeFlags struct {
	ratio, unit, salt string
	ratioGiven        bool
	unitGiven         bool
	saltGiven         bool

	dedupable      bool
	dedupableGiven bool
	dedupableEnv   bool

	// layerOverridden is set when --engine-override gives the layer size, so the 4 MiB unit bound
	// is the engine's to check.
	layerOverridden bool
}

// dedupeSettings is the resolved target ratio and the dedupable value a run uses.
type dedupeSettings struct {
	ratio     float64
	unit      string
	salt      string
	dedupable bool
	// notice names an environment setting that was ignored, or is empty.
	notice string
}

// resolveDedupeSettings applies the §11.2 rules. newSalt draws a salt only when the ratio is active
// and no salt is given; the caller draws it once per run.
func resolveDedupeSettings(in dedupeFlags, newSalt func() (uint64, error)) (dedupeSettings, error) {
	out := dedupeSettings{dedupable: in.dedupable}
	ratio := 0.0
	if in.ratio != "" {
		var err error
		ratio, err = scenario.ParseDedupeRatio(in.ratio)
		if err != nil {
			return out, fmt.Errorf("invalid --%s value: %w", flagObjectDataDedupeRatio, err)
		}
	}

	if ratio > 0 && !in.ratioGiven && in.dedupableGiven {
		out.notice = fmt.Sprintf("Ignoring %s, %s and %s: --%s is set",
			constants.EnvObjectDataDedupeRatio, constants.EnvObjectDataDedupeUnit,
			constants.EnvObjectDataDedupeSalt, flagObjectDataDedupable)
		ratio = 0
	}
	if ratio > 0 && in.ratioGiven && in.dedupableGiven {
		return out, fmt.Errorf("--%s cannot be combined with --%s", flagObjectDataDedupable, flagObjectDataDedupeRatio)
	}
	if ratio > 0 && !in.ratioGiven && !in.dedupableGiven && in.dedupableEnv {
		return out, fmt.Errorf("%s cannot be combined with %s; unset one of them or set --%s",
			constants.EnvObjectDataDedupable, constants.EnvObjectDataDedupeRatio, flagObjectDataDedupeRatio)
	}

	if ratio == 0 {
		if in.unitGiven || in.saltGiven {
			return out, fmt.Errorf("--%s and --%s need an active --%s",
				flagObjectDataDedupeUnit, flagObjectDataDedupeSalt, flagObjectDataDedupeRatio)
		}
		return out, nil
	}

	maxUnit := int64(scenario.DedupeUnitMaxDefault)
	if in.layerOverridden {
		maxUnit = scenario.DedupeUnitMaxNoLayer
	}
	unit := scenario.DedupeUnitDefault
	if in.unit != "" {
		bytes, err := scenario.ParseDedupeUnit(in.unit, maxUnit)
		if err != nil {
			return out, fmt.Errorf("invalid --%s value: %w", flagObjectDataDedupeUnit, err)
		}
		unit = scenario.FormatDedupeUnit(bytes)
	}

	salt := ""
	if in.salt != "" {
		value, err := scenario.ParseDedupeSalt(in.salt)
		if err != nil {
			return out, fmt.Errorf("invalid --%s value: %w", flagObjectDataDedupeSalt, err)
		}
		salt = scenario.FormatDedupeSalt(value)
	} else {
		drawn, err := newSalt()
		if err != nil {
			return out, fmt.Errorf("drawing the dedupe salt: %w", err)
		}
		salt = scenario.FormatDedupeSalt(drawn)
	}

	out.ratio = ratio
	out.unit = unit
	out.salt = salt
	out.dedupable = true
	return out, nil
}

// validateDedupeEnv refuses a malformed environment value even when a command-line value overrides it.
func validateDedupeEnv(maxUnit int64) error {
	if raw := envValue(constants.EnvObjectDataDedupeRatio); raw != "" {
		if _, err := scenario.ParseDedupeRatio(raw); err != nil {
			return fmt.Errorf("invalid %s value: %w", constants.EnvObjectDataDedupeRatio, err)
		}
	}
	if raw := envValue(constants.EnvObjectDataDedupeUnit); raw != "" {
		if _, err := scenario.ParseDedupeUnit(raw, maxUnit); err != nil {
			return fmt.Errorf("invalid %s value: %w", constants.EnvObjectDataDedupeUnit, err)
		}
	}
	if raw := envValue(constants.EnvObjectDataDedupeSalt); raw != "" {
		if _, err := scenario.ParseDedupeSalt(raw); err != nil {
			return fmt.Errorf("invalid %s value: %w", constants.EnvObjectDataDedupeSalt, err)
		}
	}
	return nil
}

// randomDedupeSalt draws a run salt from crypto/rand.
func randomDedupeSalt() (uint64, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, fmt.Errorf("crypto/rand: %w", err)
	}
	return binary.BigEndian.Uint64(buf[:]), nil
}

// resolveRunDedupe sets the target ratio, unit, salt and dedupable value on a run's params. It runs
// once per run from buildScenarioParams, so the salt is drawn once for every artifact and phase.
func resolveRunDedupe(cmd *cobra.Command, params *scenario.Params) error {
	overrides, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	layerOverridden := false
	for _, override := range overrides {
		if scenario.EngineOverrideSets(override, "item", "data", "input", "layer", "size") {
			layerOverridden = true
		}
	}
	maxUnit := int64(scenario.DedupeUnitMaxDefault)
	if layerOverridden {
		maxUnit = scenario.DedupeUnitMaxNoLayer
	}
	if err := validateDedupeEnv(maxUnit); err != nil {
		return err
	}

	ratio, _ := cmd.Flags().GetString(flagObjectDataDedupeRatio)
	unit, _ := cmd.Flags().GetString(flagObjectDataDedupeUnit)
	salt, _ := cmd.Flags().GetString(flagObjectDataDedupeSalt)
	dedupable, _ := cmd.Flags().GetBool(flagObjectDataDedupable)
	settings, err := resolveDedupeSettings(dedupeFlags{
		ratio:           ratio,
		unit:            unit,
		salt:            salt,
		ratioGiven:      flagGiven(cmd, flagObjectDataDedupeRatio),
		unitGiven:       flagGiven(cmd, flagObjectDataDedupeUnit),
		saltGiven:       flagGiven(cmd, flagObjectDataDedupeSalt),
		dedupable:       dedupable,
		dedupableGiven:  flagGiven(cmd, flagObjectDataDedupable),
		dedupableEnv:    flagFromEnv(cmd, flagObjectDataDedupable),
		layerOverridden: layerOverridden,
	}, randomDedupeSalt)
	if err != nil {
		return err
	}
	if settings.notice != "" {
		_, _ = fmt.Fprintln(cmd.ErrOrStderr(), settings.notice)
	}
	params.ObjectDataDedupable = settings.dedupable
	params.ObjectDataDedupeRatio = settings.ratio
	params.ObjectDataDedupeUnit = settings.unit
	params.ObjectDataDedupeSalt = settings.salt
	return nil
}

// writeDedupePartSizeWarning warns when an active ratio's part size is not a multiple of its unit.
// params.PartSize is empty for a run that ignores the part size, so those runs get no warning.
func writeDedupePartSizeWarning(output io.Writer, params scenario.Params) {
	if params.ObjectDataDedupeRatio == 0 || params.PartSize == "" {
		return
	}
	partSize, err := sizeparse.Parse(params.PartSize)
	if err != nil {
		return
	}
	unit, err := sizeparse.Parse(params.ObjectDataDedupeUnit)
	if err != nil || unit <= 0 || partSize%unit == 0 {
		return
	}
	_, _ = fmt.Fprintf(output, "Warning: part size %s is not a multiple of the dedupe unit %s; the target dedupe ratio holds only when the part size is a multiple of the unit\n",
		params.PartSize, params.ObjectDataDedupeUnit)
}

// envValue returns an environment variable with surrounding space trimmed.
func envValue(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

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

// envRatioIgnored reports whether an environment ratio yields to an explicit --object-data-dedupable.
func envRatioIgnored(in dedupeFlags, ratio float64) bool {
	return ratio > 0 && !in.ratioGiven && in.dedupableGiven
}

func envRatioIgnoredNotice() string {
	return fmt.Sprintf("Ignoring %s, %s and %s: --%s is set",
		constants.EnvObjectDataDedupeRatio, constants.EnvObjectDataDedupeUnit,
		constants.EnvObjectDataDedupeSalt, flagObjectDataDedupable)
}

// refuseEmptyDedupeValues refuses a flag given with an empty value, even when an environment value
// would otherwise apply.
func refuseEmptyDedupeValues(in dedupeFlags) error {
	if in.ratioGiven && in.ratio == "" {
		return fmt.Errorf("invalid --%s value: the value is empty", flagObjectDataDedupeRatio)
	}
	if in.unitGiven && in.unit == "" {
		return fmt.Errorf("invalid --%s value: the value is empty", flagObjectDataDedupeUnit)
	}
	if in.saltGiven && in.salt == "" {
		return fmt.Errorf("invalid --%s value: the value is empty", flagObjectDataDedupeSalt)
	}
	return nil
}

// parseDedupeSaltValue reads a run salt and refuses 0, which the engine treats as no salt.
func parseDedupeSaltValue(raw string) (uint64, error) {
	value, err := scenario.ParseDedupeSalt(raw)
	if err != nil {
		return 0, err
	}
	if value == 0 {
		return 0, fmt.Errorf("salt 0 means no salt; give a nonzero salt or omit it to draw one")
	}
	return value, nil
}

// resolveDedupeSettings applies the §11.2 rules. newSalt draws a salt only when the ratio is active
// and no salt is given; the caller draws it once per run.
func resolveDedupeSettings(in dedupeFlags, newSalt func() (uint64, error)) (dedupeSettings, error) {
	out := dedupeSettings{dedupable: in.dedupable}
	if err := refuseEmptyDedupeValues(in); err != nil {
		return out, err
	}
	ratio := 0.0
	if in.ratio != "" {
		var err error
		ratio, err = scenario.ParseDedupeRatio(in.ratio)
		if err != nil {
			return out, fmt.Errorf("invalid --%s value: %w", flagObjectDataDedupeRatio, err)
		}
	}

	if envRatioIgnored(in, ratio) {
		out.notice = envRatioIgnoredNotice()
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

	unit := scenario.DedupeUnitDefault
	if in.unit != "" {
		bytes, err := scenario.ParseDedupeUnit(in.unit, dedupeUnitMax(in.layerOverridden))
		if err != nil {
			return out, fmt.Errorf("invalid --%s value: %w", flagObjectDataDedupeUnit, err)
		}
		unit = scenario.FormatDedupeUnit(bytes)
	}

	salt := ""
	if in.salt != "" {
		value, err := parseDedupeSaltValue(in.salt)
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

// dedupeUnitMax is the largest unit a run accepts: the default layer size bounds it unless
// --engine-override sets the layer size.
func dedupeUnitMax(layerOverridden bool) int64 {
	if layerOverridden {
		return scenario.DedupeUnitMaxNoLayer
	}
	return int64(scenario.DedupeUnitMaxDefault)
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
		if _, err := parseDedupeSaltValue(raw); err != nil {
			return fmt.Errorf("invalid %s value: %w", constants.EnvObjectDataDedupeSalt, err)
		}
	}
	return nil
}

// randomDedupeSalt draws a nonzero run salt from crypto/rand; 0 means no salt to the engine.
func randomDedupeSalt() (uint64, error) {
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, fmt.Errorf("crypto/rand: %w", err)
		}
		if salt := binary.BigEndian.Uint64(buf[:]); salt != 0 {
			return salt, nil
		}
	}
}

// dedupeFlagsFromCmd reads the target-ratio flags of a run command.
func dedupeFlagsFromCmd(cmd *cobra.Command) dedupeFlags {
	overrides, _ := cmd.Flags().GetStringArray(flagEngineOverride)
	layerOverridden := false
	for _, override := range overrides {
		if scenario.EngineOverrideSets(override, "item", "data", "input", "layer", "size") {
			layerOverridden = true
		}
	}
	ratio, _ := cmd.Flags().GetString(flagObjectDataDedupeRatio)
	unit, _ := cmd.Flags().GetString(flagObjectDataDedupeUnit)
	salt, _ := cmd.Flags().GetString(flagObjectDataDedupeSalt)
	dedupable, _ := cmd.Flags().GetBool(flagObjectDataDedupable)
	return dedupeFlags{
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
	}
}

// resolveRunDedupe sets the target ratio, unit, salt and dedupable value on a run's params. It runs
// once per run from buildScenarioParams, so the salt is drawn once for every artifact and phase.
func resolveRunDedupe(cmd *cobra.Command, params *scenario.Params) error {
	in := dedupeFlagsFromCmd(cmd)
	if err := validateDedupeEnv(dedupeUnitMax(in.layerOverridden)); err != nil {
		return err
	}
	settings, err := resolveDedupeSettings(in, randomDedupeSalt)
	if err != nil {
		return err
	}
	params.ObjectDataDedupable = settings.dedupable
	params.ObjectDataDedupeRatio = settings.ratio
	params.ObjectDataDedupeUnit = settings.unit
	params.ObjectDataDedupeSalt = settings.salt
	return nil
}

// writeDedupeEnvNotice names an environment ratio that an explicit --object-data-dedupable ignored.
// It runs with the other warnings, after every argument is validated.
func writeDedupeEnvNotice(output io.Writer, cmd *cobra.Command) {
	in := dedupeFlagsFromCmd(cmd)
	ratio, err := scenario.ParseDedupeRatio(in.ratio)
	if err != nil || !envRatioIgnored(in, ratio) {
		return
	}
	_, _ = fmt.Fprintln(output, envRatioIgnoredNotice())
}

// writeDedupePartSizeWarning warns when an active ratio's part size is not a multiple of its unit.
// params.PartSize is empty for a run that ignores the part size, so those runs get no warning.
func writeDedupePartSizeWarning(output io.Writer, params scenario.Params) {
	shape := effectiveDedupe(params)
	if shape.Ratio == 0 || params.PartSize == "" {
		return
	}
	partSize, err := sizeparse.Parse(params.PartSize)
	if err != nil {
		return
	}
	unit, err := sizeparse.Parse(shape.Unit)
	if err != nil || unit <= 0 || partSize%unit == 0 {
		return
	}
	_, _ = fmt.Fprintf(output, "Warning: part size %s is not a multiple of the dedupe unit %s; arrays that align each part separately see a lower dedupe ratio\n",
		params.PartSize, shape.Unit)
}

// recordEffectiveDedupe records the dedupe shape the engine receives when an engine override
// changed the one the flags resolved to. A defaults error is left for the scenario build to report.
func recordEffectiveDedupe(params *scenario.Params) {
	params.ObjectDataDedupeEffective = nil
	if len(params.EngineOverrides) == 0 {
		return
	}
	effective, err := scenario.EffectiveDedupe(*params)
	if err != nil || effective == scenario.RequestedDedupe(*params) {
		return
	}
	params.ObjectDataDedupeEffective = &effective
}

// effectiveDedupe is the dedupe shape the engine receives.
func effectiveDedupe(params scenario.Params) scenario.DedupeShape {
	if params.ObjectDataDedupeEffective != nil {
		return *params.ObjectDataDedupeEffective
	}
	return scenario.RequestedDedupe(params)
}

// describeDedupe names a dedupe shape for a warning or the selected options.
func describeDedupe(shape scenario.DedupeShape) string {
	if shape.Ratio <= 0 {
		return "no ratio"
	}
	salt := shape.Salt
	if salt == scenario.FormatDedupeSalt(0) {
		salt = "drawn by the engine"
	}
	return fmt.Sprintf("ratio %g, unit %s, salt %s", shape.Ratio, shape.Unit, salt)
}

// writeDedupeOverrideWarning warns when an engine override changed the dedupe shape the flags set.
// The run still starts with the engine's shape; spt_run_params.json records both.
func writeDedupeOverrideWarning(output io.Writer, params scenario.Params) {
	if params.ObjectDataDedupeEffective == nil {
		return
	}
	_, _ = fmt.Fprintf(output, "Warning: --engine-override changes the target dedupe settings: the flags give %s, the engine gets %s\n",
		describeDedupe(scenario.RequestedDedupe(params)), describeDedupe(*params.ObjectDataDedupeEffective))
}

// envValue returns an environment variable with surrounding space trimmed.
func envValue(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

package scenario

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/dell/storage-performance-tool/cli/internal/sizeparse"
)

const (
	// DedupeRatioMax is the largest target dedupe ratio the engine accepts.
	DedupeRatioMax = 10000.0
	// DedupeUnitDefault is the block unit used when a ratio is active and no unit is given.
	DedupeUnitDefault = "128KiB"

	dedupeUnitMin = 4 * 1024
	// DedupeUnitMaxDefault is the largest unit when the layer size is the engine default.
	DedupeUnitMaxDefault = 4 * 1024 * 1024
	// DedupeUnitMaxNoLayer bounds the unit when --engine-override sets the layer size; the engine checks the exact bound.
	DedupeUnitMaxNoLayer = int64(1) << 62
)

var dedupeRatioNumber = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

// ParseDedupeRatio reads N or N:1. A literal 0 is off and returns 0; any other value must be a
// finite decimal from 1 to DedupeRatioMax.
func ParseDedupeRatio(raw string) (float64, error) {
	if raw == "0" {
		return 0, nil
	}
	number := raw
	if i := strings.Index(raw, ":"); i >= 0 {
		if raw[i+1:] != "1" {
			return 0, fmt.Errorf("the ratio must be N or N:1, got %q", raw)
		}
		number = raw[:i]
	}
	if !dedupeRatioNumber.MatchString(number) {
		return 0, fmt.Errorf("the ratio must be N or N:1 with N a plain decimal, got %q", raw)
	}
	value, err := strconv.ParseFloat(number, 64)
	if err != nil || value < 1 || value > DedupeRatioMax {
		return 0, fmt.Errorf("the ratio must be 0 (off) or from 1 to %g, got %q", DedupeRatioMax, raw)
	}
	return value, nil
}

// ParseDedupeUnit reads a block unit such as 128KiB or 128 KiB, a power of two from 4 KiB to maxBytes.
func ParseDedupeUnit(raw string, maxBytes int64) (int64, error) {
	size, err := sizeparse.Parse(raw)
	if err != nil {
		return 0, fmt.Errorf("the unit must be a size such as 128KiB, got %q: %w", raw, err)
	}
	if size < dedupeUnitMin || size&(size-1) != 0 || size > maxBytes {
		return 0, fmt.Errorf("the unit must be a power of two from 4KiB to %s, got %q", dedupeUnitBound(maxBytes), raw)
	}
	return size, nil
}

// dedupeUnitBound names the largest unit: the synthetic bound stands for the layer size an override sets.
func dedupeUnitBound(maxBytes int64) string {
	if maxBytes == DedupeUnitMaxNoLayer {
		return "item.data.input.layer.size"
	}
	return FormatDedupeUnit(maxBytes)
}

// FormatDedupeUnit writes a unit in the space-free IEC form the engine parses (4KiB, 128KiB, 4MiB).
func FormatDedupeUnit(bytes int64) string {
	if bytes >= 1024*1024 && bytes%(1024*1024) == 0 {
		return fmt.Sprintf("%dMiB", bytes/(1024*1024))
	}
	return fmt.Sprintf("%dKiB", bytes/1024)
}

// ParseDedupeSalt reads an unsigned 64-bit salt: 0x or 0X for hex, otherwise base 10. Octal and 0b
// are never read.
func ParseDedupeSalt(raw string) (uint64, error) {
	var (
		value uint64
		err   error
	)
	if strings.HasPrefix(raw, "0x") || strings.HasPrefix(raw, "0X") {
		value, err = strconv.ParseUint(raw[2:], 16, 64)
	} else {
		value, err = strconv.ParseUint(raw, 10, 64)
	}
	if err != nil {
		return 0, fmt.Errorf("the salt must be an unsigned 64-bit decimal or a 0x hex value, got %q", raw)
	}
	return value, nil
}

// FormatDedupeSalt writes a salt as the quoted-string form both artifacts record.
func FormatDedupeSalt(salt uint64) string {
	return fmt.Sprintf("0x%016x", salt)
}

// DedupeShape is a target dedupe ratio with its unit and salt, in the form the run parameters
// record them. An inactive ratio has an empty unit and salt; a salt of 0 means the engine draws one.
type DedupeShape struct {
	Ratio float64 `json:",omitempty"`
	Unit  string  `json:",omitempty"`
	Salt  string  `json:",omitempty"`
}

// RequestedDedupe is the dedupe shape the flags and environment resolved to.
func RequestedDedupe(params Params) DedupeShape {
	return DedupeShape{Ratio: params.ObjectDataDedupeRatio, Unit: params.ObjectDataDedupeUnit, Salt: params.ObjectDataDedupeSalt}
}

// EffectiveDedupe is the dedupe shape the engine receives: item.data.dedupe of the generated
// defaults after every engine override, including one that replaces item.data or item as a whole.
// A missing key takes the engine default: no ratio, the default unit and a drawn salt.
func EffectiveDedupe(params Params) (DedupeShape, error) {
	root, err := EffectiveDefaults(params)
	if err != nil {
		return DedupeShape{}, err
	}
	dedupe := root
	for _, key := range []string{"item", "data", "dedupe"} {
		next, _ := dedupe[key].(map[string]any)
		dedupe = next
	}
	ratio := 0.0
	if raw, ok := dedupe["ratio"]; ok && raw != nil {
		if ratio, err = strconv.ParseFloat(fmt.Sprint(raw), 64); err != nil {
			return DedupeShape{}, fmt.Errorf("item.data.dedupe.ratio is not a number: %w", err)
		}
	}
	if ratio <= 0 {
		return DedupeShape{}, nil
	}
	shape := DedupeShape{Ratio: ratio, Unit: DedupeUnitDefault, Salt: FormatDedupeSalt(0)}
	if raw, ok := dedupe["unit"]; ok && raw != nil {
		shape.Unit = fmt.Sprint(raw)
		if size, err := sizeparse.Parse(shape.Unit); err == nil && size%1024 == 0 {
			shape.Unit = FormatDedupeUnit(size)
		}
	}
	if raw, ok := dedupe["salt"]; ok && raw != nil {
		shape.Salt = fmt.Sprint(raw)
		if salt, err := ParseDedupeSalt(shape.Salt); err == nil {
			shape.Salt = FormatDedupeSalt(salt)
		}
	}
	return shape, nil
}

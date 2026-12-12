package cmd

import (
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
)

func TestValidateDedupeEnvRefusesSaltZero(t *testing.T) {
	t.Setenv(constants.EnvObjectDataDedupeSalt, "0")
	err := validateDedupeEnv(dedupeUnitMax(false))
	if err == nil || !strings.Contains(err.Error(), constants.EnvObjectDataDedupeSalt) ||
		!strings.Contains(err.Error(), "salt 0 means no salt") {
		t.Fatalf("validateDedupeEnv with %s=0 = %v; want a refusal naming the variable", constants.EnvObjectDataDedupeSalt, err)
	}
}

func TestDedupeUnitBoundFollowsTheLayerOverride(t *testing.T) {
	in := dedupeFlags{ratio: "3", ratioGiven: true, unit: "8MiB", unitGiven: true, dedupable: true, layerOverridden: true}
	_, err := resolveDedupeSettings(in, fixedDedupeSalt)
	if err != nil {
		t.Fatalf("8MiB with a layer override is accepted; got %v", err)
	}
	in.layerOverridden = false
	_, err = resolveDedupeSettings(in, fixedDedupeSalt)
	if err == nil || !strings.Contains(err.Error(), "4MiB") || strings.Contains(err.Error(), "layer.size") {
		t.Fatalf("8MiB without an override = %v; want the 4MiB bound", err)
	}
}

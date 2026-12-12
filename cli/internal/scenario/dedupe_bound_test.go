package scenario

import (
	"strings"
	"testing"
)

func TestParseDedupeUnitNamesTheLayerSizeForTheSyntheticBound(t *testing.T) {
	_, err := ParseDedupeUnit("6KiB", DedupeUnitMaxNoLayer)
	if err == nil || !strings.Contains(err.Error(), "from 4KiB to item.data.input.layer.size") {
		t.Fatalf("ParseDedupeUnit with the layer bound = %v; want the layer size named", err)
	}
	_, err = ParseDedupeUnit("6KiB", DedupeUnitMaxDefault)
	if err == nil || !strings.Contains(err.Error(), "from 4KiB to 4MiB") {
		t.Fatalf("ParseDedupeUnit with the default bound = %v; want 4MiB", err)
	}
}

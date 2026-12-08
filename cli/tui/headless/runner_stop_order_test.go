package headless

import (
	"context"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/tui"
)

func TestMultiHostRunStopsPollingBeforeItsContainers(t *testing.T) {
	var order []string
	originalPolling, originalContainers := stopPolling, stopContainers
	t.Cleanup(func() {
		stopPolling, stopContainers = originalPolling, originalContainers
	})
	stopPolling = func(*tui.MultiHostTestOrchestrator) { order = append(order, "polling") }
	stopContainers = func(context.Context, *tui.MultiHostOrchestrator) error {
		order = append(order, "containers")
		return nil
	}

	runner := &MultiHostHeadlessRunner{}
	if _, err := runner.stopPollingThenContainers(context.Background(), tui.NewMultiHostTestOrchestrator(nil)); err != nil {
		t.Fatalf("stopPollingThenContainers() error = %v", err)
	}
	if got := strings.Join(order, ","); got != "polling,containers" {
		t.Fatalf("stop order = %q, want polling before the containers' stop", got)
	}
}

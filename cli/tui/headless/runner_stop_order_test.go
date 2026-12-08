package headless

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/tui"
)

func TestMultiHostRunStopsPollingBeforeItsContainers(t *testing.T) {
	var order []string
	polledFailure := errors.New("polling recorded a failure")
	originalPolling, originalCompletion, originalContainers := stopPolling, readCompletion, stopContainers
	t.Cleanup(func() {
		stopPolling, readCompletion, stopContainers = originalPolling, originalCompletion, originalContainers
	})
	stopPolling = func(*tui.MultiHostTestOrchestrator) {
		order = append(order, "polling")
	}
	readCompletion = func(*tui.MultiHostTestOrchestrator) error {
		order = append(order, "completion")
		return polledFailure
	}
	stopContainers = func(context.Context, *tui.MultiHostOrchestrator) error {
		order = append(order, "containers")
		return nil
	}

	runner := &MultiHostHeadlessRunner{}
	completionErr, stopErr := runner.stopPollingThenContainers(context.Background(), tui.NewMultiHostTestOrchestrator(nil))
	if stopErr != nil {
		t.Fatalf("stopPollingThenContainers() stop error = %v", stopErr)
	}
	if got := strings.Join(order, ","); got != "polling,completion,containers" {
		t.Fatalf("stop order = %q, want polling, completion read, then the containers' stop", got)
	}
	if !errors.Is(completionErr, polledFailure) {
		t.Fatalf("completion error = %v, want the failure read after polling stopped", completionErr)
	}
}

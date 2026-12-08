package tui

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestFinishMultiHostTUIRunStopsPollingBeforeItsContainersAndReadsTheCompletionAfter(t *testing.T) {
	var order []string
	originalPolling, originalContainers := stopMultiHostTUIPolling, stopMultiHostTUIContainers
	t.Cleanup(func() {
		stopMultiHostTUIPolling, stopMultiHostTUIContainers = originalPolling, originalContainers
	})
	multiOrchestrator := NewMultiHostTestOrchestrator(nil)
	polledFailure := errors.New("polling recorded a failure")
	stopMultiHostTUIPolling = func(o *MultiHostTestOrchestrator) {
		order = append(order, "polling")
		o.recordCompletionFailure(polledFailure)
	}
	stopMultiHostTUIContainers = func(context.Context, *MultiHostOrchestrator) error {
		order = append(order, "containers")
		return nil
	}

	completionErr, stopErr := finishMultiHostTUIRun(context.Background(), &MultiHostOrchestrator{}, multiOrchestrator, LaunchHooks{})

	if got := strings.Join(order, ","); got != "polling,containers" {
		t.Fatalf("stop order = %q, want polling before the containers' stop", got)
	}
	if !errors.Is(completionErr, polledFailure) {
		t.Fatalf("completion error = %v, want the failure polling recorded before the read", completionErr)
	}
	if stopErr != nil {
		t.Fatalf("stop error = %v, want nil", stopErr)
	}
}

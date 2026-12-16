package tui

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestFinishMultiHostTUIRunStopsPollingBeforeItsContainersAndReadsTheCompletionAfter(t *testing.T) {
	var order []string
	originalPolling, originalCompletion, originalContainers := stopMultiHostTUIPolling, readMultiHostTUICompletion, stopMultiHostTUIContainers
	t.Cleanup(func() {
		stopMultiHostTUIPolling, readMultiHostTUICompletion, stopMultiHostTUIContainers = originalPolling, originalCompletion, originalContainers
	})
	multiOrchestrator := NewMultiHostTestOrchestrator(nil)
	polledFailure := errors.New("polling recorded a failure")
	stopMultiHostTUIPolling = func(o *MultiHostTestOrchestrator) {
		order = append(order, "polling")
		o.recordCompletionFailure(polledFailure)
	}
	readMultiHostTUICompletion = func(o *MultiHostTestOrchestrator) error {
		order = append(order, "completion")
		return o.CompletionError()
	}
	stopMultiHostTUIContainers = func(context.Context, *MultiHostOrchestrator) error {
		order = append(order, "containers")
		return nil
	}

	completionErr, stopErr := finishMultiHostTUIRun(context.Background(), &MultiHostOrchestrator{}, multiOrchestrator, LaunchHooks{})

	if got := strings.Join(order, ","); got != "polling,completion,containers" {
		t.Fatalf("stop order = %q, want polling, completion read, then the containers' stop", got)
	}
	if !errors.Is(completionErr, polledFailure) {
		t.Fatalf("completion error = %v, want the failure polling recorded before the read", completionErr)
	}
	if stopErr != nil {
		t.Fatalf("stop error = %v, want nil", stopErr)
	}
}

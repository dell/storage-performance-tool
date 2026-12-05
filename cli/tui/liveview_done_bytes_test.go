package tui

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/logging"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

func TestStepToMetricCarriesBytesTotalPresence(t *testing.T) {
	tests := []struct {
		name  string
		total *int64
		want  int64
		has   bool
	}{
		{name: "present", total: int64Ptr(5 * constants.BytesPerMiB), want: 5 * constants.BytesPerMiB, has: true},
		{name: "absent", total: nil, want: 0, has: false},
		{name: "zero", total: int64Ptr(0), want: 0, has: true},
		{name: "negative clamps to zero", total: int64Ptr(-5), want: 0, has: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			step := newTestStep()
			step.Bandwidth.BytesTotal = tt.total
			metric := stepToMetric(&step, "node", time.Unix(0, 0))
			if metric.BytesTotal != tt.want || metric.HasBytesTotal != tt.has {
				t.Fatalf("bytes total/presence = %d/%t, want %d/%t", metric.BytesTotal, metric.HasBytesTotal, tt.want, tt.has)
			}
		})
	}
}

func TestDoneMiBUsesEngineBytesTotal(t *testing.T) {
	const mib = constants.BytesPerMiB
	tests := []struct {
		name     string
		params   scenario.ScenarioParams
		metric   PerformanceMetric
		expected int64
	}{
		{
			name:     "items-file read without -o shows the bytes moved",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ItemsFile: "items.csv"},
			metric:   PerformanceMetric{SuccessCount: 10, BytesTotal: 25 * mib, HasBytesTotal: true},
			expected: 25,
		},
		{
			name:     "wrong -o shows the bytes moved, not successes times -o",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "4MiB"},
			metric:   PerformanceMetric{SuccessCount: 10, BytesTotal: 10 * mib, HasBytesTotal: true},
			expected: 10,
		},
		{
			name:     "range read shows the bytes moved",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "1MiB"},
			metric:   PerformanceMetric{SuccessCount: 80, BytesTotal: 5 * mib, HasBytesTotal: true},
			expected: 5,
		},
		{
			name:     "split read mid-object shows part progress before any success",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "8MiB"},
			metric:   PerformanceMetric{SuccessCount: 0, BytesTotal: 3 * mib, HasBytesTotal: true},
			expected: 3,
		},
		{
			name:     "cleanup delete moves no bytes",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeDelete, ObjectSize: "1MiB"},
			metric:   PerformanceMetric{SuccessCount: 40, BytesTotal: 0, HasBytesTotal: true},
			expected: 0,
		},
		{
			name:     "list keeps the success count",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeList},
			metric:   PerformanceMetric{SuccessCount: 42, BytesTotal: 7 * mib, HasBytesTotal: true},
			expected: 42,
		},
		{
			name:     "absent total keeps today's estimate",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "1MB"},
			metric:   PerformanceMetric{SuccessCount: 100},
			expected: 100,
		},
		{
			name:     "empty metric renders zero",
			params:   scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "1MiB"},
			metric:   PerformanceMetric{},
			expected: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			renderer := NewLiveViewRenderer(&tt.params)
			defer renderer.Stop()
			if got := renderer.doneMiB(&tt.metric); got != tt.expected {
				t.Errorf("doneMiB = %d, want %d", got, tt.expected)
			}
			if done, _ := renderer.transferCells(&tt.metric); done != fmt.Sprintf("%d", tt.expected) {
				t.Errorf("transferCells done = %q, want %d", done, tt.expected)
			}
		})
	}
}

func TestDoneMiBNilMetricIsZero(t *testing.T) {
	renderer := NewLiveViewRenderer(&scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "1MiB"})
	defer renderer.Stop()
	if got := renderer.doneMiB(nil); got != 0 {
		t.Fatalf("doneMiB(nil) = %d, want 0", got)
	}
}

func TestDoneMiBNegativeTotalFromEngineRendersZero(t *testing.T) {
	step := newTestStep()
	step.Bandwidth.BytesTotal = int64Ptr(-5 * constants.BytesPerMiB)
	metric := stepToMetric(&step, "node", time.Unix(0, 0))
	renderer := NewLiveViewRenderer(&scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "1MiB"})
	defer renderer.Stop()
	if got := renderer.doneMiB(metric); got != 0 {
		t.Fatalf("doneMiB = %d, want 0", got)
	}
}

func TestDoneMiBWriteSizeRangeLogsNoParseError(t *testing.T) {
	var logged lockedBuffer
	previous := logging.GetLogger()
	logging.SetLogger(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { logging.SetLogger(previous) })

	renderer := NewLiveViewRenderer(&scenario.ScenarioParams{ObjectSize: "64KiB-256KiB"})
	defer renderer.Stop()
	metric := &PerformanceMetric{SuccessCount: 60, BytesTotal: 15 * constants.BytesPerMiB, HasBytesTotal: true}
	if got := renderer.doneMiB(metric); got != 15 {
		t.Fatalf("doneMiB = %d, want 15", got)
	}
	if text := logged.String(); strings.Contains(text, "Failed to parse object size") {
		t.Fatalf("size range logged a parse error: %s", text)
	}
}

func TestAggregatorSumsBytesTotalBeforeMiB(t *testing.T) {
	half := constants.BytesPerMiB * 3 / 2
	result := NewMetricsAggregator().Aggregate(map[string]*PerformanceMetric{
		"a": {Scope: "node", MetricsSchema: 3, BytesTotal: half, HasBytesTotal: true},
		"b": {Scope: "node", MetricsSchema: 3, BytesTotal: half, HasBytesTotal: true},
	})
	if result == nil || !result.HasBytesTotal || result.BytesTotal != 2*half {
		t.Fatalf("aggregate bytes = %+v, want %d present", result, 2*half)
	}
	renderer := NewLiveViewRenderer(&scenario.ScenarioParams{WorkloadType: scenario.WorkloadTypeRead, ObjectSize: "1MiB"})
	defer renderer.Stop()
	if got := renderer.doneMiB(result); got != 3 {
		t.Fatalf("Total doneMiB = %d, want 3 (sum then convert)", got)
	}
}

func TestAggregatorBytesTotalAbsentWhenOneNodeLacksIt(t *testing.T) {
	result := NewMetricsAggregator().Aggregate(map[string]*PerformanceMetric{
		"a": {Scope: "node", MetricsSchema: 3, BytesTotal: constants.BytesPerMiB, HasBytesTotal: true},
		"b": {Scope: "node", MetricsSchema: 3, BytesTotal: 7 * constants.BytesPerMiB},
	})
	if result == nil || result.HasBytesTotal || result.BytesTotal != 0 {
		t.Fatalf("aggregate bytes = %+v, want absent with 0", result)
	}
}

func TestAggregateByOpTypeBytesTotal(t *testing.T) {
	present := []*PerformanceMetric{
		{NodeID: "a", Scope: "node", MetricsSchema: 3, OpType: "READ", SuccessCount: 1, BytesTotal: constants.BytesPerMiB, HasBytesTotal: true},
		{NodeID: "b", Scope: "node", MetricsSchema: 3, OpType: "READ", SuccessCount: 1, BytesTotal: 2 * constants.BytesPerMiB, HasBytesTotal: true},
	}
	combined, _ := AggregateByOpType(present)
	if combined == nil || !combined.HasBytesTotal || combined.BytesTotal != 3*constants.BytesPerMiB {
		t.Fatalf("combined bytes = %+v, want 3 MiB present", combined)
	}

	partial := []*PerformanceMetric{
		{NodeID: "a", Scope: "node", MetricsSchema: 3, OpType: "READ", SuccessCount: 1, BytesTotal: constants.BytesPerMiB, HasBytesTotal: true},
		{NodeID: "b", Scope: "node", MetricsSchema: 3, OpType: "READ", SuccessCount: 1, BytesTotal: 2 * constants.BytesPerMiB},
	}
	combined, _ = AggregateByOpType(partial)
	if combined == nil || combined.HasBytesTotal || combined.BytesTotal != 0 {
		t.Fatalf("combined bytes = %+v, want absent with 0", combined)
	}
}

// The combine loop of AggregateByOpType: a local mixed step, one row per op type.
func TestAggregateByOpTypeMixedBytesTotal(t *testing.T) {
	const mib = constants.BytesPerMiB
	row := func(op string, bytes int64, has bool) *PerformanceMetric {
		return &PerformanceMetric{NodeID: "a", Scope: "node", MetricsSchema: 3, OpType: op,
			SuccessCount: 10, BytesTotal: bytes, HasBytesTotal: has}
	}
	combined, perOp := AggregateByOpType([]*PerformanceMetric{
		row("READ", 3*mib/2, true), row("CREATE", 3*mib/2, true), row("DELETE", 0, true), row("STAT", 0, true),
	})
	if combined == nil || combined.OpType != "MIXED" || len(perOp) != 4 {
		t.Fatalf("combined = %+v, perOp = %d, want MIXED over 4 op types", combined, len(perOp))
	}
	if !combined.HasBytesTotal || combined.BytesTotal != 3*mib {
		t.Fatalf("mixed bytes = %d present=%t, want %d present", combined.BytesTotal, combined.HasBytesTotal, 3*mib)
	}

	combined, _ = AggregateByOpType([]*PerformanceMetric{
		row("READ", 3*mib/2, true), row("CREATE", 3*mib/2, true), row("DELETE", 0, true), row("STAT", 7*mib, false),
	})
	if combined == nil || combined.HasBytesTotal || combined.BytesTotal != 0 {
		t.Fatalf("mixed bytes with one row lacking the total = %+v, want absent with 0", combined)
	}
}

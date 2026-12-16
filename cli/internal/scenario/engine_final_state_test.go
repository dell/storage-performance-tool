package scenario

import "testing"

func TestEngineFinalStateRequired(t *testing.T) {
	traceOn := []string{OpTracePersistPath + "=true"}
	traceOff := []string{OpTracePersistPath + "=false"}
	// Every workload but LIST waits, however it is launched and whatever its overrides.
	waiting := []string{
		workloadTypeWrite, workloadTypeRead, workloadTypeMixed, "weighted", "pipeline",
		workloadTypeDelete, workloadTypeMock, workloadTypeWriteVerify, workloadTypeReadVerify,
		workloadTypeTables, "replay", "not-a-workload", "",
	}
	for _, workload := range waiting {
		for _, distributed := range []bool{false, true} {
			for _, overrides := range [][]string{nil, traceOn, traceOff} {
				if !EngineFinalStateRequired(distributed, workload, overrides) {
					t.Errorf("EngineFinalStateRequired(%v, %q, %q) = false, want true", distributed, workload, overrides)
				}
			}
		}
	}

	tests := []struct {
		name        string
		distributed bool
		workload    string
		overrides   []string
		want        bool
	}{
		{"single-host list", false, "list", nil, false},
		{"distributed list", true, "list", nil, false},
		{"upper-case list", false, "LIST", nil, false},
		{"padded list", false, " list ", nil, false},
		{"distributed traced list", true, "list", traceOn, true},
		{"distributed traced list map form", true, "LIST", []string{"output.metrics.trace={persist: true}"}, true},
		{"distributed traced list dash form", true, " list ", []string{"output-metrics-trace-persist=true"}, true},
		{"single-host traced list", false, "list", traceOn, false},
		{"distributed untraced list", true, "list", traceOff, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := EngineFinalStateRequired(tt.distributed, tt.workload, tt.overrides); got != tt.want {
				t.Fatalf("EngineFinalStateRequired(%v, %q, %q) = %v, want %v",
					tt.distributed, tt.workload, tt.overrides, got, tt.want)
			}
		})
	}
}

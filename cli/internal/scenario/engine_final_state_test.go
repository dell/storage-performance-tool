package scenario

import "testing"

func TestEngineFinalStateRequired(t *testing.T) {
	traceOn := []string{OpTracePersistPath + "=true"}
	traceOff := []string{OpTracePersistPath + "=false"}
	tests := []struct {
		name        string
		distributed bool
		workload    string
		saveItems   bool
		overrides   []string
		putDistrib  int
		want        bool
	}{
		{"distributed write with save-items", true, workloadTypeWrite, true, nil, 0, true},
		{"single-host write with save-items", false, workloadTypeWrite, true, nil, 0, false},
		{"distributed write without save-items", true, workloadTypeWrite, false, nil, 0, false},
		{"distributed list with save-items", true, workloadTypeList, true, nil, 0, false},
		{"distributed list with op traces", true, workloadTypeList, false, traceOn, 0, false},
		{"distributed delete", true, workloadTypeDelete, false, nil, 0, false},
		{"distributed trace override flag form", true, workloadTypeRead, false, traceOn, 0, true},
		{"distributed trace override map form", true, workloadTypeRead, false, []string{"output.metrics.trace={persist: true}"}, 0, true},
		{"distributed trace override dash form", true, workloadTypeRead, false, []string{"output-metrics-trace-persist=true"}, 0, true},
		{"distributed trace override false", true, workloadTypeRead, false, traceOff, 0, false},
		{"single-host trace override", false, workloadTypeRead, false, traceOn, 0, false},
		{"distributed mixed with PUT share", true, workloadTypeMixed, false, nil, 15, true},
		{"distributed mixed without PUT share", true, workloadTypeMixed, false, nil, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := EngineFinalStateRequired(tt.distributed, tt.workload, tt.saveItems, tt.overrides, tt.putDistrib)
			if got != tt.want {
				t.Fatalf("EngineFinalStateRequired() = %v, want %v", got, tt.want)
			}
		})
	}
}

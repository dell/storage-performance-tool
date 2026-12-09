package scenario

import "testing"

func TestEngineFinalStateRequired(t *testing.T) {
	tests := []struct {
		workload string
		want     bool
	}{
		{workloadTypeWrite, true},
		{workloadTypeRead, true},
		{workloadTypeMixed, true},
		{"weighted", true},
		{"pipeline", true},
		{workloadTypeDelete, true},
		{workloadTypeMock, true},
		{workloadTypeWriteVerify, true},
		{workloadTypeReadVerify, true},
		{workloadTypeTables, true},
		{"replay", true},
		{"not-a-workload", true},
		{"", true},
		{"list", false},
		{"LIST", false},
		{" list ", false},
	}
	for _, tt := range tests {
		t.Run(tt.workload, func(t *testing.T) {
			if got := EngineFinalStateRequired(tt.workload); got != tt.want {
				t.Fatalf("EngineFinalStateRequired(%q) = %v, want %v", tt.workload, got, tt.want)
			}
		})
	}
}

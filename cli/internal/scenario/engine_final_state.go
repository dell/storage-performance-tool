package scenario

// EngineFinalStateRequired reports whether a distributed run must wait for the engine's COMPLETED
// state before the CLI fetches its results: a write with --save-items, any run that persists op
// traces, or a mixed run with a PUT share.
func EngineFinalStateRequired(distributed bool, workload string, saveItems bool, engineOverrides []string, putDistrib int) bool {
	if !distributed {
		return false
	}
	switch {
	case workload == workloadTypeWrite && saveItems:
		return true
	case EngineOverridesPersistOpTraces(engineOverrides):
		return true
	case workload == workloadTypeMixed && putDistrib > 0:
		return true
	}
	return false
}

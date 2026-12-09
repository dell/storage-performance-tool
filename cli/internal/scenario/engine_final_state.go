package scenario

import "strings"

// EngineFinalStateRequired reports whether a run must wait for the engine's final state
// (COMPLETED, FAILED or STOPPED) before the CLI fetches its results. Every workload but LIST
// does: the engine writes or merges step files after the totals row, among them the bucket
// totals, operation.lifecycle.csv, range.read.csv, the event-loop and NIC-path reports, a
// multi-context metrics.total.csv and result.xml, a distributed parts.upload.csv, item lists and
// op traces. Only the final state means they are all written. LIST keeps its stable-totals
// completion.
func EngineFinalStateRequired(workload string) bool {
	return !strings.EqualFold(strings.TrimSpace(workload), workloadTypeList)
}

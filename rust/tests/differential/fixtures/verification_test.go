// Injected into the Go CLI with go test -overlay. It gives v5's own scenarios
// and its own verdict about the files that an engine left.
package nativecheck

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/integrity"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

type job struct {
	Params scenario.Params
	// Staged is the path of the staged manifest for the engine.
	Staged string
	// Observed are the steps that left files.
	Observed []string
}

func load(t *testing.T) (job, string) {
	t.Helper()
	dir := os.Getenv("DIR")
	var j job
	data, err := os.ReadFile(filepath.Join(dir, "job.json"))
	if err == nil {
		err = json.Unmarshal(data, &j)
	}
	if err != nil {
		t.Fatal(err)
	}
	return j, dir
}

func save(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(name, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestGenerate(t *testing.T) {
	j, dir := load(t)
	p := j.Params
	if p.ItemsFile != "" && p.WorkloadType != "read" {
		staging, manifest, completion, err := integrity.StageInputManifest(p.ItemsFile, p.RunID)
		if err != nil {
			save(t, filepath.Join(dir, "refused"), []byte(err.Error()))
			return
		}
		defer func() { _ = os.RemoveAll(staging) }()
		for _, name := range []string{manifest, completion} {
			data, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			save(t, filepath.Join(dir, "staged", filepath.Base(name)), data)
		}
		p.ItemsFile = j.Staged
	}
	generate := scenario.GenerateWriteVerifyScenario
	switch p.WorkloadType {
	case "read-verify":
		generate = scenario.GenerateReadVerifyScenario
	case "mixed":
		generate = scenario.GenerateMixedScenario
	case "read":
		generate = scenario.GenerateReadScenario
	}
	script, err := generate(p)
	if err != nil {
		t.Fatal(err)
	}
	save(t, filepath.Join(dir, "scenario.js"), []byte(script))
}

func TestFinalize(t *testing.T) {
	j, dir := load(t)
	script, err := os.ReadFile(filepath.Join(dir, "scenario.js"))
	if err != nil {
		t.Fatal(err)
	}
	steps, err := scenario.BuildStepPlanFromScenario(string(script))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := scenario.BuildVerificationPlan(j.Params, steps)
	if err != nil {
		t.Fatal(err)
	}
	// The same options as for spt run, without its live REST checks.
	options := integrity.FinalizeOptions{
		ResultsRoot: filepath.Join(dir, "results"), Workload: plan.Workload, RunID: plan.RunID, Plan: plan,
		AllowEmptySelection: plan.AllowEmpty, StepIDs: j.Observed, ObservedStepIDs: j.Observed,
		AllowMissingRuntimeVerifier: true, MaxConsoleFailures: 100,
	}
	if j.Params.ItemsFile != "" {
		options.StagedManifest = filepath.Join(dir, "staged", integrity.VerifyInputName)
		options.StagedCompletion = filepath.Join(dir, "staged", integrity.VerifyInputCompletionName)
	}
	outcome, err := integrity.FinalizeResults(options)
	reason := ""
	if err != nil {
		reason = err.Error()
	}
	text, err := json.Marshal(struct {
		integrity.FinalizeOutcome
		Error   string
		Samples []integrity.FailureSample
	}{outcome, reason, outcome.FailureSamples})
	if err != nil {
		t.Fatal(err)
	}
	save(t, filepath.Join(dir, "outcome.json"), text)
}

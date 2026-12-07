package results

import "gopkg.in/yaml.v3"

// summaryPersistProbe reads only output.metrics.summary.persist, so a value of an unexpected type
// elsewhere in the config can't hide the suppression.
type summaryPersistProbe struct {
	Output struct {
		Metrics struct {
			Summary struct {
				Persist *bool `yaml:"persist"`
			} `yaml:"summary"`
		} `yaml:"metrics"`
	} `yaml:"output"`
}

// SummaryPersistDisabled reports whether a step's config.yaml sets
// output.metrics.summary.persist to false, so the step writes no metrics.total.csv by design.
// It is false when the key is absent, true, or the YAML can't be read.
func SummaryPersistDisabled(content []byte) bool {
	var probe summaryPersistProbe
	if err := yaml.Unmarshal(content, &probe); err != nil {
		return false
	}
	persist := probe.Output.Metrics.Summary.Persist
	return persist != nil && !*persist
}

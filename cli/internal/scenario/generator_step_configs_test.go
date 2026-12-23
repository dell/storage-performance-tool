package scenario

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
)

// stepConfigTemplateVars are the scenario variables a step config may use as a bare value; each is
// replaced with a JSON placeholder before the config is parsed.
var stepConfigTemplateVars = map[string]string{
	"concurrency": `0`,
	"duration":    `"<duration>"`,
	"itemSize":    `"<itemSize>"`,
	"itemsFile":   `"<itemsFile>"`,
	"outputPath":  `"<outputPath>"`,
	"readCount":   `0`,
	"seedCount":   `0`,
}

// stepConfigBareValue is a bare identifier in value position, after a key's colon.
var stepConfigBareValue = regexp.MustCompile(`(":\s*)([A-Za-z_][A-Za-z0-9_]*)`)

// readStepConfigs parses each inline step config of a scenario, .config({...}), as JSON. Calls that
// pass a variable, such as .config(sharedConfig), are skipped. Any bare value that isn't a known
// scenario variable fails the test by name, so a template change shows as a clear error.
func readStepConfigs(t *testing.T, script string) []map[string]any {
	t.Helper()
	const configStart = ".config("
	var configs []map[string]any
	for from := 0; ; {
		at := strings.Index(script[from:], configStart)
		if at < 0 {
			return configs
		}
		start := from + at + len(configStart)
		from = start
		if start >= len(script) || script[start] != '{' {
			continue
		}
		end := balancedObjectEnd(t, script, start)
		literal := stripLineComments(script[start:end])
		var unknown []string
		literal = stepConfigBareValue.ReplaceAllStringFunc(literal, func(match string) string {
			parts := stepConfigBareValue.FindStringSubmatch(match)
			name := parts[2]
			if name == "true" || name == "false" || name == "null" {
				return match
			}
			placeholder, ok := stepConfigTemplateVars[name]
			if !ok {
				unknown = append(unknown, name)
				return match
			}
			return parts[1] + placeholder
		})
		if len(unknown) > 0 {
			t.Fatalf("step config uses unknown bare value(s) %v:\n%s", unknown, literal)
		}
		var config map[string]any
		if err := json.Unmarshal([]byte(literal), &config); err != nil {
			t.Fatalf("step config is not JSON: %v\n%s", err, literal)
		}
		configs = append(configs, config)
		from = end
	}
}

// balancedObjectEnd is the index just past the object literal that starts at script[start], counting
// braces outside string literals.
func balancedObjectEnd(t *testing.T, script string, start int) int {
	t.Helper()
	depth, inString, escaped := 0, false, false
	for i := start; i < len(script); i++ {
		ch := script[i]
		switch {
		case inString && escaped:
			escaped = false
		case inString && ch == '\\':
			escaped = true
		case inString && ch == '"':
			inString = false
		case inString:
		case ch == '"':
			inString = true
		case ch == '{':
			depth++
		case ch == '}':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	t.Fatalf("unbalanced step config at offset %d", start)
	return 0
}

// stripLineComments drops // comments that start outside string literals.
func stripLineComments(literal string) string {
	var out strings.Builder
	inString, escaped := false, false
	for i := 0; i < len(literal); i++ {
		ch := literal[i]
		if inString {
			switch {
			case escaped:
				escaped = false
			case ch == '\\':
				escaped = true
			case ch == '"':
				inString = false
			}
			out.WriteByte(ch)
			continue
		}
		if ch == '"' {
			inString = true
		} else if ch == '/' && i+1 < len(literal) && literal[i+1] == '/' {
			for i < len(literal) && literal[i] != '\n' {
				i++
			}
			if i < len(literal) {
				out.WriteByte('\n')
			}
			continue
		}
		out.WriteByte(ch)
	}
	return out.String()
}

// stepOp is a step config's load.op, or nil.
func stepOp(config map[string]any) map[string]any {
	load, _ := config["load"].(map[string]any)
	op, _ := load["op"].(map[string]any)
	return op
}

func TestReadStepConfigsSkipsVariablesAndComments(t *testing.T) {
	script := `X.config(sharedConfig).config({"a": itemsFile, // a comment
		"b": "x // not a comment", "c": {"d": true}}).run();`
	configs := readStepConfigs(t, script)
	if len(configs) != 1 || configs[0]["a"] != "<itemsFile>" || configs[0]["b"] != "x // not a comment" {
		t.Fatalf("configs = %v", configs)
	}
}

// Package cmdline provides helpers to sanitize and render CLI args for logs/artifacts.
package cmdline

import (
	"strconv"
	"strings"

	"github.com/dell/storage-performance-tool/cli/internal/secretmask"
)

const redactedValue = "***"

// SanitizeArgs masks sensitive credential arguments in argv-style input.
func SanitizeArgs(args []string) []string {
	out := make([]string, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "--") {
			flag, hasValue := splitLongArg(arg)
			if flag == "--engine-override" {
				if hasValue {
					_, value, _ := strings.Cut(arg, "=")
					out[i] = flag + "=" + secretmask.EngineOverride(value)
				} else {
					out[i] = flag
					if i+1 < len(args) {
						out[i+1] = secretmask.EngineOverride(args[i+1])
						i++
					}
				}
				continue
			}
			if isSensitiveLongFlag(flag) {
				if hasValue {
					out[i] = flag + "=" + redactedValue
				} else {
					out[i] = flag
					if i+1 < len(args) {
						out[i+1] = redactedValue
						i++
					}
				}
				continue
			}
			out[i] = arg
			continue
		}
		if isSensitiveShortFlag(arg) {
			out[i] = arg
			if len(arg) > 2 {
				out[i] = sensitiveShortPrefix(arg)
			} else if i+1 < len(args) {
				out[i+1] = redactedValue
				i++
			}
			continue
		}
		out[i] = arg
	}
	for i := range out {
		if out[i] == "" {
			out[i] = args[i]
		}
	}
	return out
}

// FormatForArtifact renders sanitized args as a command line for logs/artifacts.
func FormatForArtifact(args []string) string {
	sanitized := SanitizeArgs(args)
	if len(sanitized) == 0 {
		return ""
	}
	parts := make([]string, len(sanitized))
	for i, arg := range sanitized {
		if arg == "" || strings.ContainsAny(arg, " \t\n\"'\\") {
			parts[i] = strconv.Quote(arg)
			continue
		}
		parts[i] = arg
	}
	return strings.Join(parts, " ")
}

func splitLongArg(arg string) (flag string, hasValue bool) {
	if !strings.HasPrefix(arg, "--") {
		return "", false
	}
	if idx := strings.Index(arg, "="); idx != -1 {
		return arg[:idx], true
	}
	return arg, false
}

func isSensitiveLongFlag(flag string) bool {
	switch flag {
	case "--secret-key", "--access-key":
		return true
	default:
		return false
	}
}

// isSensitiveShortFlag reports whether arg is -s or -a, with its value in the next argument,
// attached (-sVALUE) or after an equals sign (-s=VALUE). Every run and replay shorthand takes a
// value, so the characters after -s or -a are that value.
func isSensitiveShortFlag(arg string) bool {
	return strings.HasPrefix(arg, "-s") || strings.HasPrefix(arg, "-a")
}

// sensitiveShortPrefix masks the value carried in a -s or -a argument: -s=*** or -s***.
func sensitiveShortPrefix(arg string) string {
	if arg[2] == '=' {
		return arg[:3] + redactedValue
	}
	return arg[:2] + redactedValue
}

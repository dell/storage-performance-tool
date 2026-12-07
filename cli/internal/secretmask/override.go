package secretmask

import (
	"bytes"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
)

const invalidEngineOverride = "<invalid-engine-override>"

// credentialHeaderNames are the request headers under storage.net.http.headers whose values carry
// credentials, matched in any letter case. It mirrors the engine's ConfigUtil.MASKED_HEADER_NAMES.
var credentialHeaderNames = [...]string{
	"Authorization", "Proxy-Authorization", "Cookie", "x-amz-security-token", "X-Auth-Token",
}

// authCredentialKeys are the storage.auth settings that hold credentials. It mirrors the engine's
// ConfigUtil.MASKED_AUTH_KEYS.
var authCredentialKeys = [...]string{"uid", "secret", "token"}

var (
	authSettingPath    = []string{"storage", "auth"}
	headersSettingPath = []string{"storage", "net", "http", "headers"}
)

// EngineOverride masks the values of known secret settings in a path=value override. It splits
// only the first equals sign so arbitrary non-sensitive values remain byte-for-byte useful in
// retained metadata. A value that is a YAML map or list, such as storage.auth={uid: a, secret: b},
// has each known secret setting inside it masked and is then written back in YAML flow style on
// one line; when nothing in it is a known secret, the override is returned unchanged. A value
// that does not parse is masked whole when its path is an ancestor of a known secret setting.
// Malformed entries are unclassified and therefore never echoed into diagnostics or retained
// command artifacts.
func EngineOverride(override string) string {
	if segments, joined := joinedOverrideSegments(override); joined {
		return engineOverrideSegments(override, segments)
	}
	path, value, hasValue := strings.Cut(override, "=")
	if !hasValue || strings.TrimSpace(path) == "" {
		return invalidEngineOverride
	}
	parts := overridePathParts(path)
	if isSensitiveEnginePath(path) || isKnownSecretPath(parts) {
		return path + "=" + masked
	}
	node, err := parseOverrideValue(value)
	if err != nil {
		if isKnownSecretAncestor(parts) {
			return path + "=" + masked
		}
		return override
	}
	if isKnownSecretAncestor(parts) && (isSecretScalar(node) || len(colonKeySecrets(nil, node, parts)) > 0) {
		return path + "=" + masked
	}
	if node == nil || (node.Kind != yaml.MappingNode && node.Kind != yaml.SequenceNode) {
		return override
	}
	if !maskKnownSecrets(node, parts, nil) {
		return override
	}
	encoded, ok := flowYAML(node)
	if !ok {
		return path + "=" + masked
	}
	return path + "=" + encoded
}

// overrideSegmentStart matches the start of an override after a separator: a path and an equals sign.
var overrideSegmentStart = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.\-]*\s*=`)

// joinedOverrideSegments returns the overrides of a flag joined with semicolons or newlines, and
// whether it is joined. A later segment must start another override; otherwise the separator is
// part of one override's value, as in storage.net.http.uri.args={q: "a;b"}.
func joinedOverrideSegments(override string) ([]string, bool) {
	if !strings.ContainsAny(override, ";\r\n") {
		return nil, false
	}
	segments := overrideSegments(override)
	if len(segments) < 2 {
		return nil, false
	}
	for _, segment := range segments[1:] {
		if !overrideSegmentStart.MatchString(segment) {
			return nil, false
		}
	}
	return segments, true
}

// engineOverrideSegments masks each segment of a joined flag value. It returns the flag as typed
// when no segment changes.
func engineOverrideSegments(override string, segments []string) string {
	masked := make([]string, len(segments))
	changed := false
	for index, segment := range segments {
		masked[index] = EngineOverride(segment)
		changed = changed || masked[index] != segment
	}
	if !changed {
		return override
	}
	return strings.Join(masked, "; ")
}

// overrideSegments splits a flag value into its overrides, on the separators SPT_ENGINE_OVERRIDES
// uses, each trimmed.
func overrideSegments(value string) []string {
	parts := strings.FieldsFunc(value, func(char rune) bool {
		return char == ';' || char == '\n' || char == '\r'
	})
	for index, part := range parts {
		parts[index] = strings.TrimSpace(part)
	}
	return parts
}

// EngineOverrides returns a detached, sanitized snapshot.
func EngineOverrides(overrides []string) []string {
	if len(overrides) == 0 {
		return nil
	}
	sanitized := make([]string, len(overrides))
	for index, override := range overrides {
		sanitized[index] = EngineOverride(override)
	}
	return sanitized
}

// EngineOverrideList masks semicolon/newline-separated environment snapshots.
func EngineOverrideList(value string) string {
	parts := overrideSegments(value)
	if len(parts) == 0 {
		return EngineOverride(value)
	}
	for index, part := range parts {
		parts[index] = EngineOverride(part)
	}
	return strings.Join(parts, "; ")
}

// EngineOverrideSecretValues returns the values the overrides give known secret settings, the
// leaves inside map and list values included, so they can be masked wherever they are echoed.
func EngineOverrideSecretValues(overrides []string) []string {
	var values []string
	for _, override := range overrides {
		for _, segment := range splitEngineOverride(override) {
			values = appendOverrideSecretValues(values, segment)
		}
	}
	return values
}

// splitEngineOverride returns the overrides a flag value holds: the value itself, or each segment
// of a joined value.
func splitEngineOverride(override string) []string {
	if segments, joined := joinedOverrideSegments(override); joined {
		return segments
	}
	return []string{override}
}

func appendOverrideSecretValues(values []string, override string) []string {
	path, value, hasValue := strings.Cut(override, "=")
	if !hasValue || strings.TrimSpace(path) == "" {
		return values
	}
	parts := overridePathParts(path)
	node, err := parseOverrideValue(value)
	if isSensitiveEnginePath(path) || isKnownSecretPath(parts) {
		if err != nil || node == nil {
			return append(values, strings.TrimSpace(value))
		}
		return appendScalars(values, node)
	}
	if isKnownSecretAncestor(parts) {
		if err != nil {
			return append(values, strings.TrimSpace(value))
		}
		if isSecretScalar(node) {
			return append(values, node.Value)
		}
		for _, secret := range colonKeySecrets(nil, node, parts) {
			if secret != "" {
				values = append(values, secret)
			}
		}
	}
	if err != nil || node == nil {
		return values
	}
	var secrets []*yaml.Node
	maskKnownSecrets(node, parts, &secrets)
	for _, secret := range secrets {
		values = appendScalars(values, secret)
	}
	return values
}

// overridePathParts splits an override path the way the CLI applies it: on dots, or on dashes when
// the path has no dot.
func overridePathParts(path string) []string {
	path = strings.TrimSpace(path)
	separator := "."
	if !strings.Contains(path, ".") {
		separator = "-"
	}
	parts := strings.Split(path, separator)
	for index, part := range parts {
		parts[index] = strings.TrimSpace(part)
	}
	return parts
}

// parseOverrideValue reads an override value as YAML, as the CLI does before applying it. It
// returns nil for an empty value.
func parseOverrideValue(value string) (*yaml.Node, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(strings.TrimSpace(value)), &doc); err != nil {
		return nil, err
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, nil
	}
	return doc.Content[0], nil
}

// isKnownSecretPath reports whether a configuration path is a storage.auth credential or a
// credential request header. Header names match in any letter case, as the engine's do.
func isKnownSecretPath(parts []string) bool {
	switch {
	case len(parts) == len(authSettingPath)+1 && slices.Equal(parts[:len(authSettingPath)], authSettingPath):
		return slices.Contains(authCredentialKeys[:], parts[len(parts)-1])
	case len(parts) == len(headersSettingPath)+1 && slices.Equal(parts[:len(headersSettingPath)], headersSettingPath):
		return slices.ContainsFunc(credentialHeaderNames[:], func(name string) bool {
			return strings.EqualFold(name, parts[len(parts)-1])
		})
	default:
		return false
	}
}

// isKnownSecretAncestor reports whether a configuration path is storage, storage.auth,
// storage.net, storage.net.http or storage.net.http.headers: a map that holds known secret settings.
func isKnownSecretAncestor(parts []string) bool {
	for _, settingPath := range [][]string{authSettingPath, headersSettingPath} {
		if len(parts) > 0 && len(parts) <= len(settingPath) && slices.Equal(parts, settingPath[:len(parts)]) {
			return true
		}
	}
	return false
}

// maskKnownSecrets replaces, inside a map or list value set at path, each value of a known secret
// setting with the mask, and reports whether it replaced any. When secrets is not nil, it collects
// the replaced values instead of replacing them.
func maskKnownSecrets(node *yaml.Node, path []string, secrets *[]*yaml.Node) bool {
	if node == nil {
		return false
	}
	found := false
	switch node.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := ""
			if node.Content[i] != nil {
				key = node.Content[i].Value
			}
			childPath := append(slices.Clip(path), key)
			if isSensitiveEnginePath(strings.Join(childPath, ".")) || isKnownSecretPath(childPath) {
				found = true
				if secrets != nil {
					*secrets = append(*secrets, node.Content[i+1])
				} else {
					replaceWithMask(node.Content[i+1])
				}
				continue
			}
			found = maskKnownSecrets(node.Content[i+1], childPath, secrets) || found
		}
	case yaml.SequenceNode:
		for _, child := range node.Content {
			found = maskKnownSecrets(child, path, secrets) || found
		}
	}
	return found
}

// appendScalars appends the text of every scalar in node that can be a secret: the values of a
// map, never its keys, and no null or boolean.
func appendScalars(values []string, node *yaml.Node) []string {
	if node == nil {
		return values
	}
	switch node.Kind {
	case yaml.ScalarNode:
		if isNullOrBool(node) {
			return values
		}
		return append(values, node.Value)
	case yaml.MappingNode:
		for i := 1; i < len(node.Content); i += 2 {
			values = appendScalars(values, node.Content[i])
		}
		return values
	}
	for _, child := range node.Content {
		values = appendScalars(values, child)
	}
	return values
}

// isSecretScalar reports whether node is a non-empty string, number or other scalar that is not
// null or boolean.
func isSecretScalar(node *yaml.Node) bool {
	return node != nil && node.Kind == yaml.ScalarNode && node.Value != "" && !isNullOrBool(node)
}

func isNullOrBool(node *yaml.Node) bool {
	tag := node.ShortTag()
	return tag == "!!null" || tag == "!!bool"
}

// colonKeySecrets appends the text after the first colon of each key that has one, in a map at the
// storage.auth or storage.net.http.headers path, where such a key is a credential written as
// key:value. Empty text is appended too, so the caller can tell a key with a colon from none.
func colonKeySecrets(values []string, node *yaml.Node, path []string) []string {
	if node == nil {
		return values
	}
	switch node.Kind {
	case yaml.MappingNode:
		secretMap := slices.Equal(path, authSettingPath) || slices.Equal(path, headersSettingPath)
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := ""
			if node.Content[i] != nil {
				key = node.Content[i].Value
			}
			if _, after, found := strings.Cut(key, ":"); found && secretMap {
				values = append(values, strings.TrimSpace(after))
			}
			values = colonKeySecrets(values, node.Content[i+1], append(slices.Clip(path), key))
		}
	case yaml.SequenceNode:
		for _, child := range node.Content {
			values = colonKeySecrets(values, child, path)
		}
	}
	return values
}

// flowYAML encodes a map or list in YAML flow style on one line.
func flowYAML(node *yaml.Node) (string, bool) {
	setFlowStyle(node)
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	if err := enc.Encode(node); err != nil {
		return "", false
	}
	if err := enc.Close(); err != nil {
		return "", false
	}
	encoded := strings.TrimSuffix(out.String(), "\n")
	if strings.ContainsAny(encoded, "\r\n") {
		return "", false
	}
	return encoded, true
}

func setFlowStyle(node *yaml.Node) {
	if node.Kind == yaml.MappingNode || node.Kind == yaml.SequenceNode {
		node.Style |= yaml.FlowStyle
	}
	for _, child := range node.Content {
		setFlowStyle(child)
	}
}

func isSensitiveEnginePath(path string) bool {
	normalized := strings.Map(func(char rune) rune {
		if unicode.IsLetter(char) || unicode.IsDigit(char) {
			return unicode.ToLower(char)
		}
		return -1
	}, strings.TrimSpace(path))
	if normalized == "" {
		return false
	}
	for _, marker := range []string{"secret", "password", "token", "credential"} {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	for _, suffix := range []string{
		"accesskey",
		"accesskeyid",
		"secretkey",
		"secretaccesskey",
		"keyid",
		"authuid",
		"authuser",
		"authusername",
		"authkey",
	} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
}

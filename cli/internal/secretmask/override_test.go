package secretmask

import (
	"reflect"
	"strings"
	"testing"
)

func TestEngineOverridesMaskCredentialPathsAndPreserveTuning(t *testing.T) {
	overrides := []string{
		"storage.auth.secret=alpha=bravo",
		"storage-auth-secret=charlie",
		"storage.auth.uid=access",
		"storage-auth-access-key=access-two",
		"storage.auth.password=password",
		"storage.auth.token=token",
		"storage.credentials.value=credential",
		"storage.auth.version=4",
		"storage.driver.threads=8",
	}
	want := []string{
		"storage.auth.secret=***",
		"storage-auth-secret=***",
		"storage.auth.uid=***",
		"storage-auth-access-key=***",
		"storage.auth.password=***",
		"storage.auth.token=***",
		"storage.credentials.value=***",
		"storage.auth.version=4",
		"storage.driver.threads=8",
	}
	if got := EngineOverrides(overrides); !reflect.DeepEqual(got, want) {
		t.Fatalf("EngineOverrides() = %#v, want %#v", got, want)
	}
	if overrides[0] != "storage.auth.secret=alpha=bravo" {
		t.Fatal("EngineOverrides mutated its input")
	}
}

func TestEngineOverrideListMasksEnvironmentSnapshot(t *testing.T) {
	got := EngineOverrideList(
		"storage.auth.secret=first; storage-auth-uid=second\nstorage.driver.threads=8")
	want := "storage.auth.secret=***; storage-auth-uid=***; storage.driver.threads=8"
	if got != want {
		t.Fatalf("EngineOverrideList() = %q, want %q", got, want)
	}
}

func TestEngineOverridePreservesNonSensitiveValues(t *testing.T) {
	for _, value := range []string{"storage.auth.version=4", "item.naming.prefix=a=b"} {
		if got := EngineOverride(value); got != value {
			t.Fatalf("EngineOverride(%q) = %q", value, got)
		}
	}
}

func TestEngineOverrideDoesNotEchoMalformedValues(t *testing.T) {
	for _, value := range []string{
		"MALFORMED_CREDENTIAL_7e31",
		"=EMPTY_PATH_CREDENTIAL_964a",
	} {
		if got := EngineOverride(value); got != invalidEngineOverride {
			t.Fatalf("EngineOverride(%q) = %q, want %q", value, got, invalidEngineOverride)
		}
		if strings.Contains(EngineOverride(value), value) {
			t.Fatalf("EngineOverride(%q) echoed unclassified input", value)
		}
	}
}

// A map or list value masks only the values of known secret settings inside it and is written back
// on one line in YAML flow style; a value with no known secret is returned byte for byte.
func TestEngineOverrideMasksKnownSecretsInMapLiterals(t *testing.T) {
	cases := map[string]string{
		"storage.auth={uid: AKIDX, secret: TOPSECRET, version: 4}":          "storage.auth={uid: '***', secret: '***', version: 4}",
		"storage={auth: {token: TOPSECRET}, driver: {threads: 6}}":          "storage={auth: {token: '***'}, driver: {threads: 6}}",
		"storage.net={http: {headers: {COOKIE: sid=TOPSECRET, Accept: x}}}": "storage.net={http: {headers: {COOKIE: '***', Accept: x}}}",
		"storage.net.http.headers={x-amz-security-token: TOPSECRET}":        "storage.net.http.headers={x-amz-security-token: '***'}",
		"storage.auth={secret: {nested: TOPSECRET}}":                        "storage.auth={secret: '***'}",
		// No known secret: unchanged, spacing and quoting included.
		`storage.net.http.uri.args={tid:   "0012"}`:         `storage.net.http.uri.args={tid:   "0012"}`,
		`storage.net.node.addrs=["user:pw@192.0.2.1:9000"]`: `storage.net.node.addrs=["user:pw@192.0.2.1:9000"]`,
		"storage.net.http.headers={X-Trace: TOPSECRET}":     "storage.net.http.headers={X-Trace: TOPSECRET}",
		// The broader name check, which ignores case, applies inside a map value too.
		"storage.auth={UID: AKIDX}": "storage.auth={UID: '***'}",
	}
	for override, want := range cases {
		if got := EngineOverride(override); got != want {
			t.Errorf("EngineOverride(%q) = %q, want %q", override, got, want)
		}
	}
}

// A value that does not parse is masked whole when its path is an ancestor of a known secret
// setting, and kept as typed elsewhere.
func TestEngineOverrideMalformedValues(t *testing.T) {
	cases := map[string]string{
		"storage={auth: {secret: TOPSECRET":            "storage=***",
		"storage.auth={uid: AKIDX, secret: TOPSECRET":  "storage.auth=***",
		"storage.net=[TOPSECRET":                       "storage.net=***",
		"storage.net.http={headers: TOPSECRET":         "storage.net.http=***",
		"storage.net.http.headers={Authorization: TOP": "storage.net.http.headers=***",
		"storage.driver={threads: 6":                   "storage.driver={threads: 6",
		"storage.net.http.uri.args={tid: TOPSECRET":    "storage.net.http.uri.args={tid: TOPSECRET",
	}
	for override, want := range cases {
		if got := EngineOverride(override); got != want {
			t.Errorf("EngineOverride(%q) = %q, want %q", override, got, want)
		}
	}
}

// Each credential request header the engine masks is masked, in any letter case.
func TestEngineOverrideMasksCredentialHeaders(t *testing.T) {
	for _, name := range []string{"Authorization", "authorization", "Proxy-Authorization", "COOKIE", "X-Amz-Security-Token", "x-auth-token"} {
		override := "storage.net.http.headers." + name + "=Bearer TOPSECRET"
		if got, want := EngineOverride(override), "storage.net.http.headers."+name+"=***"; got != want {
			t.Errorf("EngineOverride(%q) = %q, want %q", override, got, want)
		}
	}
	for _, override := range []string{"storage.net.http.headers.Accept=Bearer x", "storage.net.http.Authorization=x"} {
		if got := EngineOverride(override); got != override {
			t.Errorf("EngineOverride(%q) = %q, want it unchanged", override, got)
		}
	}
}

func TestEngineOverrideSecretValues(t *testing.T) {
	got := EngineOverrideSecretValues([]string{
		"storage.auth.secret='TOP SECRET'",
		"storage.net.http.headers={Authorization: Bearer TOKEN123, Accept: text}",
		"storage={auth: {uid: AKIDX, version: 4}}",
		"storage.auth={secret: [ONE, TWO]}",
		"storage.driver.threads=6",
		"storage.net.http.headers.Cookie=sid=COOKIE1",
		"malformed",
	})
	want := []string{"TOP SECRET", "Bearer TOKEN123", "AKIDX", "ONE", "TWO", "sid=COOKIE1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("EngineOverrideSecretValues() = %q, want %q", got, want)
	}
}

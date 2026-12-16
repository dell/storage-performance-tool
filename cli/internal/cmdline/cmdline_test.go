package cmdline

import "testing"

func TestSanitizeArgsMasksSensitiveFlags(t *testing.T) {
	args := []string{
		"spt", "run", "write",
		"--secret-key=verysecret",
		"--access-key", "OPENKEY",
		"-s", "short",
		"-a=value",
		"--engine-override", "storage.auth.secret=override-secret",
		"--engine-override=storage-auth-uid=override-access",
		"--engine-override", "storage.driver.threads=8",
	}
	got := SanitizeArgs(args)
	want := []string{
		"spt", "run", "write",
		"--secret-key=***",
		"--access-key", "***",
		"-s", "***",
		"-a=***",
		"--engine-override", "storage.auth.secret=***",
		"--engine-override=storage-auth-uid=***",
		"--engine-override", "storage.driver.threads=8",
	}
	if len(got) != len(want) {
		t.Fatalf("sanitized args length %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sanitized args[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestFormatForArtifactMasksAndQuotes(t *testing.T) {
	got := FormatForArtifact([]string{"spt", "run", "--secret-key", "top secret", "--name", "my run", "-a=AKIA"})
	want := `spt run --secret-key *** --name "my run" -a=***`
	if got != want {
		t.Fatalf("FormatForArtifact mismatch\nwant: %s\ngot:  %s", want, got)
	}
}

// Every form of a known secret setting the CLI accepts is masked in the # Command: line; other
// values, engine overrides that set no known secret among them, are kept byte for byte.
func TestFormatForArtifactMasksEveryKnownSecretForm(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"attached short values", []string{"-sTOPSECRET", "-aAKIDX"}, `-s*** -a***`},
		{"attached short value with equals sign", []string{"-sTOP=SECRET"}, `-s***`},
		{"auth map literal", []string{"--engine-override", "storage.auth={uid: AKIDX, secret: TOPSECRET}"},
			`--engine-override "storage.auth={uid: '***', secret: '***'}"`},
		{"nested storage map literal", []string{"--engine-override", "storage={auth: {secret: TOPSECRET}}"},
			`--engine-override "storage={auth: {secret: '***'}}"`},
		{"authorization header", []string{"--engine-override", "storage.net.http.headers.Authorization=Bearer TOPSECRET"},
			`--engine-override storage.net.http.headers.Authorization=***`},
		{"headers map literal", []string{"--engine-override", "storage.net.http.headers={Authorization: Bearer TOPSECRET}"},
			`--engine-override "storage.net.http.headers={Authorization: '***'}"`},
		{"cookie header", []string{"--engine-override", "storage.net.http.headers.Cookie=sid=TOPSECRET"},
			`--engine-override storage.net.http.headers.Cookie=***`},
		{"proxy authorization header in another case", []string{"--engine-override=storage.net.http.headers.proxy-authorization=Basic TOPSECRET"},
			`--engine-override=storage.net.http.headers.proxy-authorization=***`},
		// Already masked before this change: unchanged.
		{"short with equals sign", []string{"-s=TOPSECRET"}, `-s=***`},
		{"long secret key", []string{"--secret-key", "TOPSECRET"}, `--secret-key ***`},
		{"auth secret override", []string{"--engine-override", "storage.auth.secret=TOPSECRET"}, `--engine-override storage.auth.secret=***`},
		{"auth token override", []string{"--engine-override", "storage.auth.token=TOPSECRET"}, `--engine-override storage.auth.token=***`},
		{"auth token header", []string{"--engine-override", "storage.net.http.headers.X-Auth-Token=TOPSECRET"},
			`--engine-override storage.net.http.headers.X-Auth-Token=***`},
		// Not known secrets: kept as typed.
		{"driver threads", []string{"--engine-override", "storage.driver.threads=6"}, `--engine-override storage.driver.threads=6`},
		{"uri args map literal", []string{"--engine-override", `storage.net.http.uri.args={tid: "0012"}`},
			`--engine-override "storage.net.http.uri.args={tid: \"0012\"}"`},
		{"node addresses", []string{"--engine-override", `storage.net.node.addrs=["user:pw@192.0.2.1:9000"]`},
			`--engine-override "storage.net.node.addrs=[\"user:pw@192.0.2.1:9000\"]"`},
		{"other header", []string{"--engine-override", "storage.net.http.headers.X-Trace=TOPSECRET"},
			`--engine-override storage.net.http.headers.X-Trace=TOPSECRET`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"spt", "run", "write"}, tc.args...)
			if got, want := FormatForArtifact(args), "spt run write "+tc.want; got != want {
				t.Fatalf("FormatForArtifact(%q)\nwant: %s\ngot:  %s", tc.args, want, got)
			}
		})
	}
}

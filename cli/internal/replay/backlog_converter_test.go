package replay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// TestBacklogConverterClasses locks the converter's outcome for one representative scenario per
// class of conversion outcome, so a change alters exactly the intended class and nothing else.
//
// Fixtures and expectations live in testdata/backlog/manifest.json.
//
//	disposition "lock" => by-design unsupported; converterClass must NOT change.
//	disposition "fix"  => a supported or planned conversion. When a planned one is
//	                      implemented, set the fixture's converterClass to "" (expect
//	                      success) in manifest.json and add a positive assertion on
//	                      the generated scenario.
//
// converterClass is the class the converter emits, asserted via ErrorClass.
type backlogFixture struct {
	File           string `json:"file"`
	Format         string `json:"format"`
	ConverterClass string `json:"converterClass"`
	Disposition    string `json:"disposition"`
	Note           string `json:"note"`
}

type backlogManifest struct {
	Fixtures []backlogFixture `json:"fixtures"`
}

func TestBacklogConverterClasses(t *testing.T) {
	dir := filepath.Join("testdata", "backlog")
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var manifest backlogManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	if len(manifest.Fixtures) == 0 {
		t.Fatal("manifest has no fixtures")
	}

	opts := Options{
		Endpoints:     []string{"http://10.0.0.1:9020"},
		Bucket:        "replaybucket",
		Label:         "backlog",
		BaseTimestamp: "20260612.000000.000",
	}

	for _, fx := range manifest.Fixtures {
		fx := fx
		t.Run(fx.File, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join(dir, fx.File))
			if err != nil {
				t.Fatalf("read fixture: %v", err)
			}
			runScript := RunScript{Exports: map[string]string{}}

			var convErr error
			switch fx.Format {
			case "json":
				_, convErr = ConvertJSON(body, runScript, opts)
			case "js":
				_, convErr = ConvertJS(body, runScript, opts)
			default:
				t.Fatalf("unknown fixture format %q", fx.Format)
			}

			if fx.ConverterClass == "" {
				if convErr != nil {
					t.Fatalf("expected successful conversion, got class %q: %v", ErrorClass(convErr), convErr)
				}
				return
			}
			if convErr == nil {
				t.Fatalf("expected converter class %q but conversion succeeded; if you implemented %q, update manifest.json to expect success and add a positive assertion", fx.ConverterClass, fx.File)
			}
			if got := ErrorClass(convErr); got != fx.ConverterClass {
				t.Fatalf("converter class = %q, want %q (disposition=%s); err=%v", got, fx.ConverterClass, fx.Disposition, convErr)
			}
		})
	}
}

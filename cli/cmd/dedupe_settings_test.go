package cmd

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/dell/storage-performance-tool/cli/internal/constants"
	"github.com/dell/storage-performance-tool/cli/internal/scenario"
)

func fixedDedupeSalt() (uint64, error) { return 0x1234, nil }

func TestResolveDedupeSettingsMatrix(t *testing.T) {
	tests := []struct {
		name       string
		in         dedupeFlags
		wantErr    string
		wantRatio  float64
		wantUnit   string
		wantSalt   string
		wantDedupe bool
		wantNotice bool
	}{
		{name: "explicit ratio with explicit dedupable true", in: dedupeFlags{ratio: "3", ratioGiven: true, dedupable: true, dedupableGiven: true}, wantErr: "--object-data-dedupable cannot be combined"},
		{name: "explicit ratio with explicit dedupable false", in: dedupeFlags{ratio: "3", ratioGiven: true, dedupable: false, dedupableGiven: true}, wantErr: "--object-data-dedupable cannot be combined"},
		{name: "env ratio with env dedupable and no CLI override", in: dedupeFlags{ratio: "3", dedupable: true, dedupableEnv: true}, wantErr: constants.EnvObjectDataDedupable},
		{name: "explicit ratio beats env dedupable", in: dedupeFlags{ratio: "3", ratioGiven: true, dedupable: true, dedupableEnv: true}, wantRatio: 3, wantUnit: "128KiB", wantSalt: "0x0000000000001234", wantDedupe: true},
		{name: "explicit dedupable beats env ratio", in: dedupeFlags{ratio: "3", unit: "4KiB", salt: "7", dedupable: false, dedupableGiven: true}, wantDedupe: false, wantNotice: true},
		{name: "explicit unit without active ratio", in: dedupeFlags{ratio: "0", ratioGiven: true, unit: "128KiB", unitGiven: true, dedupable: true}, wantErr: "need an active --object-data-dedupe-ratio"},
		{name: "explicit salt without active ratio", in: dedupeFlags{salt: "7", saltGiven: true, dedupable: true}, wantErr: "need an active --object-data-dedupe-ratio"},
		{name: "env unit and salt without active ratio are dropped", in: dedupeFlags{unit: "4KiB", salt: "7", dedupable: true}, wantDedupe: true},
		{name: "explicit 0 cancels env ratio with env unit and salt", in: dedupeFlags{ratio: "0", ratioGiven: true, unit: "4KiB", salt: "7", dedupable: true}, wantDedupe: true},
		{name: "ratio 0 never conflicts with explicit dedupable", in: dedupeFlags{ratio: "0", ratioGiven: true, dedupable: false, dedupableGiven: true}, wantDedupe: false},
		{name: "unparseable ratio", in: dedupeFlags{ratio: "3:2", ratioGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-ratio"},
		{name: "unit below 4KiB", in: dedupeFlags{ratio: "3", ratioGiven: true, unit: "3KiB", unitGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-unit"},
		{name: "unit not a power of two", in: dedupeFlags{ratio: "3", ratioGiven: true, unit: "6KiB", unitGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-unit"},
		{name: "unit above 4MiB without layer override", in: dedupeFlags{ratio: "3", ratioGiven: true, unit: "8MiB", unitGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-unit"},
		{name: "unit above 4MiB with layer override", in: dedupeFlags{ratio: "3", ratioGiven: true, unit: "8MiB", unitGiven: true, dedupable: true, layerOverridden: true}, wantRatio: 3, wantUnit: "8MiB", wantSalt: "0x0000000000001234", wantDedupe: true},
		{name: "bad salt", in: dedupeFlags{ratio: "3", ratioGiven: true, salt: "-1", saltGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-salt"},
		{name: "explicit zero salt is refused", in: dedupeFlags{ratio: "3", ratioGiven: true, salt: "0", saltGiven: true, dedupable: true}, wantErr: "salt 0 means no salt; give a nonzero salt or omit it to draw one"},
		{name: "explicit 0X salt is read as hex", in: dedupeFlags{ratio: "3", ratioGiven: true, salt: "0X1f", saltGiven: true, dedupable: true}, wantRatio: 3, wantUnit: "128KiB", wantSalt: "0x000000000000001f", wantDedupe: true},
		{name: "explicit empty ratio is refused even with an env ratio", in: dedupeFlags{ratio: "", ratioGiven: true, dedupable: true, dedupableEnv: true}, wantErr: "--object-data-dedupe-ratio value: the value is empty"},
		{name: "explicit empty unit is refused", in: dedupeFlags{ratio: "3", ratioGiven: true, unit: "", unitGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-unit value: the value is empty"},
		{name: "explicit empty salt is refused", in: dedupeFlags{ratio: "3", ratioGiven: true, salt: "", saltGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-salt value: the value is empty"},
		{name: "explicit empty ratio is refused when the ratio is off", in: dedupeFlags{ratio: "", ratioGiven: true, dedupable: true}, wantErr: "--object-data-dedupe-ratio value: the value is empty"},
		{name: "salt drawn when ratio active and none given", in: dedupeFlags{ratio: "2.5:1", ratioGiven: true, dedupable: true}, wantRatio: 2.5, wantUnit: "128KiB", wantSalt: "0x0000000000001234", wantDedupe: true},
		{name: "unit spelled with a space is emitted without one", in: dedupeFlags{ratio: "3", ratioGiven: true, unit: "128 KiB", unitGiven: true, dedupable: true}, wantRatio: 3, wantUnit: "128KiB", wantSalt: "0x0000000000001234", wantDedupe: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveDedupeSettings(tt.in, fixedDedupeSalt)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v; want one containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.ratio != tt.wantRatio || got.unit != tt.wantUnit || got.salt != tt.wantSalt || got.dedupable != tt.wantDedupe {
				t.Errorf("got ratio=%v unit=%q salt=%q dedupable=%v; want ratio=%v unit=%q salt=%q dedupable=%v",
					got.ratio, got.unit, got.salt, got.dedupable, tt.wantRatio, tt.wantUnit, tt.wantSalt, tt.wantDedupe)
			}
			if (got.notice != "") != tt.wantNotice {
				t.Errorf("notice = %q; wantNotice %v", got.notice, tt.wantNotice)
			}
		})
	}
}

func TestResolveDedupeSettingsDrawsSaltOnlyWhenActive(t *testing.T) {
	calls := 0
	draw := func() (uint64, error) { calls++; return 1, nil }
	if _, err := resolveDedupeSettings(dedupeFlags{ratio: "0", ratioGiven: true, dedupable: true}, draw); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("inactive ratio drew %d salts; want 0", calls)
	}
	if _, err := resolveDedupeSettings(dedupeFlags{ratio: "3", ratioGiven: true, dedupable: true}, draw); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("active ratio drew %d salts; want 1", calls)
	}
	if _, err := resolveDedupeSettings(dedupeFlags{ratio: "3", ratioGiven: true, dedupable: true}, func() (uint64, error) {
		return 0, errors.New("no entropy")
	}); err == nil {
		t.Fatal("a failed salt draw must be an error")
	}
}

func TestValidateDedupeEnvRefusesMalformedValueEvenWhenOverridden(t *testing.T) {
	t.Setenv(constants.EnvObjectDataDedupeRatio, "abc")
	if err := validateDedupeEnv(scenario.DedupeUnitMaxDefault); err == nil || !strings.Contains(err.Error(), constants.EnvObjectDataDedupeRatio) {
		t.Fatalf("validateDedupeEnv with bad ratio = %v; want refusal naming %s", err, constants.EnvObjectDataDedupeRatio)
	}
	t.Setenv(constants.EnvObjectDataDedupeRatio, "3")
	t.Setenv(constants.EnvObjectDataDedupeSalt, "-1")
	if err := validateDedupeEnv(scenario.DedupeUnitMaxDefault); err == nil || !strings.Contains(err.Error(), constants.EnvObjectDataDedupeSalt) {
		t.Fatalf("validateDedupeEnv with bad salt = %v; want refusal naming %s", err, constants.EnvObjectDataDedupeSalt)
	}
}

func TestFormatScenarioParamsShowsTheDedupeRatioOnlyWhenActive(t *testing.T) {
	base := scenario.Params{WorkloadType: "write", Endpoint: "http://127.0.0.1:9", Threads: 1, ObjectSize: "1MB", Duration: "10s"}

	inactive := formatScenarioParams(base)
	if strings.Contains(inactive, "Dedupe") {
		t.Fatalf("inactive ratio printed a dedupe line:\n%s", inactive)
	}

	active := base
	active.ObjectDataDedupeRatio = 3
	active.ObjectDataDedupeUnit = "128KiB"
	active.ObjectDataDedupeSalt = "0x000000000000001f"
	want := "Dedupe Ratio: 3 (unit 128KiB, salt 0x000000000000001f)"
	if got := formatScenarioParams(active); !strings.Contains(got, want) {
		t.Fatalf("active ratio output lacks %q:\n%s", want, got)
	}
}

func TestWriteDedupePartSizeWarning(t *testing.T) {
	tests := []struct {
		name     string
		params   scenario.Params
		wantWarn bool
	}{
		{name: "part size not a multiple of the unit", params: scenario.Params{PartSize: "5500000", ObjectDataDedupeRatio: 3, ObjectDataDedupeUnit: "128KiB"}, wantWarn: true},
		{name: "part size a multiple of the unit", params: scenario.Params{PartSize: "4MiB", ObjectDataDedupeRatio: 3, ObjectDataDedupeUnit: "128KiB"}},
		{name: "ratio inactive", params: scenario.Params{PartSize: "5500000"}},
		{name: "part size ignored by the run", params: scenario.Params{ObjectDataDedupeRatio: 3, ObjectDataDedupeUnit: "128KiB"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			writeDedupePartSizeWarning(&out, tt.params)
			if got := out.Len() > 0; got != tt.wantWarn {
				t.Errorf("warning printed = %v (%q); want %v", got, out.String(), tt.wantWarn)
			}
		})
	}
}

package scenario

import (
	"strings"
	"testing"
)

func TestParseDedupeRatio(t *testing.T) {
	valid := map[string]float64{
		"3": 3, "2.5": 2.5, "3:1": 3, "2.5:1": 2.5, "0": 0, "10000": 10000, "1": 1,
	}
	for raw, want := range valid {
		got, err := ParseDedupeRatio(raw)
		if err != nil || got != want {
			t.Errorf("ParseDedupeRatio(%q) = %v, %v; want %v", raw, got, err, want)
		}
	}
	refused := []string{
		"3:2", "abc", "-1", "-0", "-0:1", "0:1", "3:1.0", "3:1:1", "3:0", "0.5", "0.5:1",
		"10000.5", "10001", "NaN", "Inf", "infinity", "0x1p3", "1e3", "1_000", "", ".5", "3.",
	}
	for _, raw := range refused {
		if _, err := ParseDedupeRatio(raw); err == nil {
			t.Errorf("ParseDedupeRatio(%q) accepted; want refusal", raw)
		}
	}
}

func TestParseDedupeUnit(t *testing.T) {
	for raw, want := range map[string]int64{"128KiB": 128 << 10, "128 KiB": 128 << 10, "4KiB": 4 << 10, "4MiB": 4 << 20, "131072": 128 << 10} {
		got, err := ParseDedupeUnit(raw, DedupeUnitMaxDefault)
		if err != nil || got != want {
			t.Errorf("ParseDedupeUnit(%q) = %d, %v; want %d", raw, got, err, want)
		}
	}
	refused := []string{"6KiB", "3KiB", "0KiB", "8MiB", "abc"}
	for _, raw := range refused {
		if _, err := ParseDedupeUnit(raw, DedupeUnitMaxDefault); err == nil {
			t.Errorf("ParseDedupeUnit(%q) accepted; want refusal", raw)
		}
	}
}

func TestFormatDedupeUnit(t *testing.T) {
	for bytes, want := range map[int64]string{4 << 10: "4KiB", 128 << 10: "128KiB", 4 << 20: "4MiB"} {
		if got := FormatDedupeUnit(bytes); got != want {
			t.Errorf("FormatDedupeUnit(%d) = %q; want %q", bytes, got, want)
		}
	}
}

func TestParseDedupeSalt(t *testing.T) {
	valid := map[string]uint64{
		"0x1F": 0x1F, "0X1F": 0x1F, "31": 31, "0": 0, "18446744073709551615": 1<<64 - 1, "010": 10,
	}
	for raw, want := range valid {
		got, err := ParseDedupeSalt(raw)
		if err != nil || got != want {
			t.Errorf("ParseDedupeSalt(%q) = %d, %v; want %d", raw, got, err, want)
		}
	}
	for _, raw := range []string{"-1", "0b101", "0o7", "18446744073709551616", "0xzz", ""} {
		if _, err := ParseDedupeSalt(raw); err == nil {
			t.Errorf("ParseDedupeSalt(%q) accepted; want refusal", raw)
		}
	}
	if got := FormatDedupeSalt(0); got != "0x0000000000000000" {
		t.Errorf("FormatDedupeSalt(0) = %q", got)
	}
}

func TestDedupeRatioBlockIsWrittenOnlyWhenActive(t *testing.T) {
	base := Params{
		WorkloadType: "write", Endpoint: "http://minio:9000", AccessKey: "testkey",
		SecretKey: "testsecret", Bucket: "testbucket", Threads: 4, ObjectDataDedupable: true,
	}
	off, err := GenerateDefaults(base)
	if err != nil {
		t.Fatalf("GenerateDefaults(off) error: %v", err)
	}
	if strings.Contains(string(off), "dedupe") {
		t.Fatalf("inactive ratio wrote a dedupe block:\n%s", off)
	}

	on := base
	on.ObjectDataDedupeRatio = 3
	on.ObjectDataDedupeUnit = "128KiB"
	on.ObjectDataDedupeSalt = FormatDedupeSalt(0xff)
	data, err := GenerateDefaults(on)
	if err != nil {
		t.Fatalf("GenerateDefaults(on) error: %v", err)
	}
	raw := string(data)
	for _, want := range []string{"dedupe:", "ratio: 3", "unit: 128KiB", `salt: "0x00000000000000ff"`} {
		if !strings.Contains(raw, want) {
			t.Errorf("active ratio output lacks %q:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "dedupable") {
		t.Errorf("active ratio output must not contain dedupable beside the ratio:\n%s", raw)
	}

	again, err := GenerateDefaults(on)
	if err != nil {
		t.Fatalf("GenerateDefaults(repeat) error: %v", err)
	}
	if string(again) != raw {
		t.Errorf("repeated GenerateDefaults from one Params differs:\n%s\n---\n%s", raw, again)
	}
}

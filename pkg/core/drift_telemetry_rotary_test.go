package core

import "testing"

func TestDriftTelemetryRotary_Summary(t *testing.T) {
	rotary := NewDriftTelemetryRotary(5)
	for i := 1; i <= 7; i++ {
		rotary.Record("cluster-us", 2, int64(i*15))
	}

	summary := rotary.GetSummary()
	if summary.SampleCount != 5 || summary.TotalDrifted != 10 || summary.P50ScanMillis <= 0 {
		t.Fatalf("unexpected drift summary: %+v", summary)
	}
}

func TestDriftTelemetryRotary_ClampNegativesAndReset(t *testing.T) {
	rotary := NewDriftTelemetryRotary(4)
	rotary.Record("  cluster-eu  ", -3, -25)
	summary := rotary.GetSummary()
	if summary.TotalDrifted != 0 || summary.P50ScanMillis != 0 {
		t.Fatalf("expected negative values clamped to 0, got %+v", summary)
	}
	if rotary.buffer[0].ResourceGroup != "cluster-eu" {
		t.Fatalf("expected trimmed ResourceGroup, got %q", rotary.buffer[0].ResourceGroup)
	}

	rotary.Reset()
	if s := rotary.GetSummary(); s.SampleCount != 0 {
		t.Fatalf("expected 0 samples after Reset, got %d", s.SampleCount)
	}
}

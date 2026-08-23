package mapping

import (
	"testing"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/ingest"
)

func testService() *Service {
	return NewService(nil)
}

func TestApplyMapsFieldsAndFallback(t *testing.T) {
	def := "unknown"
	spec := &ProfileSpec{
		Rules: []RuleSpec{
			{Source: "dev", Target: "device_id"},
			{Source: "ts", Target: "collected_at"},
			{Source: "m", Target: "metric_name"},
			{Source: "v", Target: "metric_value"},
			{Source: "u", Target: "unit", Default: &def},
		},
	}
	raw := &ingest.RawRecord{Fields: map[string]string{
		"dev": "d1", "ts": "2024-01-01T00:00:00Z", "m": "temp", "v": "10.5",
	}}
	out := testService().Apply(raw, spec)
	if out["device_id"] != "d1" {
		t.Errorf("device_id = %q", out["device_id"])
	}
	if out["unit"] != "unknown" {
		t.Errorf("unit fallback = %q", out["unit"])
	}
}

func TestNormalizeValid(t *testing.T) {
	fields := map[string]string{
		"device_id": "d1", "collected_at": "2024-01-01 00:00:00",
		"metric_name": "temp", "metric_value": "23.5", "unit": "celsius",
	}
	rec, errs := Normalize(fields, nil, 1, 1)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if rec.DeviceID != "d1" || rec.MetricValue != 23.5 {
		t.Errorf("bad record: %+v", rec)
	}
}

func TestNormalizeMissingFields(t *testing.T) {
	rec, errs := Normalize(map[string]string{}, nil, 1, 1)
	if len(errs) == 0 {
		t.Fatal("expected errors for missing fields")
	}
	if rec.DeviceID != "" {
		t.Errorf("device_id should be empty")
	}
}

func TestNormalizeInvalidTime(t *testing.T) {
	fields := map[string]string{"device_id": "d1", "collected_at": "not-a-time", "metric_name": "t", "metric_value": "1"}
	_, errs := Normalize(fields, nil, 1, 1)
	found := false
	for _, e := range errs {
		if e.Code == "INVALID_TIME" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected INVALID_TIME, got %v", errs)
	}
}

func TestParseProfile(t *testing.T) {
	p := &domain.MappingProfile{
		Schema:  `{"device_id":"text"}`,
		Rules:   `[{"source":"a","target":"device_id"}]`,
		UnitMap: `{}`,
	}
	spec, err := testService().ParseProfile(p)
	if err != nil {
		t.Fatalf("ParseProfile: %v", err)
	}
	if len(spec.Rules) != 1 {
		t.Errorf("rules = %d", len(spec.Rules))
	}
}

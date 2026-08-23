package validate

import (
	"testing"
	"time"

	"telemetry-gateway/internal/domain"
)

func TestValidateSuccess(t *testing.T) {
	v := NewValidator(DefaultSpec())
	ts := time.Now()
	rec := &domain.Record{DeviceID: "d1", CollectedAt: ts, MetricName: "temperature", MetricValue: 25.0, Unit: "celsius"}
	fs := v.Validate(rec, []string{"device_id", "collected_at", "metric_name", "metric_value"})
	if len(fs) != 0 {
		t.Fatalf("expected no failures, got %v", fs)
	}
}

func TestValidateMissingRequired(t *testing.T) {
	v := NewValidator(DefaultSpec())
	rec := &domain.Record{}
	fs := v.Validate(rec, []string{"device_id", "metric_value"})
	if len(fs) != 2 {
		t.Fatalf("expected 2 failures, got %d", len(fs))
	}
}

func TestValidateInvalidUnit(t *testing.T) {
	v := NewValidator(DefaultSpec())
	rec := &domain.Record{DeviceID: "d1", CollectedAt: time.Now(), MetricName: "temperature", MetricValue: 25.0, Unit: "furlongs"}
	fs := v.Validate(rec, []string{"device_id", "collected_at", "metric_name", "metric_value"})
	found := false
	for _, f := range fs {
		if f.Code == "INVALID_UNIT" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected INVALID_UNIT, got %v", fs)
	}
}

func TestValidateOutOfRange(t *testing.T) {
	spec := DefaultSpec()
	min, max := 0.0, 100.0
	spec.Ranges = map[string]Range{"temperature": {Min: &min, Max: &max}}
	v := NewValidator(spec)
	rec := &domain.Record{DeviceID: "d1", CollectedAt: time.Now(), MetricName: "temperature", MetricValue: 999, Unit: "celsius"}
	fs := v.Validate(rec, []string{"device_id", "collected_at", "metric_name", "metric_value"})
	found := false
	for _, f := range fs {
		if f.Code == "OUT_OF_RANGE" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected OUT_OF_RANGE, got %v", fs)
	}
}

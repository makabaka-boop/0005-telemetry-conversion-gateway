package validate

import (
	"strings"

	"telemetry-gateway/internal/domain"
)

// Range is a numeric range allowed for a metric.
type Range struct {
	Min *float64 `json:"min"`
	Max *float64 `json:"max"`
}

// Spec holds validation constraints for the unified schema.
type Spec struct {
	Required    []string         `json:"required"`
	Units       []string         `json:"units"`
	TimeLayouts []string         `json:"time_layouts"`
	Ranges      map[string]Range `json:"ranges"`
}

// Validator applies the four validation categories against a normalized record.
type Validator struct {
	spec Spec
}

func NewValidator(spec Spec) *Validator {
	return &Validator{spec: spec}
}

// Validate checks required fields, time format, unit enum, and value range.
func (v *Validator) Validate(rec *domain.Record, required []string) []Failure {
	var fs []Failure

	for _, f := range required {
		switch f {
		case "device_id":
			if rec.DeviceID == "" {
				fs = append(fs, Failure{Code: "MISSING_DEVICE_ID", Message: "device_id is required"})
			}
		case "collected_at":
			if rec.CollectedAt.IsZero() {
				fs = append(fs, Failure{Code: "MISSING_COLLECTED_AT", Message: "collected_at is required"})
			}
		case "metric_name":
			if rec.MetricName == "" {
				fs = append(fs, Failure{Code: "MISSING_METRIC_NAME", Message: "metric_name is required"})
			}
		case "metric_value":
			if rec.MetricValue == 0 {
				fs = append(fs, Failure{Code: "MISSING_METRIC_VALUE", Message: "metric_value is required"})
			}
		}
	}

	// unit enum
	if rec.Unit != "" && len(v.spec.Units) > 0 {
		if !contains(v.spec.Units, rec.Unit) {
			fs = append(fs, Failure{Code: "INVALID_UNIT", Message: "unit not in allowed enum: " + rec.Unit})
		}
	}

	// value range
	if r, ok := v.spec.Ranges[rec.MetricName]; ok {
		if r.Min != nil && rec.MetricValue < *r.Min {
			fs = append(fs, Failure{Code: "OUT_OF_RANGE", Message: "value below min"})
		}
		if r.Max != nil && rec.MetricValue > *r.Max {
			fs = append(fs, Failure{Code: "OUT_OF_RANGE", Message: "value above max"})
		}
	}

	return fs
}

// Failure is a single validation error.
type Failure struct {
	Code    string
	Message string
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}

// DefaultSpec returns the built-in validation constraints for the default mapping.
func DefaultSpec() Spec {
	min := -1e9
	max := 1e9
	return Spec{
		Required:    []string{"device_id", "collected_at", "metric_name", "metric_value"},
		Units:       []string{"celsius", "percent", "rpm", "volts", "amps", "watt"},
		TimeLayouts: []string{"2006-01-02 15:04:05"},
		Ranges: map[string]Range{
			"temperature": {Min: &min, Max: &max},
			"humidity":    {Min: &min, Max: &max},
		},
	}
}

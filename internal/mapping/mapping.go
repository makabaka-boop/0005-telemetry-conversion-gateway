package mapping

import (
	"encoding/json"
	"time"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
	"telemetry-gateway/internal/ingest"
)

// RuleSpec describes how to map a heterogeneous field to the unified schema.
type RuleSpec struct {
	Source  string  `json:"source"`
	Target  string  `json:"target"`
	Default *string `json:"default,omitempty"`
}

// ProfileSpec is the JSON representation of a MappingProfile's rules.
type ProfileSpec struct {
	Schema         map[string]string `json:"schema"`
	Rules          []RuleSpec        `json:"rules"`
	UnitMap        map[string]string `json:"unit_map"`
	RequiredFields []string          `json:"required"`
}

// Required returns the list of required fields, defaulting to the core four.
func (p *ProfileSpec) Required() []string {
	if len(p.RequiredFields) > 0 {
		return p.RequiredFields
	}
	return []string{"device_id", "collected_at", "metric_name", "metric_value"}
}

// Service applies mapping rules and parses profiles.
type Service struct {
	repo Repo
}

// Repo loads mapping profiles from the store.
type Repo interface {
	GetMappingByVersion(version string) (*domain.MappingProfile, error)
}

func NewService(repo Repo) *Service {
	return &Service{repo: repo}
}

// ParseProfile parses raw profile fields into a ProfileSpec.
func (s *Service) ParseProfile(p *domain.MappingProfile) (*ProfileSpec, error) {
	spec := &ProfileSpec{UnitMap: map[string]string{}}
	if p == nil {
		return spec, nil
	}
	if p.Schema != "" {
		if err := json.Unmarshal([]byte(p.Schema), &spec.Schema); err != nil {
			return nil, errs.Internal("invalid schema json: " + err.Error())
		}
	}
	if p.Rules != "" {
		if err := json.Unmarshal([]byte(p.Rules), &spec.Rules); err != nil {
			return nil, errs.Internal("invalid rules json: " + err.Error())
		}
	}
	if p.UnitMap != "" {
		if err := json.Unmarshal([]byte(p.UnitMap), &spec.UnitMap); err != nil {
			return nil, errs.Internal("invalid unit_map json: " + err.Error())
		}
	}
	if p.RequiredFields != "" {
		if err := json.Unmarshal([]byte(p.RequiredFields), &spec.RequiredFields); err != nil {
			return nil, errs.Internal("invalid required_fields json: " + err.Error())
		}
	}
	return spec, nil
}

// Apply maps a raw record to normalized fields using the profile spec.
func (s *Service) Apply(raw *ingest.RawRecord, spec *ProfileSpec) map[string]string {
	out := make(map[string]string)
	for _, rule := range spec.Rules {
		v, ok := raw.Fields[rule.Source]
		if !ok || v == "" {
			if rule.Default != nil {
				v = *rule.Default
			}
		}
		out[rule.Target] = v
	}
	// ensure non-rule fields pass-through nothing; only mapped fields are emitted
	return out
}

// Normalize converts mapped fields into a domain.Record-ready struct.
func Normalize(fields map[string]string, unitMap map[string]string, jobID int64, lineNo int64) (*domain.Record, []FieldError) {
	var errsOut []FieldError

	deviceID := fields["device_id"]
	if deviceID == "" {
		errsOut = append(errsOut, FieldError{Code: "MISSING_DEVICE_ID", Message: "device_id is required"})
	}

	collectedAt := fields["collected_at"]
	if collectedAt == "" {
		errsOut = append(errsOut, FieldError{Code: "MISSING_COLLECTED_AT", Message: "collected_at is required"})
	}

	metricName := fields["metric_name"]
	if metricName == "" {
		errsOut = append(errsOut, FieldError{Code: "MISSING_METRIC_NAME", Message: "metric_name is required"})
	}

	metricValueRaw := fields["metric_value"]
	unit := fields["unit"]

	rec := &domain.Record{JobID: jobID, DeviceID: deviceID, MetricName: metricName, Unit: unit, LineNo: lineNo}

	if collectedAt != "" {
		t, err := parseTime(collectedAt)
		if err != nil {
			errsOut = append(errsOut, FieldError{Code: "INVALID_TIME", Message: "invalid collected_at: " + collectedAt})
		} else {
			rec.CollectedAt = t
		}
	}

	if metricValueRaw != "" {
		v, err := parseValue(metricValueRaw)
		if err != nil {
			errsOut = append(errsOut, FieldError{Code: "INVALID_VALUE", Message: "invalid metric_value: " + metricValueRaw})
		} else {
			rec.MetricValue = v
		}
	}

	if len(errsOut) > 0 {
		return rec, errsOut
	}
	return rec, nil
}

type FieldError struct {
	Code    string
	Message string
}

func parseTime(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errs.Validation("invalid time format")
}

func parseValue(s string) (float64, error) {
	var f float64
	if err := json.Unmarshal([]byte(s), &f); err == nil {
		return f, nil
	}
	return 0, errs.Validation("invalid numeric value")
}

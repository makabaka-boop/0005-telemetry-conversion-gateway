package domain

import "time"

// Format is the input file format.
type Format string

const (
	FormatCSV   Format = "csv"
	FormatJSONL Format = "jsonl"
	FormatXML   Format = "xml"
)

// JobState is the lifecycle state of a conversion job.
type JobState string

const (
	StatePending   JobState = "PENDING"
	StateRunning   JobState = "RUNNING"
	StateSucceeded JobState = "SUCCEEDED"
	StateFailed    JobState = "FAILED"
	StatePartial   JobState = "PARTIAL"
)

// Job is a conversion job.
type Job struct {
	ID             int64
	InputSource    string
	Format         Format
	MappingVersion string
	State          JobState
	TotalRecords   int64
	SuccessCount   int64
	BadCount       int64
	StartedAt      *time.Time
	FinishedAt     *time.Time
	InputSHA256    string
	CreatedAt      time.Time
}

// MappingProfile maps heterogeneous fields to a unified schema.
type MappingProfile struct {
	ID             int64
	Name           string
	Version        string
	Schema         string
	Rules          string
	UnitMap        string
	RequiredFields string
	Status         string
	Active         bool
	PublishedAt    *time.Time
	CreatedAt      time.Time
}

// MappingStatus describes the lifecycle of a mapping profile version.
type MappingStatus string

const (
	MappingDraft     MappingStatus = "draft"
	MappingPublished MappingStatus = "published"
)

// IsDraft reports whether the version is still editable.
func (m MappingStatus) IsDraft() bool { return m == MappingDraft }

// IsPublished reports whether the version is usable by jobs.
func (m MappingStatus) IsPublished() bool { return m == MappingPublished }

// Record is a normalized telemetry record.
type Record struct {
	ID          int64
	JobID       int64
	DeviceID    string
	CollectedAt time.Time
	MetricName  string
	MetricValue float64
	Unit        string
	RawOffset   int64
	LineNo      int64
	CreatedAt   time.Time
}

// BadRecord is an isolated invalid record.
type BadRecord struct {
	ID              int64
	JobID           int64
	LineNo          int64
	RawPayload      string
	DeferredPayload []byte `json:"-"`
	ReasonCode      string
	ReasonMessage   string
	CreatedAt       time.Time
}

// PayloadString returns the available representation of the invalid row.
func (b *BadRecord) PayloadString() string {
	if b == nil {
		return ""
	}
	if b.DeferredPayload != nil {
		return string(b.DeferredPayload)
	}
	return b.RawPayload
}

// JobRun records one run of a job (for idempotent reruns).
type JobRun struct {
	ID             int64
	JobID          int64
	RunNo          int
	State          JobState
	MappingVersion string
	StartedAt      time.Time
	FinishedAt     *time.Time
}

// IsTerminal reports whether the state is a terminal state.
func (s JobState) IsTerminal() bool {
	return s == StateSucceeded || s == StateFailed || s == StatePartial
}

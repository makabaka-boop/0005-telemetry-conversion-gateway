package service

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/ingest"
	"telemetry-gateway/internal/mapping"
	"telemetry-gateway/internal/store"
)

const rawPayloadDriverName = "service_raw_payload_regression"

var (
	registerRawPayloadDriver sync.Once
	rawPayloadSQLDriver      = &captureBadRecordDriver{}
)

func TestJSONLBadRecordsPreserveDistinctRawPayloadAcrossDeferredBatchPersistence(t *testing.T) {
	const (
		jobID  = int64(41)
		runNo  = 1
		first  = `{"device_id":"device-a","collected_at":"2026-08-21T12:00:00Z","metric_name":"temperature","metric_value":"bad-one","unit":"celsius"}`
		second = `{"device_id":"device-a","collected_at":"2026-08-21T12:00:00Z","metric_name":"temperature","metric_value":"bad-two","unit":"celsius"}`
	)
	if len(first) != len(second) {
		t.Fatalf("test records must have equal length: first=%d second=%d", len(first), len(second))
	}

	registerRawPayloadDriver.Do(func() {
		sql.Register(rawPayloadDriverName, rawPayloadSQLDriver)
	})
	rawPayloadSQLDriver.reset()
	db, err := sql.Open(rawPayloadDriverName, "capture")
	if err != nil {
		t.Fatalf("open in-memory SQL capture: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	repo := repoBackedByDB(t, db)
	badDir := t.TempDir()
	svc := New(repo, mapping.NewService(nil), badDir, t.TempDir())
	spec := defaultV1Spec()
	reader := ingest.NewJSONLReader(strings.NewReader(first+"\n"+second+"\n"), 64*1024)
	run := &domain.JobRun{ID: 7, JobID: jobID, RunNo: runNo, State: domain.StateRunning, MappingVersion: "v1"}

	if err := svc.process(context.Background(), jobID, run, spec, reader, 0); err != nil {
		t.Fatalf("process two invalid JSONL records: %v", err)
	}

	want := []badRecordExpectation{
		{LineNo: 1, RawPayload: first, ReasonCode: "INVALID_VALUE", ReasonMessage: "invalid metric_value: bad-one"},
		{LineNo: 2, RawPayload: second, ReasonCode: "INVALID_VALUE", ReasonMessage: "invalid metric_value: bad-two"},
	}
	if len(want) >= checkpointEvery {
		t.Fatalf("test requires a deferred final flush: records=%d checkpointEvery=%d", len(want), checkpointEvery)
	}
	dbRecords, err := repo.ListBadRecords(context.Background(), jobID, runNo)
	if err != nil {
		t.Fatalf("query persisted bad records: %v", err)
	}
	assertDatabaseBadRecords(t, dbRecords, want)

	isolationData, err := os.ReadFile(svc.BadRecordsFilePath(jobID, runNo))
	if err != nil {
		t.Fatalf("read bad-record isolation file: %v", err)
	}
	assertIsolationFile(t, isolationData, want)
}

type badRecordExpectation struct {
	LineNo        int64
	RawPayload    string
	ReasonCode    string
	ReasonMessage string
}

func defaultV1Spec() *mapping.ProfileSpec {
	return &mapping.ProfileSpec{
		Schema: map[string]string{
			"device_id": "text", "collected_at": "timestamp", "metric_name": "text",
			"metric_value": "double", "unit": "text",
		},
		Rules: []mapping.RuleSpec{
			{Source: "device_id", Target: "device_id"},
			{Source: "collected_at", Target: "collected_at"},
			{Source: "metric_name", Target: "metric_name"},
			{Source: "metric_value", Target: "metric_value"},
			{Source: "unit", Target: "unit"},
		},
		UnitMap:        map[string]string{},
		RequiredFields: []string{"device_id", "collected_at", "metric_name", "metric_value"},
	}
}

func assertDatabaseBadRecords(t *testing.T, got []domain.BadRecord, want []badRecordExpectation) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("database bad-record count = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].LineNo != want[i].LineNo {
			t.Errorf("database record %d line_no = %d, want %d", i+1, got[i].LineNo, want[i].LineNo)
		}
		if got[i].RawPayload != want[i].RawPayload {
			t.Errorf("database record %d raw_payload = %q, want %q", i+1, got[i].RawPayload, want[i].RawPayload)
		}
		if got[i].ReasonCode != want[i].ReasonCode {
			t.Errorf("database record %d reason_code = %q, want %q", i+1, got[i].ReasonCode, want[i].ReasonCode)
		}
		if got[i].ReasonMessage != want[i].ReasonMessage {
			t.Errorf("database record %d reason_message = %q, want %q", i+1, got[i].ReasonMessage, want[i].ReasonMessage)
		}
	}
}

func assertIsolationFile(t *testing.T, data []byte, want []badRecordExpectation) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != len(want) {
		t.Fatalf("isolation-file record count = %d, want %d; contents=%q", len(lines), len(want), data)
	}
	for i := range want {
		var got struct {
			LineNo        int64  `json:"line_no"`
			RawPayload    string `json:"raw_payload"`
			ReasonCode    string `json:"reason_code"`
			ReasonMessage string `json:"reason_message"`
		}
		if err := json.Unmarshal([]byte(lines[i]), &got); err != nil {
			t.Fatalf("decode isolation-file record %d: %v", i+1, err)
		}
		if got.LineNo != want[i].LineNo {
			t.Errorf("isolation-file record %d line_no = %d, want %d", i+1, got.LineNo, want[i].LineNo)
		}
		if got.RawPayload != want[i].RawPayload {
			t.Errorf("isolation-file record %d raw_payload = %q, want %q", i+1, got.RawPayload, want[i].RawPayload)
		}
		if got.ReasonCode != want[i].ReasonCode {
			t.Errorf("isolation-file record %d reason_code = %q, want %q", i+1, got.ReasonCode, want[i].ReasonCode)
		}
		if got.ReasonMessage != want[i].ReasonMessage {
			t.Errorf("isolation-file record %d reason_message = %q, want %q", i+1, got.ReasonMessage, want[i].ReasonMessage)
		}
	}
}

func repoBackedByDB(t *testing.T, db *sql.DB) *store.Repo {
	t.Helper()
	repo := &store.Repo{}
	field := reflect.ValueOf(repo).Elem().FieldByName("db")
	if !field.IsValid() {
		t.Fatal("store.Repo no longer has a db field")
	}
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(db))
	return repo
}

type capturedBadRecord struct {
	ID            int64
	JobID         int64
	RunNo         int
	LineNo        int64
	RawPayload    string
	ReasonCode    string
	ReasonMessage string
}

type captureBadRecordDriver struct {
	mu      sync.Mutex
	records []capturedBadRecord
}

func (d *captureBadRecordDriver) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.records = nil
}

func (d *captureBadRecordDriver) Open(string) (driver.Conn, error) {
	return &captureBadRecordConn{driver: d}, nil
}

type captureBadRecordConn struct {
	driver *captureBadRecordDriver
}

func (c *captureBadRecordConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepared statements are not supported by capture driver")
}

func (c *captureBadRecordConn) Close() error { return nil }

func (c *captureBadRecordConn) Begin() (driver.Tx, error) {
	return &captureBadRecordTx{}, nil
}

func (c *captureBadRecordConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &captureBadRecordTx{}, nil
}

func (c *captureBadRecordConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(query, "INSERT INTO bad_records") {
		if len(args) != 6 {
			return nil, fmt.Errorf("bad_records insert received %d arguments", len(args))
		}
		c.driver.mu.Lock()
		defer c.driver.mu.Unlock()
		c.driver.records = append(c.driver.records, capturedBadRecord{
			ID:            int64(len(c.driver.records) + 1),
			JobID:         asInt64(args[0].Value),
			RunNo:         int(asInt64(args[1].Value)),
			LineNo:        asInt64(args[2].Value),
			RawPayload:    fmt.Sprint(args[3].Value),
			ReasonCode:    fmt.Sprint(args[4].Value),
			ReasonMessage: fmt.Sprint(args[5].Value),
		})
	}
	return driver.RowsAffected(1), nil
}

func (c *captureBadRecordConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.driver.mu.Lock()
	defer c.driver.mu.Unlock()
	jobID, runNo := int64(0), 0
	if len(args) > 0 {
		jobID = asInt64(args[0].Value)
	}
	if len(args) > 1 {
		runNo = int(asInt64(args[1].Value))
	}
	if strings.Contains(query, "SELECT COUNT(*) FROM records") {
		return &captureRows{columns: []string{"count"}, values: [][]driver.Value{{int64(0)}}}, nil
	}
	if strings.Contains(query, "SELECT COUNT(*) FROM bad_records") {
		var count int64
		for _, record := range c.driver.records {
			if record.JobID == jobID && record.RunNo == runNo {
				count++
			}
		}
		return &captureRows{columns: []string{"count"}, values: [][]driver.Value{{count}}}, nil
	}
	if strings.Contains(query, "SELECT id, job_id, line_no, raw_payload, reason_code, reason_message, created_at") {
		rows := &captureRows{columns: []string{"id", "job_id", "line_no", "raw_payload", "reason_code", "reason_message", "created_at"}}
		for _, record := range c.driver.records {
			if record.JobID == jobID && record.RunNo == runNo {
				rows.values = append(rows.values, []driver.Value{
					record.ID, record.JobID, record.LineNo, record.RawPayload,
					record.ReasonCode, record.ReasonMessage, time.Unix(0, 0),
				})
			}
		}
		return rows, nil
	}
	return nil, fmt.Errorf("unexpected query: %s", strings.TrimSpace(query))
}

type captureBadRecordTx struct{}

func (*captureBadRecordTx) Commit() error   { return nil }
func (*captureBadRecordTx) Rollback() error { return nil }

type captureRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r *captureRows) Columns() []string { return r.columns }
func (r *captureRows) Close() error      { return nil }

func (r *captureRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

func asInt64(value any) int64 {
	switch value := value.(type) {
	case int64:
		return value
	case int:
		return int64(value)
	default:
		panic(fmt.Sprintf("unexpected integer type %T", value))
	}
}

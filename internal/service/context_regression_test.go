package service

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/mapping"
	"telemetry-gateway/internal/store"
)

type contextRegressionState struct {
	mu         sync.Mutex
	job        domain.Job
	mapping    domain.MappingProfile
	run        domain.JobRun
	records    []domain.Record
	badRecords []domain.BadRecord
	checkpoint *domain.JobCheckpoint
}

var (
	contextRegressionDriverOnce sync.Once
	contextRegressionStates     sync.Map
)

type contextRegressionDriver struct{}

func (contextRegressionDriver) Open(name string) (driver.Conn, error) {
	v, ok := contextRegressionStates.Load(name)
	if !ok {
		return nil, fmt.Errorf("unknown test database %q", name)
	}
	return &contextRegressionConn{state: v.(*contextRegressionState)}, nil
}

type contextRegressionConn struct{ state *contextRegressionState }

func (c *contextRegressionConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("prepared statements are not used") }
func (c *contextRegressionConn) Close() error                         { return nil }
func (c *contextRegressionConn) Begin() (driver.Tx, error)            { return &contextRegressionTx{state: c.state}, nil }

func (c *contextRegressionConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &contextRegressionTx{state: c.state}, nil
}

func (c *contextRegressionConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.exec(query, args)
}

func (c *contextRegressionConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.query(query, args)
}

func (c *contextRegressionConn) exec(query string, args []driver.NamedValue) (driver.Result, error) {
	n := normalizeContextRegressionSQL(query)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	switch {
	case strings.Contains(n, "update jobs set state = 'running'"):
		c.state.job.State = domain.StateRunning
		now := time.Now()
		c.state.job.StartedAt = &now
	case strings.Contains(n, "update jobs set state = $2"):
		c.state.job.State = domain.JobState(args[1].Value.(string))
		c.state.job.TotalRecords = args[2].Value.(int64)
		c.state.job.SuccessCount = args[3].Value.(int64)
		c.state.job.BadCount = args[4].Value.(int64)
		now := time.Now()
		c.state.job.FinishedAt = &now
	case strings.Contains(n, "update job_runs set state = $2"):
		c.state.run.State = domain.JobState(args[1].Value.(string))
		now := time.Now()
		c.state.run.FinishedAt = &now
	case strings.Contains(n, "insert into records"):
		c.state.records = append(c.state.records, domain.Record{
			ID:           int64(len(c.state.records) + 1),
			JobID:        args[0].Value.(int64),
			DeviceID:     args[2].Value.(string),
			CollectedAt:  args[3].Value.(time.Time),
			MetricName:   args[4].Value.(string),
			MetricValue:  args[5].Value.(float64),
			Unit:         args[6].Value.(string),
			RawOffset:    args[7].Value.(int64),
			LineNo:       args[8].Value.(int64),
		})
	case strings.Contains(n, "insert into bad_records"):
		c.state.badRecords = append(c.state.badRecords, domain.BadRecord{
			JobID:         args[0].Value.(int64),
			LineNo:        args[2].Value.(int64),
			RawPayload:    args[3].Value.(string),
			ReasonCode:    args[4].Value.(string),
			ReasonMessage: args[5].Value.(string),
		})
	case strings.Contains(n, "insert into job_checkpoints"):
		c.state.checkpoint = &domain.JobCheckpoint{
			ID:         1,
			JobID:      args[0].Value.(int64),
			RunNo:      int(args[1].Value.(int64)),
			LastLine:   args[2].Value.(int64),
			LastOffset: args[3].Value.(int64),
			UpdatedAt:  time.Now(),
		}
	}
	return contextRegressionResult(1), nil
}

func (c *contextRegressionConn) query(query string, args []driver.NamedValue) (driver.Rows, error) {
	n := normalizeContextRegressionSQL(query)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	switch {
	case strings.Contains(n, "from jobs where id = $1"):
		j := c.state.job
		return &contextRegressionRows{
			columns: []string{"id", "input_source", "format", "mapping_version", "state", "total_records", "success_count", "bad_count", "started_at", "finished_at", "input_sha256", "created_at"},
			values: [][]driver.Value{{j.ID, j.InputSource, string(j.Format), j.MappingVersion, string(j.State), j.TotalRecords, j.SuccessCount, j.BadCount, j.StartedAt, j.FinishedAt, j.InputSHA256, j.CreatedAt}},
		}, nil
	case strings.Contains(n, "from mapping_profiles where version = $1"):
		p := c.state.mapping
		return &contextRegressionRows{
			columns: []string{"id", "name", "version", "schema", "rules", "unit_map", "required_fields", "status", "active", "published_at", "created_at"},
			values: [][]driver.Value{{p.ID, p.Name, p.Version, p.Schema, p.Rules, p.UnitMap, p.RequiredFields, p.Status, p.Active, p.PublishedAt, p.CreatedAt}},
		}, nil
	case strings.Contains(n, "coalesce(max(run_no), 0) from job_runs"):
		return &contextRegressionRows{columns: []string{"coalesce"}, values: [][]driver.Value{{int64(0)}}}, nil
	case strings.Contains(n, "from job_checkpoints where job_id = $1"):
		if c.state.checkpoint == nil {
			return &contextRegressionRows{columns: []string{"id", "job_id", "run_no", "last_line", "last_offset", "updated_at"}}, nil
		}
		cp := c.state.checkpoint
		return &contextRegressionRows{
			columns: []string{"id", "job_id", "run_no", "last_line", "last_offset", "updated_at"},
			values: [][]driver.Value{{cp.ID, cp.JobID, int64(cp.RunNo), cp.LastLine, cp.LastOffset, cp.UpdatedAt}},
		}, nil
	case strings.Contains(n, "count(*) from records"):
		return &contextRegressionRows{columns: []string{"count"}, values: [][]driver.Value{{int64(len(c.state.records))}}}, nil
	case strings.Contains(n, "count(*) from bad_records"):
		return &contextRegressionRows{columns: []string{"count"}, values: [][]driver.Value{{int64(len(c.state.badRecords))}}}, nil
	case strings.Contains(n, "select id, job_id, device_id, collected_at"):
		values := make([][]driver.Value, 0, len(c.state.records))
		for _, r := range c.state.records {
			values = append(values, []driver.Value{r.ID, r.JobID, r.DeviceID, r.CollectedAt, r.MetricName, r.MetricValue, r.Unit, r.RawOffset, r.LineNo, r.CreatedAt})
		}
		return &contextRegressionRows{columns: []string{"id", "job_id", "device_id", "collected_at", "metric_name", "metric_value", "unit", "raw_offset", "line_no", "created_at"}, values: values}, nil
	case strings.Contains(n, "insert into jobs"):
		return &contextRegressionRows{columns: []string{"id", "created_at"}, values: [][]driver.Value{{int64(1), time.Now()}}}, nil
	case strings.Contains(n, "insert into job_runs"):
		c.state.run = domain.JobRun{ID: 1, JobID: c.state.job.ID, RunNo: 1, State: domain.StateRunning, MappingVersion: c.state.job.MappingVersion}
		return &contextRegressionRows{columns: []string{"id"}, values: [][]driver.Value{{int64(1)}}}, nil
	}
	return &contextRegressionRows{columns: []string{"value"}, values: [][]driver.Value{{int64(0)}}}, nil
}

type contextRegressionTx struct{ state *contextRegressionState }

func (tx *contextRegressionTx) Commit() error   { return nil }
func (tx *contextRegressionTx) Rollback() error { return nil }
func (tx *contextRegressionTx) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return (&contextRegressionConn{state: tx.state}).exec(query, args)
}

type contextRegressionRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r contextRegressionRows) Columns() []string { return r.columns }
func (r *contextRegressionRows) Close() error     { return nil }
func (r *contextRegressionRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

type contextRegressionResult int64

func (contextRegressionResult) LastInsertId() (int64, error) { return 1, nil }
func (contextRegressionResult) RowsAffected() (int64, error)  { return 1, nil }

func normalizeContextRegressionSQL(query string) string {
	return strings.ToLower(strings.Join(strings.Fields(query), " "))
}

func openContextRegressionDB(t *testing.T, state *contextRegressionState) *sql.DB {
	t.Helper()
	contextRegressionDriverOnce.Do(func() { sql.Register("context-regression", contextRegressionDriver{}) })
	dsn := fmt.Sprintf("%p", state)
	contextRegressionStates.Store(dsn, state)
	db, err := sql.Open("context-regression", dsn)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		db.Close()
		contextRegressionStates.Delete(dsn)
	})
	return db
}

func repoForContextRegression(t *testing.T, db *sql.DB) *store.Repo {
	t.Helper()
	wrapped := &store.Store{}
	field := reflect.ValueOf(wrapped).Elem().FieldByName("db")
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(db))
	return store.NewRepo(wrapped)
}

func TestRunPersistsTerminalStateAndProgress(t *testing.T) {
	state := &contextRegressionState{
		job: domain.Job{ID: 1, InputSource: "upload", Format: domain.Format("jsonl"), MappingVersion: "v1", State: domain.StatePending, InputSHA256: "sha", CreatedAt: time.Now()},
		mapping: domain.MappingProfile{
			ID: 1, Name: "default", Version: "v1",
			Schema: `{"device_id":"text","collected_at":"timestamp","metric_name":"text","metric_value":"double","unit":"text"}`,
			Rules: `[ {"source":"device_id","target":"device_id"}, {"source":"collected_at","target":"collected_at"}, {"source":"metric_name","target":"metric_name"}, {"source":"metric_value","target":"metric_value"}, {"source":"unit","target":"unit"} ]`,
			UnitMap: `{}`, RequiredFields: `["device_id","collected_at","metric_name","metric_value"]`, Status: "published", Active: true,
		},
	}
	db := openContextRegressionDB(t, state)
	repo := repoForContextRegression(t, db)
	service := New(repo, &mapping.Service{}, t.TempDir(), t.TempDir())
	if _, err := service.files.SaveJobInput(state.job.ID, []byte(`{"device_id":"dev-1","collected_at":"2024-01-01T00:00:00Z","metric_name":"temperature","metric_value":21.5,"unit":"C"}`+"\n")); err != nil {
		t.Fatalf("save upload fixture: %v", err)
	}

	if err := service.Run(context.Background(), state.job.ID); err != nil {
		t.Fatalf("run should complete and persist its outcome: %v", err)
	}

	job, err := repo.GetJob(state.job.ID)
	if err != nil {
		t.Fatalf("query job: %v", err)
	}
	if job.State != domain.StateSucceeded && job.State != domain.StatePartial {
		t.Fatalf("job state = %q, want a terminal success state", job.State)
	}
	if job.FinishedAt == nil {
		t.Fatal("job has no finished_at timestamp")
	}
	if job.TotalRecords != 1 || job.SuccessCount != 1 || job.BadCount != 0 {
		t.Fatalf("job counters = total:%d success:%d bad:%d, want 1/1/0", job.TotalRecords, job.SuccessCount, job.BadCount)
	}
	records, total, err := repo.ListRecords(context.Background(), state.job.ID, 1, 0, 10)
	if err != nil {
		t.Fatalf("query records: %v", err)
	}
	if total != 1 || len(records) != 1 {
		t.Fatalf("records = len:%d total:%d, want one persisted record", len(records), total)
	}
	cp, err := repo.GetCheckpoint(context.Background(), state.job.ID)
	if err != nil {
		t.Fatalf("query checkpoint: %v", err)
	}
	if cp == nil || cp.LastLine != 1 {
		t.Fatalf("checkpoint = %#v, want last_line 1", cp)
	}
}

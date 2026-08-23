package service

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/store"
)

// TestRerunResetsCheckpointForFreshInput exercises the exported rerun service
// boundary and the persisted checkpoint that controls the next worker pass.
func TestRerunResetsCheckpointForFreshInput(t *testing.T) {
	input := "{\"device_id\":\"dev-1\",\"metric_name\":\"temp\",\"metric_value\":21,\"unit\":\"C\"}\n" +
		"{\"device_id\":\"dev-2\",\"metric_name\":\"temp\",\"metric_value\":22,\"unit\":\"C\"}\n" +
		"{\"device_id\":\"dev-3\",\"metric_name\":\"temp\",\"metric_value\":23,\"unit\":\"C\"}\n"
	if got := strings.Count(input, "\n"); got != 3 {
		t.Fatalf("fixture must contain three complete JSONL records, got %d", got)
	}

	dbState := &rerunDBState{jobState: domain.StateSucceeded, checkpointLine: 3}
	db := openRerunDB(t, dbState)
	repo := repoWithDB(db, t)
	svc := &Service{repo: repo}

	job, err := svc.Rerun(context.Background(), 41, nil)
	if err != nil {
		t.Fatalf("rerun: %v", err)
	}
	if job.State != domain.StatePending {
		t.Fatalf("rerun state = %q, want %q", job.State, domain.StatePending)
	}

	cp, err := repo.GetCheckpoint(context.Background(), 41)
	if err != nil {
		t.Fatalf("get checkpoint after rerun: %v", err)
	}
	if cp != nil && cp.LastLine != 0 {
		t.Fatalf("checkpoint last_line after rerun = %d, want 0 so all three input lines are eligible", cp.LastLine)
	}
	if dbState.auditCount == 0 {
		t.Fatal("rerun did not append an audit event for the new run")
	}
}

func repoWithDB(db *sql.DB, t *testing.T) *store.Repo {
	t.Helper()
	repo := &store.Repo{}
	field := reflect.ValueOf(repo).Elem().FieldByName("db")
	if !field.IsValid() {
		t.Fatal("store.Repo.db field is unavailable")
	}
	reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf(db))
	return repo
}

func openRerunDB(t *testing.T, state *rerunDBState) *sql.DB {
	t.Helper()
	db := sql.OpenDB(rerunConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type rerunDBState struct {
	mu             sync.Mutex
	jobState       domain.JobState
	checkpointLine int64
	auditCount     int
}

type rerunConnector struct{ state *rerunDBState }

func (c rerunConnector) Connect(context.Context) (driver.Conn, error) {
	return &rerunConn{state: c.state}, nil
}
func (c rerunConnector) Driver() driver.Driver { return rerunDriver{} }

type rerunDriver struct{}

func (rerunDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type rerunConn struct{ state *rerunDBState }

func (c *rerunConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *rerunConn) Close() error                        { return nil }
func (c *rerunConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

func (c *rerunConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	q := strings.ToLower(strings.Join(strings.Fields(query), " "))
	switch {
	case strings.Contains(q, "from jobs where id"):
		return &rerunRows{columns: []string{"id", "input_source", "format", "mapping_version", "state", "total_records", "success_count", "bad_count", "started_at", "finished_at", "input_sha256", "created_at"}, values: [][]driver.Value{{int64(41), "upload", "jsonl", "v1", string(c.state.jobState), int64(3), int64(3), int64(0), nil, nil, "sha", time.Now()}}}, nil
	case strings.Contains(q, "coalesce(max(run_no)"):
		return &rerunRows{columns: []string{"coalesce"}, values: [][]driver.Value{{int64(1)}}}, nil
	case strings.Contains(q, "from job_checkpoints"):
		return &rerunRows{columns: []string{"id", "job_id", "run_no", "last_line", "last_offset", "updated_at"}, values: [][]driver.Value{{int64(1), int64(41), int64(1), c.state.checkpointLine, int64(99), time.Now()}}}, nil
	default:
		return &rerunRows{columns: []string{"ok"}, values: nil}, nil
	}
}

func (c *rerunConn) Query(query string, args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, arg := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: arg}
	}
	return c.QueryContext(context.Background(), query, named)
}

func (c *rerunConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	q := strings.ToLower(strings.Join(strings.Fields(query), " "))
	if strings.Contains(q, "job_checkpoints") {
		// The defect writes each checkpoint column back to itself. A corrected
		// implementation either clears the row or writes a zero start position.
		if !strings.Contains(q, "last_line = last_line") {
			c.state.checkpointLine = 0
		}
	}
	if strings.Contains(q, "update jobs set state") {
		c.state.jobState = domain.StatePending
	}
	if strings.Contains(q, "audit") {
		c.state.auditCount++
	}
	return driver.RowsAffected(1), nil
}

func (c *rerunConn) Exec(query string, args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, arg := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: arg}
	}
	return c.ExecContext(context.Background(), query, named)
}

type rerunRows struct {
	columns []string
	values  [][]driver.Value
	index   int
}

func (r *rerunRows) Columns() []string { return r.columns }
func (r *rerunRows) Close() error      { return nil }
func (r *rerunRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

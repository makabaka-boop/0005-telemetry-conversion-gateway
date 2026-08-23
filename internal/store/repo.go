package store

import (
	"context"
	"database/sql"

	"telemetry-gateway/internal/domain"
)

// Repo is the persistence interface used by services and handlers.
type Repo struct {
	db *sql.DB
}

type persistenceScope struct {
	ctx context.Context
}

func newPersistenceScope(ctx context.Context) persistenceScope {
	return persistenceScope{ctx: ctx}
}

func (s persistenceScope) begin(db *sql.DB) (*sql.Tx, error) {
	return db.BeginTx(s.ctx, nil)
}

func (s persistenceScope) execDB(db *sql.DB, query string, args ...any) (sql.Result, error) {
	return db.ExecContext(s.ctx, query, args...)
}

func (s persistenceScope) execTx(tx *sql.Tx, query string, args ...any) (sql.Result, error) {
	return tx.ExecContext(s.ctx, query, args...)
}

func NewRepo(s *Store) *Repo {
	return &Repo{db: s.db}
}

func (r *Repo) DB() *sql.DB { return r.db }

func (r *Repo) GetMappingByVersion(version string) (*domain.MappingProfile, error) {
	var p domain.MappingProfile
	err := r.db.QueryRow(`
		SELECT id, name, version, schema, rules, unit_map, required_fields, status, active, published_at, created_at
		FROM mapping_profiles WHERE version = $1`, version,
	).Scan(&p.ID, &p.Name, &p.Version, &p.Schema, &p.Rules, &p.UnitMap, &p.RequiredFields,
		&p.Status, &p.Active, &p.PublishedAt, &p.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func (r *Repo) CreateJob(ctx context.Context, j *domain.Job) (int64, error) {
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO jobs (input_source, format, mapping_version, state, input_sha256)
		VALUES ($1, $2, $3, $4, $5) RETURNING id, created_at`,
		j.InputSource, j.Format, j.MappingVersion, j.State, j.InputSHA256,
	).Scan(&j.ID, &j.CreatedAt)
	if err != nil {
		return 0, err
	}
	return j.ID, nil
}

func (r *Repo) GetJob(id int64) (*domain.Job, error) {
	var j domain.Job
	err := r.db.QueryRow(`
		SELECT id, input_source, format, mapping_version, state, total_records,
			success_count, bad_count, started_at, finished_at, input_sha256, created_at
		FROM jobs WHERE id = $1`, id,
	).Scan(&j.ID, &j.InputSource, &j.Format, &j.MappingVersion, &j.State,
		&j.TotalRecords, &j.SuccessCount, &j.BadCount, &j.StartedAt, &j.FinishedAt,
		&j.InputSHA256, &j.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &j, nil
}

func (r *Repo) GetJobRun(jobID int64) (int, error) {
	var n int
	err := r.db.QueryRow(`SELECT COALESCE(MAX(run_no), 0) FROM job_runs WHERE job_id = $1`, jobID).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// LatestRun returns the most recently created JobRun for a job.
func (r *Repo) LatestRun(ctx context.Context, jobID int64) (*domain.JobRun, error) {
	var run domain.JobRun
	err := r.db.QueryRowContext(ctx, `
		SELECT id, job_id, run_no, state, mapping_version, started_at, finished_at
		FROM job_runs WHERE job_id = $1 ORDER BY id DESC LIMIT 1`, jobID,
	).Scan(&run.ID, &run.JobID, &run.RunNo, &run.State, &run.MappingVersion, &run.StartedAt, &run.FinishedAt)
	if err != nil {
		return nil, err
	}
	return &run, nil
}

func (r *Repo) CreateJobRun(ctx context.Context, run *domain.JobRun) (int64, error) {
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO job_runs (job_id, run_no, state, mapping_version)
		VALUES ($1, $2, $3, $4) RETURNING id`,
		run.JobID, run.RunNo, run.State, run.MappingVersion,
	).Scan(&run.ID)
	return run.ID, err
}

func (r *Repo) MarkJobRunning(ctx context.Context, jobID int64) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execDB(r.db, `
		UPDATE jobs SET state = 'RUNNING', started_at = now() WHERE id = $1`, jobID)
	return err
}

// SetJobState transitions a job to an explicit state (used by rerun to move a
// terminal job back to PENDING for a new run).
func (r *Repo) SetJobState(ctx context.Context, jobID int64, state domain.JobState) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execDB(r.db, `UPDATE jobs SET state = $2 WHERE id = $1`, jobID, state)
	return err
}

func (r *Repo) MarkJobFinished(ctx context.Context, jobID int64, state domain.JobState, total, success, bad int64) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execDB(r.db, `
		UPDATE jobs SET state = $2, total_records = $3, success_count = $4, bad_count = $5, finished_at = now()
		WHERE id = $1`, jobID, state, total, success, bad)
	return err
}

func (r *Repo) FinishJobRun(ctx context.Context, runID int64, state domain.JobState) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execDB(r.db, `
		UPDATE job_runs SET state = $2, finished_at = now() WHERE id = $1`, runID, state)
	return err
}

func (r *Repo) InsertRecord(ctx context.Context, runNo int, rec *domain.Record) error {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO records (job_id, run_no, device_id, collected_at, metric_name, metric_value, unit, raw_offset, line_no)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		rec.JobID, runNo, rec.DeviceID, rec.CollectedAt, rec.MetricName, rec.MetricValue, rec.Unit,
		rec.RawOffset, rec.LineNo)
	return err
}

func (r *Repo) InsertBadRecord(ctx context.Context, runNo int, b *domain.BadRecord) error {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO bad_records (job_id, run_no, line_no, raw_payload, reason_code, reason_message)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		b.JobID, runNo, b.LineNo, b.RawPayload, b.ReasonCode, b.ReasonMessage)
	return err
}

// InsertRecordTx inserts a record within the given transaction.
func (r *Repo) InsertRecordTx(ctx context.Context, tx *sql.Tx, runNo int, rec *domain.Record) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execTx(tx, `
		INSERT INTO records (job_id, run_no, device_id, collected_at, metric_name, metric_value, unit, raw_offset, line_no)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		rec.JobID, runNo, rec.DeviceID, rec.CollectedAt, rec.MetricName, rec.MetricValue, rec.Unit,
		rec.RawOffset, rec.LineNo)
	return err
}

// InsertBadRecordTx inserts a bad record within the given transaction.
func (r *Repo) InsertBadRecordTx(ctx context.Context, tx *sql.Tx, runNo int, b *domain.BadRecord) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execTx(tx, `
		INSERT INTO bad_records (job_id, run_no, line_no, raw_payload, reason_code, reason_message)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		b.JobID, runNo, b.LineNo, b.RawPayload, b.ReasonCode, b.ReasonMessage)
	return err
}

// BeginTx opens a transaction for batched checkpoint writes.
func (r *Repo) BeginTx(ctx context.Context) (*sql.Tx, error) {
	scope := newPersistenceScope(ctx)
	return scope.begin(r.db)
}

func (r *Repo) ListRecords(ctx context.Context, jobID int64, runNo int, page, size int) ([]domain.Record, int64, error) {
	var total int64
	if err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM records WHERE job_id = $1 AND run_no = $2`, jobID, runNo).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, job_id, device_id, collected_at, metric_name, metric_value, unit, raw_offset, line_no, created_at
		FROM records WHERE job_id = $1 AND run_no = $2 ORDER BY id LIMIT $3 OFFSET $4`, jobID, runNo, size, page*size)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []domain.Record
	for rows.Next() {
		var r domain.Record
		if err := rows.Scan(&r.ID, &r.JobID, &r.DeviceID, &r.CollectedAt, &r.MetricName,
			&r.MetricValue, &r.Unit, &r.RawOffset, &r.LineNo, &r.CreatedAt); err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	return out, total, rows.Err()
}

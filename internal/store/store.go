package store

import (
	"context"
	"database/sql"

	_ "github.com/lib/pq"
)

// Store wraps the PostgreSQL connection pool.
type Store struct {
	db *sql.DB
}

func Open(ctx context.Context, url string) (*Store, error) {
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) DB() *sql.DB { return s.db }

func (s *Store) Close() error { return s.db.Close() }

// Migrate creates the required tables if they do not exist.
func Migrate(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS mapping_profiles (
			id BIGSERIAL PRIMARY KEY,
			name TEXT NOT NULL,
			version TEXT NOT NULL UNIQUE,
			schema TEXT NOT NULL DEFAULT '{}',
			rules TEXT NOT NULL DEFAULT '[]',
			unit_map TEXT NOT NULL DEFAULT '{}',
			required_fields TEXT NOT NULL DEFAULT '[]',
			status TEXT NOT NULL DEFAULT 'published',
			active BOOLEAN NOT NULL DEFAULT false,
			published_at TIMESTAMPTZ,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS jobs (
			id BIGSERIAL PRIMARY KEY,
			input_source TEXT NOT NULL,
			format TEXT NOT NULL,
			mapping_version TEXT NOT NULL REFERENCES mapping_profiles(version),
			state TEXT NOT NULL,
			total_records BIGINT NOT NULL DEFAULT 0,
			success_count BIGINT NOT NULL DEFAULT 0,
			bad_count BIGINT NOT NULL DEFAULT 0,
			started_at TIMESTAMPTZ,
			finished_at TIMESTAMPTZ,
			input_sha256 TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS records (
			id BIGSERIAL PRIMARY KEY,
			job_id BIGINT NOT NULL REFERENCES jobs(id),
			run_no INT NOT NULL DEFAULT 0,
			device_id TEXT NOT NULL,
			collected_at TIMESTAMPTZ NOT NULL,
			metric_name TEXT NOT NULL,
			metric_value DOUBLE PRECISION NOT NULL,
			unit TEXT NOT NULL DEFAULT '',
			raw_offset BIGINT NOT NULL DEFAULT 0,
			line_no BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS bad_records (
			id BIGSERIAL PRIMARY KEY,
			job_id BIGINT NOT NULL REFERENCES jobs(id),
			run_no INT NOT NULL DEFAULT 0,
			line_no BIGINT NOT NULL DEFAULT 0,
			raw_payload TEXT NOT NULL DEFAULT '',
			reason_code TEXT NOT NULL,
			reason_message TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS job_checkpoints (
			id BIGSERIAL PRIMARY KEY,
			job_id BIGINT NOT NULL UNIQUE REFERENCES jobs(id),
			run_no INT NOT NULL DEFAULT 0,
			last_line BIGINT NOT NULL DEFAULT 0,
			last_offset BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS job_runs (
			id BIGSERIAL PRIMARY KEY,
			job_id BIGINT NOT NULL REFERENCES jobs(id),
			run_no INT NOT NULL,
			state TEXT NOT NULL,
			mapping_version TEXT NOT NULL,
			started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			finished_at TIMESTAMPTZ
		)`,
		`CREATE INDEX IF NOT EXISTS idx_records_job_id ON records(job_id)`,
		`CREATE INDEX IF NOT EXISTS idx_bad_records_job_id ON bad_records(job_id)`,
		`CREATE INDEX IF NOT EXISTS idx_job_runs_job_id ON job_runs(job_id)`,
		`CREATE TABLE IF NOT EXISTS audit_logs (
			id BIGSERIAL PRIMARY KEY,
			entity TEXT NOT NULL,
			entity_id BIGINT NOT NULL DEFAULT 0,
			action TEXT NOT NULL,
			details TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}

	// Backward-compatible column migrations: a previously-created database
	// (e.g. an existing volume from an earlier release) may be missing columns
	// that newer code expects. CREATE TABLE IF NOT EXISTS will not add them,
	// so ensure the required columns exist explicitly.
	columnMigrations := []string{
		`ALTER TABLE mapping_profiles ADD COLUMN IF NOT EXISTS required_fields TEXT NOT NULL DEFAULT '[]'`,
		`ALTER TABLE mapping_profiles ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'published'`,
		`ALTER TABLE mapping_profiles ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT false`,
		`ALTER TABLE mapping_profiles ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ`,
		`ALTER TABLE records ADD COLUMN IF NOT EXISTS run_no INT NOT NULL DEFAULT 0`,
		`ALTER TABLE bad_records ADD COLUMN IF NOT EXISTS run_no INT NOT NULL DEFAULT 0`,
	}
	for _, stmt := range columnMigrations {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// SeedDefaultMapping inserts the built-in default mapping profile if absent.
func SeedDefaultMapping(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO mapping_profiles (name, version, schema, rules, unit_map, required_fields, status, active)
		VALUES ('default', 'v1', $1, $2, $3, $4, 'published', true)
		ON CONFLICT (version) DO NOTHING`,
		`{"device_id":"text","collected_at":"timestamp","metric_name":"text","metric_value":"double","unit":"text"}`,
		`[{"source":"device_id","target":"device_id"},{"source":"collected_at","target":"collected_at"},{"source":"metric_name","target":"metric_name"},{"source":"metric_value","target":"metric_value"},{"source":"unit","target":"unit"}]`,
		`{}`,
		`["device_id","collected_at","metric_name","metric_value"]`,
	)
	return err
}

package store

import (
	"context"
	"database/sql"
	"fmt"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/mapping"
)

// ListMappings returns all mapping profiles ordered by creation time.
func (r *Repo) ListMappings(ctx context.Context) ([]domain.MappingProfile, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, name, version, schema, rules, unit_map, required_fields,
			status, active, published_at, created_at
		FROM mapping_profiles ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.MappingProfile
	for rows.Next() {
		var p domain.MappingProfile
		if err := rows.Scan(&p.ID, &p.Name, &p.Version, &p.Schema, &p.Rules, &p.UnitMap,
			&p.RequiredFields, &p.Status, &p.Active, &p.PublishedAt, &p.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// GetMappingByID loads a mapping profile by its primary key.
func (r *Repo) GetMappingByID(ctx context.Context, id int64) (*domain.MappingProfile, error) {
	var p domain.MappingProfile
	err := r.db.QueryRowContext(ctx, `
		SELECT id, name, version, schema, rules, unit_map, required_fields,
			status, active, published_at, created_at
		FROM mapping_profiles WHERE id = $1`, id,
	).Scan(&p.ID, &p.Name, &p.Version, &p.Schema, &p.Rules, &p.UnitMap,
		&p.RequiredFields, &p.Status, &p.Active, &p.PublishedAt, &p.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &p, nil
}

// CreateMapping inserts a new mapping profile version.
func (r *Repo) CreateMapping(ctx context.Context, p *domain.MappingProfile) (int64, error) {
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO mapping_profiles (name, version, schema, rules, unit_map, required_fields, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id`, p.Name, p.Version, p.Schema, p.Rules, p.UnitMap, p.RequiredFields, p.Status,
	).Scan(&p.ID)
	return p.ID, err
}

// NextMappingVersion computes the next sequential version string by scanning
// existing versions of the form "v<n>".
func (r *Repo) NextMappingVersion(ctx context.Context) (string, error) {
	var maxN int
	err := r.db.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(CAST(substring(version from '^v([0-9]+)$') AS INTEGER)), 0)
		FROM mapping_profiles`).Scan(&maxN)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("v%d", maxN+1), nil
}

// UpdateMappingContents rewrites the editable fields of a draft mapping version.
// Published versions are immutable and must not reach this method.
func (r *Repo) UpdateMappingContents(ctx context.Context, id int64, p mapping.Params) error {
	res, err := r.db.ExecContext(ctx, `
		UPDATE mapping_profiles SET name = $2, schema = $3, rules = $4, unit_map = $5, required_fields = $6
		WHERE id = $1 AND status = 'draft'`, id, p.Name, p.Schema, p.Rules, p.UnitMap, p.RequiredFields)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// ActivateMapping publishes a draft version (marking it as the single active
// published version) or re-activates an already published version for rollback.
func (r *Repo) ActivateMapping(ctx context.Context, id int64) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `UPDATE mapping_profiles SET active = false WHERE active = true`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE mapping_profiles SET status = 'published', active = true, published_at = now()
		WHERE id = $1`, id); err != nil {
		return err
	}
	return tx.Commit()
}

// CountJobsUsingVersion returns how many jobs reference the given version.
func (r *Repo) CountJobsUsingVersion(ctx context.Context, version string) (int64, error) {
	var n int64
	err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE mapping_version = $1`, version).Scan(&n)
	return n, err
}

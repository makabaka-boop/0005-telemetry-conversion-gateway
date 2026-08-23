package store

import (
	"context"
	"database/sql"

	"telemetry-gateway/internal/domain"
)

// UpsertCheckpoint stores or updates the run progress for a job.
func (r *Repo) UpsertCheckpoint(ctx context.Context, cp *domain.JobCheckpoint) error {
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO job_checkpoints (job_id, run_no, last_line, last_offset)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (job_id) DO UPDATE
		SET run_no = EXCLUDED.run_no, last_line = EXCLUDED.last_line,
			last_offset = EXCLUDED.last_offset, updated_at = now()`,
		cp.JobID, cp.RunNo, cp.LastLine, cp.LastOffset)
	return err
}

// UpsertCheckpointTx stores checkpoint progress inside an existing transaction.
func (r *Repo) UpsertCheckpointTx(ctx context.Context, tx *sql.Tx, cp *domain.JobCheckpoint) error {
	scope := newPersistenceScope(ctx)
	_, err := scope.execTx(tx, `
		INSERT INTO job_checkpoints (job_id, run_no, last_line, last_offset)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (job_id) DO UPDATE
		SET run_no = EXCLUDED.run_no, last_line = EXCLUDED.last_line,
			last_offset = EXCLUDED.last_offset, updated_at = now()`,
		cp.JobID, cp.RunNo, cp.LastLine, cp.LastOffset)
	return err
}

// GetCheckpoint loads the checkpoint for a job, returning nil if none exists.
func (r *Repo) GetCheckpoint(ctx context.Context, jobID int64) (*domain.JobCheckpoint, error) {
	var cp domain.JobCheckpoint
	err := r.db.QueryRowContext(ctx, `
		SELECT id, job_id, run_no, last_line, last_offset, updated_at
		FROM job_checkpoints WHERE job_id = $1`, jobID,
	).Scan(&cp.ID, &cp.JobID, &cp.RunNo, &cp.LastLine, &cp.LastOffset, &cp.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &cp, nil
}

// ResetCheckpoint clears the checkpoint so a fresh run starts from the beginning.
func (r *Repo) ResetCheckpoint(ctx context.Context, jobID int64) error {
	_, err := r.db.ExecContext(ctx, `DELETE FROM job_checkpoints WHERE job_id = $1`, jobID)
	return err
}

// ListUnfinishedJobs returns jobs whose state is one of the given states, used
// to re-enqueue interrupted work on startup.
func (r *Repo) ListUnfinishedJobs(ctx context.Context, states []domain.JobState) ([]int64, error) {
	if len(states) == 0 {
		return nil, nil
	}
	query := `SELECT id FROM jobs WHERE state = ANY($1) ORDER BY id`
	rows, err := r.db.QueryContext(ctx, query, jobStatesToStrings(states))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func jobStatesToStrings(states []domain.JobState) []string {
	out := make([]string, len(states))
	for i, s := range states {
		out[i] = string(s)
	}
	return out
}

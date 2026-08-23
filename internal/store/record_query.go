package store

import (
	"context"

	"telemetry-gateway/internal/domain"
)

// LatestRunNo returns the highest run number recorded for a job.
func (r *Repo) LatestRunNo(ctx context.Context, jobID int64) (int, error) {
	var n int
	err := r.db.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(run_no), 0) FROM job_runs WHERE job_id = $1`, jobID).Scan(&n)
	return n, err
}

// CountRecordsForRun counts successful records for a specific run.
func (r *Repo) CountRecordsForRun(ctx context.Context, jobID int64, runNo int) (int64, error) {
	var n int64
	err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM records WHERE job_id = $1 AND run_no = $2`, jobID, runNo).Scan(&n)
	return n, err
}

// CountBadForRun counts bad records for a specific run.
func (r *Repo) CountBadForRun(ctx context.Context, jobID int64, runNo int) (int64, error) {
	var n int64
	err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM bad_records WHERE job_id = $1 AND run_no = $2`, jobID, runNo).Scan(&n)
	return n, err
}

// ListBadRecords returns the isolated bad records of a job's latest run.
func (r *Repo) ListBadRecords(ctx context.Context, jobID int64, runNo int) ([]domain.BadRecord, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, job_id, line_no, raw_payload, reason_code, reason_message, created_at
		FROM bad_records WHERE job_id = $1 AND run_no = $2 ORDER BY id`, jobID, runNo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.BadRecord
	for rows.Next() {
		var b domain.BadRecord
		if err := rows.Scan(&b.ID, &b.JobID, &b.LineNo, &b.RawPayload, &b.ReasonCode, &b.ReasonMessage, &b.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// DeviceMetric is one aggregated metric point for a device across latest runs.
type DeviceMetric struct {
	MetricName string
	Unit       string
	Count      int64
	Min        float64
	Max        float64
	Avg        float64
	Sum        float64
}

// AggregateDeviceMetrics aggregates normalized records for a device, using only
// each job's latest run so idempotent reruns do not double-count.
func (r *Repo) AggregateDeviceMetrics(ctx context.Context, deviceID string) ([]DeviceMetric, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT metric_name, unit, COUNT(*) AS cnt, MIN(metric_value), MAX(metric_value),
			AVG(metric_value), SUM(metric_value)
		FROM records r
		WHERE r.device_id = $1
			AND r.run_no = (
				SELECT MAX(run_no) FROM job_runs jr WHERE jr.job_id = r.job_id
			)
		GROUP BY metric_name, unit
		ORDER BY metric_name`, deviceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeviceMetric
	for rows.Next() {
		var m DeviceMetric
		if err := rows.Scan(&m.MetricName, &m.Unit, &m.Count, &m.Min, &m.Max, &m.Avg, &m.Sum); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

package store

import (
	"context"
	"encoding/json"
	"time"
)

// AuditLog is an immutable change record.
type AuditLog struct {
	ID        int64
	Entity    string
	EntityID  int64
	Action    string
	Details   map[string]any
	CreatedAt time.Time
}

// AppendAudit records an immutable audit entry.
func (r *Repo) AppendAudit(ctx context.Context, entity string, entityID int64, action string, details map[string]any) error {
	var b []byte
	if details != nil {
		b, _ = json.Marshal(details)
	}
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO audit_logs (entity, entity_id, action, details)
		VALUES ($1, $2, $3, $4)`, entity, entityID, action, string(b))
	return err
}

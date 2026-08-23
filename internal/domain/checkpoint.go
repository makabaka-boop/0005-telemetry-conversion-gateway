package domain

import "time"

// JobCheckpoint records how far a job's current run has progressed so a
// crashed or restarted worker can resume from the last committed record
// instead of re-reading the input from the beginning.
type JobCheckpoint struct {
	ID         int64
	JobID      int64
	RunNo      int
	LastLine   int64
	LastOffset int64
	UpdatedAt  time.Time
}

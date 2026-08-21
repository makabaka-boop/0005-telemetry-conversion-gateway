package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// TestRerunRepairDoesNotCorruptBaseUpload reproduces the cross-layer failure
// chain described for SaveRerunInput/refreshBaseInput. After a job is submitted
// with a full input (including a bad record) and the first run terminates, a
// Rerun carrying a repair subset must write only the run-specific file and must
// leave the base upload (jobID.dat) intact so that a later run without repair
// (or a restart resuming a PENDING job) still reads the original input.
func TestRerunRepairDoesNotCorruptBaseUpload(t *testing.T) {
	dir := t.TempDir()
	fs := NewFileStore(dir)

	const jobID = int64(7)

	// Full original upload: two records, one of which is a bad record that the
	// repair file will drop.
	original := []byte("device_id,collected_at,metric_name,metric_value,unit\n" +
		"d1,2025-01-01T00:00:00Z,temperature,21.5,celsius\n" +
		"d2,not-a-time,temperature,bad,celsius\n")

	// Repair subset: only the good record, no header of a bad record.
	repair := []byte("device_id,collected_at,metric_name,metric_value,unit\n" +
		"d1,2025-01-01T00:00:00Z,temperature,21.5,celsius\n")

	if _, err := fs.SaveJobInput(jobID, original); err != nil {
		t.Fatalf("SaveJobInput: %v", err)
	}

	// Rerun run 2 with the repair subset.
	specific, err := fs.SaveRerunInput(jobID, 2, repair)
	if err != nil {
		t.Fatalf("SaveRerunInput: %v", err)
	}

	// The run-specific repair file must contain the repair payload.
	if got, err := os.ReadFile(specific); err != nil {
		t.Fatalf("read run-specific file: %v", err)
	} else if !bytes.Equal(got, repair) {
		t.Fatalf("run-specific file mismatch: got %q, want repair %q", got, repair)
	}

	// The base upload file must still hold the complete original input; the
	// refreshBaseInput side-effect truncates and overwrites it with the repair
	// subset, which is the defect under test.
	basePath := filepath.Join(dir, "7.dat")
	base, err := os.ReadFile(basePath)
	if err != nil {
		t.Fatalf("read base upload: %v", err)
	}
	if !bytes.Equal(base, original) {
		t.Fatalf("base upload corrupted: got %q, want original %q", base, original)
	}

	// A follow-up run (run 3) without its own repair file must fall back to the
	// base upload; that fallback must yield the original input, not the repair
	// subset.
	fallback := fs.InputPath(jobID, 3)
	fallbackData, err := os.ReadFile(fallback)
	if err != nil {
		t.Fatalf("read fallback input path: %v", err)
	}
	if !bytes.Equal(fallbackData, original) {
		t.Fatalf("InputPath fallback for a later run resolved to %q with content %q, want original input %q", fallback, fallbackData, original)
	}
}

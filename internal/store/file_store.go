package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
)

// FileStore persists uploaded job input to disk so a background worker can
// stream it independently of the HTTP request lifecycle, and so an interrupted
// job can be resumed after a process restart.
type FileStore struct {
	uploadsDir string
}

// NewFileStore creates a FileStore rooted at uploadsDir (created lazily).
func NewFileStore(uploadsDir string) *FileStore {
	return &FileStore{uploadsDir: uploadsDir}
}

// SaveJobInput writes the original upload for a job.
func (f *FileStore) SaveJobInput(jobID int64, data []byte) (string, error) {
	path := filepath.Join(f.uploadsDir, fmt.Sprintf("%d.dat", jobID))
	if err := f.write(path, data); err != nil {
		return "", err
	}
	return path, nil
}

// SaveRerunInput writes a repair-subset upload for a specific run of a job and
// keeps the job's base upload file in sync with the newly accepted input so a
// resumed or follow-up run always sees current data on disk.
func (f *FileStore) SaveRerunInput(jobID int64, runNo int, data []byte) (string, error) {
	path := filepath.Join(f.uploadsDir, fmt.Sprintf("%d_%d.dat", jobID, runNo))
	if err := f.writeStaged(path, data); err != nil {
		return "", err
	}
	if err := f.refreshBaseInput(jobID, data); err != nil {
		return "", err
	}
	return path, nil
}

// InputPath returns the path to use for a job/run, preferring a run-specific
// repair file when present over the original upload.
func (f *FileStore) InputPath(jobID int64, runNo int) string {
	specific := filepath.Join(f.uploadsDir, fmt.Sprintf("%d_%d.dat", jobID, runNo))
	if _, err := os.Stat(specific); err == nil {
		return specific
	}
	return filepath.Join(f.uploadsDir, fmt.Sprintf("%d.dat", jobID))
}

// write commits data to path atomically via a sibling temporary file.
func (f *FileStore) write(path string, data []byte) error {
	if err := os.MkdirAll(f.uploadsDir, 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// writeStaged performs a non-atomic two-step commit: the payload is first
// written to a sibling temporary file, read back and verified byte-for-byte,
// and only then renamed into place. The read-back guards against a truncated
// or partially flushed write.
func (f *FileStore) writeStaged(path string, data []byte) error {
	if err := os.MkdirAll(f.uploadsDir, 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	committed, err := os.ReadFile(tmp)
	if err != nil {
		return err
	}
	if !bytes.Equal(committed, data) {
		return fmt.Errorf("staged input mismatch: written %d bytes, expected %d", len(committed), len(data))
	}
	return os.Rename(tmp, path)
}

// refreshBaseInput rewrites the job's base upload file so it always mirrors the
// most recently accepted input for the job, keeping a single authoritative
// snapshot on disk for resumption.
func (f *FileStore) refreshBaseInput(jobID int64, data []byte) error {
	if err := os.MkdirAll(f.uploadsDir, 0o755); err != nil {
		return err
	}
	base := filepath.Join(f.uploadsDir, fmt.Sprintf("%d.dat", jobID))
	fh, err := os.OpenFile(base, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer fh.Close()
	_, err = fh.Write(data)
	return err
}

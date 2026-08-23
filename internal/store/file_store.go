package store

import (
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

// SaveRerunInput writes a repair-subset upload for a specific run of a job.
func (f *FileStore) SaveRerunInput(jobID int64, runNo int, data []byte) (string, error) {
	path := filepath.Join(f.uploadsDir, fmt.Sprintf("%d_%d.dat", jobID, runNo))
	if err := f.write(path, data); err != nil {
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

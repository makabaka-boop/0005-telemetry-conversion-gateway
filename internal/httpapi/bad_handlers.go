package httpapi

import (
	"io"
	"net/http"
	"os"

	"telemetry-gateway/internal/errs"
)

// downloadBadRecords streams the isolation file for a job's latest run.
func (s *Server) downloadBadRecords(w http.ResponseWriter, r *http.Request, id int64) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
		return
	}
	job, err := s.repo.GetJob(id)
	if err != nil {
		writeError(w, http.StatusNotFound, string(errs.CodeNotFound), "job not found")
		return
	}
	if !job.State.IsTerminal() {
		writeError(w, http.StatusConflict, string(errs.CodeConflict), "job not finished")
		return
	}
	run, err := s.repo.LatestRun(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}
	path := s.svc.BadRecordsFilePath(id, run.RunNo)
	f, err := os.Open(path)
	if err != nil {
		// No bad records produced: return an empty body rather than erroring.
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", "attachment; filename=bad-records.jsonl")
		w.WriteHeader(http.StatusOK)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", "attachment; filename=bad-records.jsonl")
	w.WriteHeader(http.StatusOK)
	_, _ = copyStream(w, f)
}

// rerunJob POSTs a repair subset (optional multipart file) and schedules a new run.
func (s *Server) rerunJob(w http.ResponseWriter, r *http.Request, id int64) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
		return
	}

	var repair []byte
	if err := r.ParseMultipartForm(s.cfg.MaxFileSize); err == nil {
		if file, _, ferr := r.FormFile("file"); ferr == nil {
			defer file.Close()
			data, rerr := readAllLimited(file, s.cfg.MaxFileSize)
			if rerr != nil {
				writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "read file: "+rerr.Error())
				return
			}
			repair = data
		}
	}

	job, err := s.svc.Rerun(r.Context(), id, repair)
	if err != nil {
		writeErr(w, err)
		return
	}
	s.worker.Enqueue(job.ID)
	writeJSON(w, http.StatusAccepted, map[string]any{"job_id": job.ID, "state": job.State})
}

// copyStream copies src to an io.Writer.
func copyStream(w io.Writer, src io.Reader) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		n, err := src.Read(buf)
		if n > 0 {
			m, werr := w.Write(buf[:n])
			total += int64(m)
			if werr != nil {
				return total, werr
			}
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, nil
		}
	}
}

// readAllLimited reads up to limit bytes from an io.Reader.
func readAllLimited(r io.Reader, limit int64) ([]byte, error) {
	buf := make([]byte, 0, 4096)
	remaining := limit
	tmp := make([]byte, 4096)
	for remaining > 0 {
		chunk := len(tmp)
		if int64(chunk) > remaining {
			chunk = int(remaining)
		}
		n, err := r.Read(tmp[:chunk])
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			remaining -= int64(n)
		}
		if err != nil {
			if err == io.EOF {
				return buf, nil
			}
			return buf, err
		}
		if n == 0 {
			return buf, nil
		}
	}
	return buf, nil
}

package httpapi

import (
	"io"
	"net/http"
	"strconv"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
)

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.createJob(w, r)
	default:
		writeError(w, http.StatusMethodNotAllowed, "VALIDATION_ERROR", "method not allowed")
	}
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(s.cfg.MaxFileSize); err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, string(errs.CodeLimitExceeded), "file too large")
		return
	}
	mappingVersion := r.FormValue("mapping_version")
	formatStr := r.FormValue("format")

	file, _, err := r.FormFile("file")
	if err != nil {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "file field required")
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, s.cfg.MaxFileSize))
	if err != nil {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "read file: "+err.Error())
		return
	}

	if mappingVersion == "" {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "mapping_version required")
		return
	}
	if formatStr == "" {
		formatStr = string(domain.FormatCSV)
	}

	format := domain.Format(formatStr)
	switch format {
	case domain.FormatCSV, domain.FormatJSONL, domain.FormatXML:
	default:
		writeError(w, http.StatusBadRequest, string(errs.CodeUnsupportedFmt), "unsupported format: "+formatStr)
		return
	}

	job, err := s.svc.Submit(r.Context(), format, mappingVersion, data)
	if err != nil {
		if e, ok := err.(*errs.Error); ok {
			writeJSON(w, httpStatusFor(e), ErrorBody{Error: ErrorDetail{Code: string(e.Code), Message: e.Message}})
			return
		}
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}

	s.worker.Enqueue(job.ID)

	writeJSON(w, http.StatusCreated, map[string]any{"job_id": job.ID, "state": job.State})
}

func (s *Server) handleJobByPath(w http.ResponseWriter, r *http.Request) {
	// path is /jobs/{id} or /jobs/{id}/records
	path := r.URL.Path
	rest := path[len("/jobs/"):]
	if rest == "" || rest == "/" {
		s.handleJobs(w, r)
		return
	}

	var idStr string
	if i := indexSlash(rest); i >= 0 {
		idStr = rest[:i]
	} else {
		idStr = rest
	}

	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "invalid job id")
		return
	}

	if hasSuffix(rest, "/records") {
		s.listRecords(w, r, id)
		return
	}
	if hasSuffix(rest, "/bad-records") {
		s.downloadBadRecords(w, r, id)
		return
	}
	if hasSuffix(rest, "/rerun") {
		s.rerunJob(w, r, id)
		return
	}
	s.getJob(w, r, id)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request, id int64) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "VALIDATION_ERROR", "method not allowed")
		return
	}
	job, err := s.repo.GetJob(id)
	if err != nil {
		writeError(w, http.StatusNotFound, string(errs.CodeNotFound), "job not found")
		return
	}
	writeJSON(w, http.StatusOK, jobDTO(job))
}

func (s *Server) listRecords(w http.ResponseWriter, r *http.Request, id int64) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "VALIDATION_ERROR", "method not allowed")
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

	page, size, err := parsePaging(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), err.Error())
		return
	}

	run, err := s.repo.LatestRun(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}

	records, total, err := s.repo.ListRecords(r.Context(), id, run.RunNo, page, size)
	if err != nil {
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}

	items := make([]map[string]any, 0, len(records))
	for _, rec := range records {
		items = append(items, map[string]any{
			"id":           rec.ID,
			"device_id":    rec.DeviceID,
			"collected_at": rec.CollectedAt,
			"metric_name":  rec.MetricName,
			"metric_value": rec.MetricValue,
			"unit":         rec.Unit,
			"line_no":      rec.LineNo,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items": items, "page": page, "size": size, "total": total,
	})
}

func parsePaging(r *http.Request) (int, int, error) {
	page := 0
	size := 20
	if v := r.URL.Query().Get("page"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return 0, 0, errs.Validation("invalid page")
		}
		page = n
	}
	if v := r.URL.Query().Get("size"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			return 0, 0, errs.Validation("invalid size")
		}
		size = n
	}
	return page, size, nil
}

func jobDTO(j *domain.Job) map[string]any {
	progress := 0.0
	if j.TotalRecords > 0 {
		progress = float64(j.SuccessCount+j.BadCount) / float64(j.TotalRecords)
	}
	return map[string]any{
		"id":              j.ID,
		"state":           j.State,
		"total_records":   j.TotalRecords,
		"success_count":   j.SuccessCount,
		"bad_count":       j.BadCount,
		"progress":        progress,
		"mapping_version": j.MappingVersion,
		"started_at":      j.StartedAt,
		"finished_at":     j.FinishedAt,
	}
}

func httpStatusFor(e *errs.Error) int {
	switch e.Code {
	case errs.CodeValidation:
		return http.StatusBadRequest
	case errs.CodeNotFound:
		return http.StatusNotFound
	case errs.CodeConflict:
		return http.StatusConflict
	case errs.CodeLimitExceeded:
		return http.StatusRequestEntityTooLarge
	case errs.CodeUnsupportedFmt:
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

func indexSlash(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			return i
		}
	}
	return -1
}

func hasSuffix(s, suffix string) bool {
	return len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix
}

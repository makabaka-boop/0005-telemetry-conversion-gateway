package httpapi

import (
	"net/http"

	"telemetry-gateway/internal/errs"
)

// handleDeviceByPath routes device-scoped requests such as
// GET /devices/{id}/metrics.
func (s *Server) handleDeviceByPath(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
		return
	}
	rest := r.URL.Path[len("/devices/"):]
	if rest == "" {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "device id required")
		return
	}
	if !hasSuffix(rest, "/metrics") {
		writeError(w, http.StatusNotFound, string(errs.CodeNotFound), "unknown device endpoint")
		return
	}
	deviceID := rest[:len(rest)-len("/metrics")]
	if deviceID == "" {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "device id required")
		return
	}

	metrics, err := s.svc.DeviceMetrics(r.Context(), deviceID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}
	items := make([]map[string]any, 0, len(metrics))
	for _, m := range metrics {
		items = append(items, map[string]any{
			"metric_name": m.MetricName,
			"unit":        m.Unit,
			"count":       m.Count,
			"min":         m.Min,
			"max":         m.Max,
			"avg":         m.Avg,
			"sum":         m.Sum,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"device_id": deviceID, "metrics": items})
}

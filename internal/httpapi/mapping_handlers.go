package httpapi

import (
	"encoding/json"
	"net/http"
	"strconv"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
	"telemetry-gateway/internal/mapping"
)

// handleMappings routes collection-level mapping requests.
func (s *Server) handleMappings(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.listMappings(w, r)
	case http.MethodPost:
		s.createMapping(w, r)
	default:
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
	}
}

// createMappingRequest decodes the JSON body for creating a mapping version.
type createMappingRequest struct {
	Name           string `json:"name"`
	Schema         string `json:"schema"`
	Rules          string `json:"rules"`
	UnitMap        string `json:"unit_map"`
	RequiredFields string `json:"required"`
}

func (s *Server) createMapping(w http.ResponseWriter, r *http.Request) {
	var req createMappingRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "invalid JSON body: "+err.Error())
		return
	}
	p, err := s.manager.Create(r.Context(), req.Name, req.Schema, req.Rules, req.UnitMap, req.RequiredFields)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, mappingDTO(p))
}

func (s *Server) listMappings(w http.ResponseWriter, r *http.Request) {
	items, err := s.manager.List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, string(errs.CodeInternal), err.Error())
		return
	}
	out := make([]map[string]any, 0, len(items))
	for _, p := range items {
		out = append(out, mappingDTO(&p))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

// handleMappingByPath routes single-version requests and actions.
func (s *Server) handleMappingByPath(w http.ResponseWriter, r *http.Request) {
	rest := r.URL.Path[len("/mappings/"):]
	if rest == "" {
		s.handleMappings(w, r)
		return
	}

	var idStr string
	var action string
	if i := indexSlash(rest); i >= 0 {
		idStr = rest[:i]
		action = rest[i+1:]
	} else {
		idStr = rest
	}

	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "invalid mapping id")
		return
	}

	switch action {
	case "publish":
		s.publishMapping(w, r, id)
	case "rollback":
		s.rollbackMapping(w, r, id)
	case "":
		s.mappingByID(w, r, id)
	default:
		writeError(w, http.StatusNotFound, string(errs.CodeNotFound), "unknown mapping action")
	}
}

func (s *Server) mappingByID(w http.ResponseWriter, r *http.Request, id int64) {
	switch r.Method {
	case http.MethodGet:
		p, err := s.manager.Get(r.Context(), id)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, mappingDTO(p))
	case http.MethodPut:
		var req createMappingRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, string(errs.CodeValidation), "invalid JSON body: "+err.Error())
			return
		}
		updated, err := s.manager.Update(r.Context(), id, mapping.Params{
			Name:           req.Name,
			Schema:         req.Schema,
			Rules:          req.Rules,
			UnitMap:        req.UnitMap,
			RequiredFields: req.RequiredFields,
		})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, mappingDTO(updated))
	default:
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
	}
}

func (s *Server) publishMapping(w http.ResponseWriter, r *http.Request, id int64) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
		return
	}
	p, err := s.manager.Publish(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mappingDTO(p))
}

func (s *Server) rollbackMapping(w http.ResponseWriter, r *http.Request, id int64) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, string(errs.CodeValidation), "method not allowed")
		return
	}
	p, err := s.manager.Rollback(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mappingDTO(p))
}

func mappingDTO(p *domain.MappingProfile) map[string]any {
	return map[string]any{
		"id":              p.ID,
		"name":            p.Name,
		"version":         p.Version,
		"schema":          rawJSON(p.Schema),
		"rules":           rawJSON(p.Rules),
		"unit_map":        rawJSON(p.UnitMap),
		"required_fields": rawJSON(p.RequiredFields),
		"status":          p.Status,
		"active":          p.Active,
		"published_at":    p.PublishedAt,
		"created_at":      p.CreatedAt,
	}
}

// rawJSON parses a JSON string back to a JSON value so responses nest objects
// rather than double-encoding them as strings.
func rawJSON(s string) any {
	if s == "" {
		return nil
	}
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return s
	}
	return v
}

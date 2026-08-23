package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
)

func TestHealth(t *testing.T) {
	s := &Server{mux: http.NewServeMux()}
	s.mux.HandleFunc("/healthz", handleHealth)
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rr := httptest.NewRecorder()
	s.mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	if rr.Body.String() == "" {
		t.Error("empty body")
	}
}

func TestHTTPStatusFor(t *testing.T) {
	cases := []struct {
		code errs.Code
		want int
	}{
		{errs.CodeValidation, http.StatusBadRequest},
		{errs.CodeNotFound, http.StatusNotFound},
		{errs.CodeConflict, http.StatusConflict},
		{errs.CodeLimitExceeded, http.StatusRequestEntityTooLarge},
		{errs.CodeUnsupportedFmt, http.StatusBadRequest},
		{errs.CodeInternal, http.StatusInternalServerError},
	}
	for _, c := range cases {
		e := errs.New(c.code, "x")
		if got := httpStatusFor(e); got != c.want {
			t.Errorf("httpStatusFor(%s) = %d, want %d", c.code, got, c.want)
		}
	}
}

func TestRawJSON(t *testing.T) {
	if rawJSON("") != nil {
		t.Errorf("rawJSON empty should be nil")
	}
	if rawJSON(`{"a":1}`) == nil {
		t.Errorf("rawJSON valid object should decode")
	}
	if rawJSON("not json") != "not json" {
		t.Errorf("rawJSON invalid should fall back to string")
	}
}

func TestMappingDTO(t *testing.T) {
	d := mappingDTO(&domain.MappingProfile{ID: 1, Name: "n", Version: "v1", Status: "draft"})
	if d["id"].(int64) != 1 || d["version"].(string) != "v1" {
		t.Errorf("mappingDTO fields wrong: %v", d)
	}
	if _, ok := d["active"].(bool); !ok {
		t.Errorf("active should be bool, got %T", d["active"])
	}
}

func TestParsePagingInvalid(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/jobs/1/records?page=-1", nil)
	if _, _, err := parsePaging(r); err == nil {
		t.Error("expected error for negative page")
	}
	r2 := httptest.NewRequest(http.MethodGet, "/jobs/1/records?size=0", nil)
	if _, _, err := parsePaging(r2); err == nil {
		t.Error("expected error for zero size")
	}
}

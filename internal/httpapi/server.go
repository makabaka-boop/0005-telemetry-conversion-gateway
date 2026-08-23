package httpapi

import (
	"net/http"

	"telemetry-gateway/internal/config"
	"telemetry-gateway/internal/mapping"
	"telemetry-gateway/internal/service"
	"telemetry-gateway/internal/store"
	"telemetry-gateway/internal/worker"
)

// Server holds HTTP dependencies.
type Server struct {
	cfg     config.Config
	repo    *store.Repo
	svc     *service.Service
	manager *mapping.Manager
	worker  *worker.Worker
	mux     *http.ServeMux
}

func NewServer(cfg config.Config, repo *store.Repo, svc *service.Service, mgr *mapping.Manager, wk *worker.Worker) *http.Server {
	s := &Server{cfg: cfg, repo: repo, svc: svc, manager: mgr, worker: wk, mux: http.NewServeMux()}
	s.routes()
	return &http.Server{Addr: cfg.Addr, Handler: s.mux}
}

func (s *Server) routes() {
	s.mux.HandleFunc("/healthz", handleHealth)
	s.mux.HandleFunc("/jobs", s.handleJobs)
	s.mux.HandleFunc("/jobs/", s.handleJobByPath)
	s.mux.HandleFunc("/mappings", s.handleMappings)
	s.mux.HandleFunc("/mappings/", s.handleMappingByPath)
	s.mux.HandleFunc("/devices/", s.handleDeviceByPath)
}

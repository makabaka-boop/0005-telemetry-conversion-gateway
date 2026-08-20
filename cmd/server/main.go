package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"telemetry-gateway/internal/config"
	"telemetry-gateway/internal/httpapi"
	"telemetry-gateway/internal/mapping"
	"telemetry-gateway/internal/service"
	"telemetry-gateway/internal/store"
	"telemetry-gateway/internal/worker"
)

func main() {
	cfg := config.Load()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer st.Close()

	if err := store.Migrate(ctx, st.DB()); err != nil {
		log.Fatalf("migrate: %v", err)
	}

	if err := store.SeedDefaultMapping(ctx, st.DB()); err != nil {
		log.Fatalf("seed mapping: %v", err)
	}

	repo := store.NewRepo(st)
	mapper := mapping.NewService(repo)
	manager := mapping.NewManager(repo)
	svc := service.New(repo, mapper, cfg.BadDir, cfg.UploadsDir)
	wk := worker.New(cfg.WorkerCount, svc, repo)
	wk.Resume()

	server := httpapi.NewServer(cfg, repo, svc, manager, wk)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := server.ListenAndServe(); err != nil {
			log.Printf("server: %v", err)
			cancel()
		}
	}()

	select {
	case <-stop:
		log.Println("shutdown signal received")
	case <-ctx.Done():
		log.Println("internal shutdown")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = server.Shutdown(shutdownCtx)
	_ = wk.Close()
	log.Println("exited")
}

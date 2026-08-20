package worker

import (
	"context"
	"log"
	"sync"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/service"
)

// Worker is a bounded background queue that executes conversion jobs.
// It runs at most `concurrency` jobs in parallel and buffers the rest.
type Worker struct {
	svc     *service.Service
	repo    UnfinishedJobLister
	jobs    chan int64
	wg      sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelFunc
	started bool
}

// UnfinishedJobLister exposes the jobs that need (re)execution on startup.
type UnfinishedJobLister interface {
	ListUnfinishedJobs(ctx context.Context, states []domain.JobState) ([]int64, error)
}

// New starts `concurrency` background goroutines draining a shared queue.
func New(concurrency int, svc *service.Service, repo UnfinishedJobLister) *Worker {
	if concurrency < 1 {
		concurrency = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &Worker{
		svc:    svc,
		repo:   repo,
		jobs:   make(chan int64, 1024),
		ctx:    ctx,
		cancel: cancel,
	}
	for i := 0; i < concurrency; i++ {
		w.wg.Add(1)
		go w.loop()
	}
	return w
}

// Enqueue schedules a job for background processing.
func (w *Worker) Enqueue(jobID int64) {
	select {
	case w.jobs <- jobID:
	case <-w.ctx.Done():
	}
}

// Resume re-enqueues jobs left PENDING or RUNNING by a previous process so a
// restart continues them (RUNNING jobs resume from their checkpoint).
func (w *Worker) Resume() {
	if w.repo == nil {
		return
	}
	ids, err := w.repo.ListUnfinishedJobs(w.ctx, []domain.JobState{domain.StatePending, domain.StateRunning})
	if err != nil {
		log.Printf("worker: resume query failed: %v", err)
		return
	}
	for _, id := range ids {
		w.Enqueue(id)
	}
}

func (w *Worker) loop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.ctx.Done():
			return
		case id := <-w.jobs:
			jobCtx, jobCancel := context.WithCancel(w.ctx)
			err := w.svc.Run(jobCtx, id)
			jobCancel()
			if err != nil {
				log.Printf("worker: job %d failed: %v", id, err)
			}
		}
	}
}

// Close stops the worker and waits for in-flight jobs.
func (w *Worker) Close() error {
	w.cancel()
	w.wg.Wait()
	return nil
}

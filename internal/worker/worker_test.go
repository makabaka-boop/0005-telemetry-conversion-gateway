package worker

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/mapping"
	"telemetry-gateway/internal/service"
	"telemetry-gateway/internal/store"
)

func dbURL() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return "postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable"
}

// csvInput builds a valid CSV upload with `rows` data rows (plus header). Every
// row passes the default mapping and validation so, in the absence of the
// canceled-context bug, both jobs would reach SUCCEEDED.
func csvInput(rows int) []byte {
	var b strings.Builder
	b.WriteString("device_id,collected_at,metric_name,metric_value,unit\n")
	for i := 1; i <= rows; i++ {
		fmt.Fprintf(&b, "dev-%d,2024-01-01 00:00:00,temperature,23.5,celsius\n", i)
	}
	return []byte(b.String())
}

func waitTerminal(t *testing.T, repo *store.Repo, ids ...int64) map[int64]*domain.Job {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	out := map[int64]*domain.Job{}
	for time.Now().Before(deadline) {
		done := true
		for _, id := range ids {
			j, err := repo.GetJob(id)
			if err != nil {
				t.Fatalf("GetJob(%d): %v", id, err)
			}
			out[id] = j
			if !j.State.IsTerminal() {
				done = false
			}
		}
		if done {
			return out
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("jobs did not reach a terminal state within 10s: %v", states(out))
	return nil
}

func states(m map[int64]*domain.Job) []string {
	var s []string
	for id, j := range m {
		s = append(s, fmt.Sprintf("%d=%s(success=%d)", id, j.State, j.SuccessCount))
	}
	return s
}

// TestSequentialJobsOver100Records reproduces the cross-layer failure where the
// worker cancels each per-job context after Run returns, but the first job's
// context is cached by the service and reused for checkpoint writes on later
// jobs. With both inputs exceeding the 100-record checkpoint threshold, the
// second job's first checkpoint flush must fail with "context canceled" and the
// job ends in FAILED.
func TestSequentialJobsOver100Records(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, dbURL())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	if err := store.Migrate(ctx, st.DB()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := store.SeedDefaultMapping(ctx, st.DB()); err != nil {
		t.Fatalf("seed mapping: %v", err)
	}

	repo := store.NewRepo(st)
	mapper := mapping.NewService(repo)
	svc := service.New(repo, mapper, t.TempDir(), t.TempDir())

	// Two jobs, each with more than 100 records so a checkpoint flush is reached.
	jobs := []*domain.Job{}
	for i := 0; i < 2; i++ {
		job, err := svc.Submit(ctx, domain.FormatCSV, "v1", csvInput(150))
		if err != nil {
			t.Fatalf("submit job %d: %v", i, err)
		}
		jobs = append(jobs, job)
	}

	ids := []int64{jobs[0].ID, jobs[1].ID}

	// A single worker executes both jobs sequentially; after each Run returns it
	// cancels the per-job context, exactly as the production loop does.
	w := New(1, svc, repo)
	for _, id := range ids {
		w.Enqueue(id)
	}

	res := waitTerminal(t, repo, ids...)

	first := res[ids[0]]
	second := res[ids[1]]

	if first.State != domain.StateSucceeded {
		t.Fatalf("first job state = %s, want SUCCEEDED (success=%d)", first.State, first.SuccessCount)
	}
	if first.SuccessCount != 150 {
		t.Errorf("first job success_count = %d, want 150", first.SuccessCount)
	}

	// The bug: the second job is driven by the first job's now-canceled context
	// for checkpoint writes, so its flush fails and it is marked FAILED.
	if second.State != domain.StateFailed {
		t.Fatalf("second job state = %s, want FAILED; reproduction not triggered", second.State)
	}
	// Conversion is interrupted before any checkpoint commit succeeds, so the
	// second job has not persisted its records.
	if second.SuccessCount != 0 {
		t.Errorf("second job success_count = %d, want 0 (interrupted at first flush)", second.SuccessCount)
	}
}

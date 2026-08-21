package service

import (
	"context"
	"io"
	"os"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
)

// Rerun re-runs a terminal job. If repair data is supplied it becomes the new
// input for the next run (a repaired subset); otherwise the original upload is
// re-processed. A fresh JobRun is created and the checkpoint is reset so the
// run starts from the beginning.
func (s *Service) Rerun(ctx context.Context, jobID int64, repair []byte) (*domain.Job, error) {
	job, err := s.repo.GetJob(jobID)
	if err != nil {
		return nil, errs.NotFound("job not found")
	}
	if !job.State.IsTerminal() {
		return nil, errs.Conflict("job must be in a terminal state to rerun")
	}

	runNo, err := s.repo.GetJobRun(jobID)
	if err != nil {
		return nil, errs.Internal("read run count: " + err.Error())
	}
	next := runNo + 1

	var committed string
	if len(repair) > 0 {
		committed, err = s.files.SaveRerunInput(jobID, next, repair)
		if err != nil {
			return nil, errs.Internal("persist rerun input: " + err.Error())
		}
		if err := s.verifyPersistedInput(committed, repair); err != nil {
			return nil, errs.Internal("verify rerun input: " + err.Error())
		}
	}
	if err := s.repo.ResetCheckpoint(ctx, jobID); err != nil {
		return nil, errs.Internal("reset checkpoint: " + err.Error())
	}
	if err := s.repo.SetJobState(ctx, jobID, domain.StatePending); err != nil {
		return nil, errs.Internal("reset job state: " + err.Error())
	}
	_ = s.repo.AppendAudit(ctx, "job", jobID, "rerun", map[string]any{"next_run": next, "repair": len(repair) > 0})

	job, err = s.repo.GetJob(jobID)
	if err != nil {
		return nil, errs.Internal("reload job: " + err.Error())
	}
	return job, nil
}

// verifyPersistedInput reads back a just-written input file and confirms that
// the committed byte count matches the payload that was handed to the store,
// guarding against a silently truncated write.
func (s *Service) verifyPersistedInput(path string, want []byte) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	got, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	if len(got) != len(want) {
		return errs.Internal("rerun input length mismatch")
	}
	return nil
}

// BadRecordsFilePath returns the isolation file path for a job's run.
func (s *Service) BadRecordsFilePath(jobID int64, runNo int) string {
	return badFilePath(s.badDir, jobID, runNo)
}

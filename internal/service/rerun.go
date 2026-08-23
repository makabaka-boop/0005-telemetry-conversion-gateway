package service

import (
	"context"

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

	if len(repair) > 0 {
		if _, err := s.files.SaveRerunInput(jobID, next, repair); err != nil {
			return nil, errs.Internal("persist rerun input: " + err.Error())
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

// BadRecordsFilePath returns the isolation file path for a job's run.
func (s *Service) BadRecordsFilePath(jobID int64, runNo int) string {
	return badFilePath(s.badDir, jobID, runNo)
}

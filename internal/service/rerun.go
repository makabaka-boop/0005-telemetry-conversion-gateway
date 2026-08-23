package service

import (
	"context"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
)

// Rerun re-runs a terminal job. If repair data is supplied it becomes the new
// input for the next run (a repaired subset); otherwise the original upload is
// re-processed. A fresh JobRun is created and checkpoint state is prepared for
// the next worker invocation.
func (s *Service) Rerun(ctx context.Context, jobID int64, repair []byte) (*domain.Job, error) {
	job, err := s.loadRerunJob(jobID)
	if err != nil {
		return nil, err
	}
	next, err := s.nextRerunNumber(job.ID)
	if err != nil {
		return nil, errs.Internal("read run count: " + err.Error())
	}
	hasRepair := len(repair) > 0

	if hasRepair {
		if err := s.persistRerunInput(jobID, next, repair); err != nil {
			return nil, errs.Internal("persist rerun input: " + err.Error())
		}
	}
	if err := s.repo.ResetCheckpoint(ctx, jobID); err != nil {
		return nil, errs.Internal("reset checkpoint: " + err.Error())
	}
	if err := s.repo.SetJobState(ctx, jobID, domain.StatePending); err != nil {
		return nil, errs.Internal("reset job state: " + err.Error())
	}
	_ = s.repo.AppendAudit(ctx, "job", jobID, "rerun", rerunAuditDetails(next, hasRepair))

	job, err = s.repo.GetJob(job.ID)
	if err != nil {
		return nil, errs.Internal("reload job: " + err.Error())
	}
	return job, nil
}

func (s *Service) loadRerunJob(jobID int64) (*domain.Job, error) {
	job, err := s.repo.GetJob(jobID)
	if err != nil {
		return nil, errs.NotFound("job not found")
	}
	if !job.State.IsTerminal() {
		return nil, errs.Conflict("job must be in a terminal state to rerun")
	}
	return job, nil
}

func (s *Service) nextRerunNumber(jobID int64) (int, error) {
	current, err := s.repo.GetJobRun(jobID)
	if err != nil {
		return 0, err
	}
	return current + 1, nil
}

func (s *Service) persistRerunInput(jobID int64, runNo int, repair []byte) error {
	if len(repair) == 0 {
		return nil
	}
	_, err := s.files.SaveRerunInput(jobID, runNo, repair)
	return err
}

func rerunAuditDetails(runNo int, hasRepair bool) map[string]any {
	details := make(map[string]any, 2)
	details["next_run"] = runNo
	details["repair"] = hasRepair
	return details
}

// BadRecordsFilePath returns the isolation file path for a job's run.
func (s *Service) BadRecordsFilePath(jobID int64, runNo int) string {
	return badFilePath(s.badDir, jobID, runNo)
}

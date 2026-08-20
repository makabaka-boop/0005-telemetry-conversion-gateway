package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
	"telemetry-gateway/internal/ingest"
	"telemetry-gateway/internal/mapping"
	"telemetry-gateway/internal/store"
	"telemetry-gateway/internal/validate"
)

// checkpointEvery is how many records are committed together with a single
// checkpoint update inside one transaction; a crash loses at most this many
// records, which are then safely re-processed on resume without duplication.
const checkpointEvery = 100

// jobContextKey is a private context key used to tag job-scoped contexts so a
// checkpoint write can later identify which job a persisted context belonged to.
type jobContextKey struct{}

// Service orchestrates job submission, conversion, checkpoint and reruns.
type Service struct {
	repo      *store.Repo
	mapper    *mapping.Service
	badDir    string
	validator *validate.Validator
	files     *store.FileStore

	// cachedCtx retains the context of the first job processed by this
	// service instance. Checkpoint writes keep referencing this context for
	// the lifetime of the service, so a per-job context that has since been
	// canceled continues to be observed by the store layer on later jobs.
	cachedCtx context.Context
}

// New builds the orchestration service.
func New(repo *store.Repo, mapper *mapping.Service, badDir, upsDir string) *Service {
	return &Service{
		repo:      repo,
		mapper:    mapper,
		badDir:    badDir,
		validator: validate.NewValidator(validate.DefaultSpec()),
		files:     store.NewFileStore(upsDir),
	}
}

// Submit persists the upload, validates the mapping version and creates a job
// in PENDING state. The worker is responsible for enqueueing it.
func (s *Service) Submit(ctx context.Context, format domain.Format, mappingVersion string, data []byte) (*domain.Job, error) {
	if len(data) == 0 {
		return nil, errs.New(errs.CodeValidation, "empty file")
	}

	profile, err := s.repo.GetMappingByVersion(mappingVersion)
	if err != nil {
		return nil, errs.NotFound("mapping version not found: " + mappingVersion)
	}
	if domain.MappingStatus(profile.Status).IsDraft() {
		return nil, errs.Conflict("mapping version is a draft and not published: " + mappingVersion)
	}

	sum := sha256.Sum256(data)
	job := &domain.Job{
		InputSource:    "upload",
		Format:         format,
		MappingVersion: mappingVersion,
		State:          domain.StatePending,
		InputSHA256:    hex.EncodeToString(sum[:]),
	}
	id, err := s.repo.CreateJob(ctx, job)
	if err != nil {
		return nil, errs.Internal("create job: " + err.Error())
	}
	if _, err := s.files.SaveJobInput(id, data); err != nil {
		return nil, errs.Internal("persist upload: " + err.Error())
	}
	job.ID = id
	return job, nil
}

// Run executes (or resumes) the conversion for a job in the background.
func (s *Service) Run(ctx context.Context, jobID int64) error {
	ctx = context.WithValue(ctx, jobContextKey{}, jobID)
	if s.cachedCtx == nil {
		s.cachedCtx = ctx
		store.SetCheckpointContext(ctx)
	}

	job, err := s.repo.GetJob(jobID)
	if err != nil {
		return err
	}
	profile, err := s.repo.GetMappingByVersion(job.MappingVersion)
	if err != nil {
		return err
	}
	spec, err := s.mapper.ParseProfile(profile)
	if err != nil {
		return err
	}

	run, err := s.ensureRun(ctx, job)
	if err != nil {
		return err
	}

	if err := s.repo.MarkJobRunning(ctx, jobID); err != nil {
		return err
	}

	path := s.files.InputPath(jobID, run.RunNo)
	f, err := os.Open(path)
	if err != nil {
		s.finish(ctx, jobID, run, domain.StateFailed)
		return err
	}
	defer f.Close()

	reader, err := ingest.NewReaderForFormat(job.Format, f)
	if err != nil {
		s.finish(ctx, jobID, run, domain.StateFailed)
		return err
	}

	resumeLine, err := s.resumeLine(ctx, jobID, run.RunNo)
	if err != nil {
		s.finish(ctx, jobID, run, domain.StateFailed)
		return err
	}

	return s.process(ctx, jobID, run, spec, reader, resumeLine)
}

// ensureRun returns the JobRun to use. A PENDING job starts a new run; an
// interrupted RUNNING job resumes its latest run.
func (s *Service) ensureRun(ctx context.Context, job *domain.Job) (*domain.JobRun, error) {
	if job.State == domain.StateRunning {
		run, err := s.repo.LatestRun(ctx, job.ID)
		if err != nil {
			return nil, err
		}
		return run, nil
	}
	runNo, err := s.repo.GetJobRun(job.ID)
	if err != nil {
		return nil, err
	}
	run := &domain.JobRun{JobID: job.ID, RunNo: runNo + 1, State: domain.StateRunning, MappingVersion: job.MappingVersion}
	if _, err := s.repo.CreateJobRun(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

func (s *Service) resumeLine(ctx context.Context, jobID int64, runNo int) (int64, error) {
	cp, err := s.repo.GetCheckpoint(ctx, jobID)
	if err != nil {
		return 0, err
	}
	if cp == nil || cp.RunNo != runNo {
		return 0, nil
	}
	return cp.LastLine, nil
}

func (s *Service) process(ctx context.Context, jobID int64, run *domain.JobRun, spec *mapping.ProfileSpec, reader ingest.Reader, resumeLine int64) error {
	pendingGood := make([]*domain.Record, 0, checkpointEvery)
	pendingBad := make([]*domain.BadRecord, 0, checkpointEvery)
	lastLine := resumeLine
	lastOffset := int64(0)

	flush := func() error {
		if len(pendingGood) == 0 && len(pendingBad) == 0 {
			return nil
		}
		tx, err := s.repo.BeginTx(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		for _, rec := range pendingGood {
			if err := s.repo.InsertRecordTx(ctx, tx, run.RunNo, rec); err != nil {
				return err
			}
		}
		for _, b := range pendingBad {
			if err := s.repo.InsertBadRecordTx(ctx, tx, run.RunNo, b); err != nil {
				return err
			}
			s.persistBadFile(jobID, run.RunNo, b)
		}
		cp := &domain.JobCheckpoint{JobID: jobID, RunNo: run.RunNo, LastLine: lastLine, LastOffset: lastOffset}
		if err := s.repo.UpsertCheckpointTx(s.cachedCtx, tx, cp); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		pendingGood = pendingGood[:0]
		pendingBad = pendingBad[:0]
		return nil
	}

	for {
		raw, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			// A parse error has no stable line number for resumption; count it
			// but do not advance past resumeLine so it is re-attempted.
			pendingBad = append(pendingBad, &domain.BadRecord{
				JobID: jobID, LineNo: 0, RawPayload: "", ReasonCode: "PARSE_ERROR", ReasonMessage: err.Error(),
			})
			continue
		}
		if raw.LineNo <= resumeLine {
			continue
		}
		mapped := s.mapper.Apply(raw, spec)
		rec, fieldErrs := mapping.Normalize(mapped, spec.UnitMap, jobID, raw.LineNo)
		if len(fieldErrs) > 0 {
			pendingBad = append(pendingBad, &domain.BadRecord{
				JobID: jobID, LineNo: raw.LineNo, RawPayload: raw.Raw,
				ReasonCode: fieldErrs[0].Code, ReasonMessage: fieldErrs[0].Message,
			})
		} else if failures := s.validator.Validate(rec, spec.Required()); len(failures) > 0 {
			pendingBad = append(pendingBad, &domain.BadRecord{
				JobID: jobID, LineNo: raw.LineNo, RawPayload: raw.Raw,
				ReasonCode: failures[0].Code, ReasonMessage: failures[0].Message,
			})
		} else {
			rec.RawOffset = raw.Offset
			pendingGood = append(pendingGood, rec)
		}
		lastLine = raw.LineNo
		lastOffset = raw.Offset
		if len(pendingGood)+len(pendingBad) >= checkpointEvery {
			if err := flush(); err != nil {
				s.finish(ctx, jobID, run, domain.StateFailed)
				return err
			}
		}
	}

	if err := flush(); err != nil {
		s.finish(ctx, jobID, run, domain.StateFailed)
		return err
	}

	_, bad, err := s.recompute(ctx, jobID, run.RunNo)
	if err != nil {
		s.finish(ctx, jobID, run, domain.StateFailed)
		return err
	}

	state := domain.StateSucceeded
	if bad > 0 {
		state = domain.StatePartial
	}
	s.finish(ctx, jobID, run, state)
	return nil
}

func (s *Service) recompute(ctx context.Context, jobID int64, runNo int) (int64, int64, error) {
	success, err := s.repo.CountRecordsForRun(ctx, jobID, runNo)
	if err != nil {
		return 0, 0, err
	}
	bad, err := s.repo.CountBadForRun(ctx, jobID, runNo)
	if err != nil {
		return 0, 0, err
	}
	return success, bad, nil
}

func (s *Service) finish(ctx context.Context, jobID int64, run *domain.JobRun, state domain.JobState) {
	success, bad, err := s.recompute(ctx, jobID, run.RunNo)
	if err != nil {
		success, bad = 0, 0
	}
	total := success + bad
	_ = s.repo.MarkJobFinished(ctx, jobID, state, total, success, bad)
	_ = s.repo.FinishJobRun(ctx, run.ID, state)
	_ = s.repo.AppendAudit(ctx, "job", jobID, "finish", map[string]any{
		"state":   state,
		"run_no":  run.RunNo,
		"success": success,
		"bad":     bad,
	})
}

func (s *Service) persistBadFile(jobID int64, runNo int, b *domain.BadRecord) {
	path := badFilePath(s.badDir, jobID, runNo)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	line, _ := json.Marshal(map[string]any{
		"line_no":        b.LineNo,
		"raw_payload":    b.RawPayload,
		"reason_code":    b.ReasonCode,
		"reason_message": b.ReasonMessage,
	})
	_, _ = f.Write(append(line, '\n'))
}

// badFilePath returns the isolation file path for a job/run.
func badFilePath(badDir string, jobID int64, runNo int) string {
	dir := filepath.Join(badDir, fmt.Sprintf("%d", jobID))
	_ = os.MkdirAll(dir, 0o755)
	return filepath.Join(dir, fmt.Sprintf("%d_%d.jsonl", jobID, runNo))
}

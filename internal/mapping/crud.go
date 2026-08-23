package mapping

import (
	"context"
	"encoding/json"
	"fmt"

	"telemetry-gateway/internal/domain"
	"telemetry-gateway/internal/errs"
)

// CRUDRepo is the persistence surface the mapping manager needs.
type CRUDRepo interface {
	GetMappingByID(ctx context.Context, id int64) (*domain.MappingProfile, error)
	ListMappings(ctx context.Context) ([]domain.MappingProfile, error)
	CreateMapping(ctx context.Context, p *domain.MappingProfile) (int64, error)
	UpdateMappingContents(ctx context.Context, id int64, p Params) error
	ActivateMapping(ctx context.Context, id int64) error
	NextMappingVersion(ctx context.Context) (string, error)
	AppendAudit(ctx context.Context, entity string, entityID int64, action string, details map[string]any) error
}

// Params carries user-supplied mapping definition fields.
type Params struct {
	Name           string
	Schema         string
	Rules          string
	UnitMap        string
	RequiredFields string
}

// Manager implements mapping version lifecycle: create draft, edit draft,
// publish, rollback, and validation before activation.
type Manager struct {
	repo CRUDRepo
}

// NewManager builds a Manager over the given repo.
func NewManager(repo CRUDRepo) *Manager {
	return &Manager{repo: repo}
}

// Create validates the definition and inserts a new draft version.
func (m *Manager) Create(ctx context.Context, name string, schema, rules, unitMap, required string) (*domain.MappingProfile, error) {
	if name == "" {
		return nil, errs.Validation("name is required")
	}
	if err := ValidateDefinition(schema, rules, unitMap, required); err != nil {
		return nil, err
	}
	version, err := m.repo.NextMappingVersion(ctx)
	if err != nil {
		return nil, errs.Internal("assign version: " + err.Error())
	}
	p := &domain.MappingProfile{
		Name:           name,
		Version:        version,
		Schema:         schema,
		Rules:          rules,
		UnitMap:        unitMap,
		RequiredFields: required,
		Status:         string(domain.MappingDraft),
	}
	if _, err := m.repo.CreateMapping(ctx, p); err != nil {
		return nil, errs.Internal("create mapping: " + err.Error())
	}
	_ = m.repo.AppendAudit(ctx, "mapping", p.ID, "create", map[string]any{"version": version})
	return p, nil
}

// Update edits an existing draft version. Published versions are immutable.
func (m *Manager) Update(ctx context.Context, id int64, params Params) (*domain.MappingProfile, error) {
	existing, err := m.repo.GetMappingByID(ctx, id)
	if err != nil {
		return nil, errs.NotFound("mapping not found")
	}
	if !domain.MappingStatus(existing.Status).IsDraft() {
		return nil, errs.Conflict("published version is immutable; create a new draft instead")
	}
	if err := ValidateDefinition(params.Schema, params.Rules, params.UnitMap, params.RequiredFields); err != nil {
		return nil, err
	}
	name := params.Name
	if name == "" {
		name = existing.Name
	}
	if err := m.repo.UpdateMappingContents(ctx, id, Params{name, params.Schema, params.Rules, params.UnitMap, params.RequiredFields}); err != nil {
		return nil, errs.Internal("update mapping: " + err.Error())
	}
	_ = m.repo.AppendAudit(ctx, "mapping", id, "update", map[string]any{"version": existing.Version})
	return m.repo.GetMappingByID(ctx, id)
}

// Publish validates a draft and activates it as the single published version.
func (m *Manager) Publish(ctx context.Context, id int64) (*domain.MappingProfile, error) {
	p, err := m.repo.GetMappingByID(ctx, id)
	if err != nil {
		return nil, errs.NotFound("mapping not found")
	}
	if err := ValidateDefinition(p.Schema, p.Rules, p.UnitMap, p.RequiredFields); err != nil {
		return nil, err
	}
	if err := m.repo.ActivateMapping(ctx, id); err != nil {
		return nil, errs.Internal("publish mapping: " + err.Error())
	}
	_ = m.repo.AppendAudit(ctx, "mapping", id, "publish", map[string]any{"version": p.Version})
	return m.repo.GetMappingByID(ctx, id)
}

// Rollback re-activates a previously published version.
func (m *Manager) Rollback(ctx context.Context, id int64) (*domain.MappingProfile, error) {
	p, err := m.repo.GetMappingByID(ctx, id)
	if err != nil {
		return nil, errs.NotFound("mapping not found")
	}
	if domain.MappingStatus(p.Status).IsDraft() {
		return nil, errs.Conflict("cannot roll back to a draft version")
	}
	if err := m.repo.ActivateMapping(ctx, id); err != nil {
		return nil, errs.Internal("rollback mapping: " + err.Error())
	}
	_ = m.repo.AppendAudit(ctx, "mapping", id, "rollback", map[string]any{"version": p.Version})
	return m.repo.GetMappingByID(ctx, id)
}

// Get returns a mapping by ID.
func (m *Manager) Get(ctx context.Context, id int64) (*domain.MappingProfile, error) {
	p, err := m.repo.GetMappingByID(ctx, id)
	if err != nil {
		return nil, errs.NotFound("mapping not found")
	}
	return p, nil
}

// List returns all mapping versions.
func (m *Manager) List(ctx context.Context) ([]domain.MappingProfile, error) {
	return m.repo.ListMappings(ctx)
}

// ValidateDefinition ensures schema/rules/unit_map/required parse as valid JSON
// and that every rule target is declared in the schema.
func ValidateDefinition(schema, rules, unitMap, required string) error {
	var s map[string]string
	if err := json.Unmarshal([]byte(schema), &s); err != nil {
		return errs.Validation("schema must be a JSON object: " + err.Error())
	}
	var rs []RuleSpec
	if err := json.Unmarshal([]byte(rules), &rs); err != nil {
		return errs.Validation("rules must be a JSON array: " + err.Error())
	}
	var um map[string]string
	if err := json.Unmarshal([]byte(unitMap), &um); err != nil {
		return errs.Validation("unit_map must be a JSON object: " + err.Error())
	}
	var req []string
	if err := json.Unmarshal([]byte(required), &req); err != nil {
		return errs.Validation("required must be a JSON array: " + err.Error())
	}
	for _, r := range rs {
		if r.Source == "" || r.Target == "" {
			return errs.Validation("each rule needs a non-empty source and target")
		}
		if _, ok := s[r.Target]; !ok {
			return errs.Validation(fmt.Sprintf("rule target %q is not declared in schema", r.Target))
		}
	}
	return nil
}

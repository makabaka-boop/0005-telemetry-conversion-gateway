package mapping

import (
	"context"
	"testing"

	"telemetry-gateway/internal/domain"
)

type fakeCRUDRepo struct {
	profiles map[int64]*domain.MappingProfile
	nextID   int64
	nextVer  int
}

func newFakeCRUDRepo() *fakeCRUDRepo {
	return &fakeCRUDRepo{profiles: map[int64]*domain.MappingProfile{}, nextVer: 0}
}

func (f *fakeCRUDRepo) GetMappingByID(ctx context.Context, id int64) (*domain.MappingProfile, error) {
	return f.profiles[id], nil
}
func (f *fakeCRUDRepo) GetMappingByVersion(v string) (*domain.MappingProfile, error) {
	for _, p := range f.profiles {
		if p.Version == v {
			return p, nil
		}
	}
	return nil, errNotFound
}
func (f *fakeCRUDRepo) ListMappings(ctx context.Context) ([]domain.MappingProfile, error) {
	var out []domain.MappingProfile
	for _, p := range f.profiles {
		out = append(out, *p)
	}
	return out, nil
}
func (f *fakeCRUDRepo) CreateMapping(ctx context.Context, p *domain.MappingProfile) (int64, error) {
	f.nextID++
	p.ID = f.nextID
	f.profiles[p.ID] = p
	return p.ID, nil
}
func (f *fakeCRUDRepo) UpdateMappingContents(ctx context.Context, id int64, p Params) error {
	prof := f.profiles[id]
	prof.Name = p.Name
	prof.Schema = p.Schema
	prof.Rules = p.Rules
	prof.UnitMap = p.UnitMap
	prof.RequiredFields = p.RequiredFields
	return nil
}
func (f *fakeCRUDRepo) ActivateMapping(ctx context.Context, id int64) error {
	for _, p := range f.profiles {
		p.Active = false
	}
	f.profiles[id].Status = string(domain.MappingPublished)
	f.profiles[id].Active = true
	return nil
}
func (f *fakeCRUDRepo) NextMappingVersion(ctx context.Context) (string, error) {
	f.nextVer++
	return "v" + itoa(f.nextVer), nil
}
func (f *fakeCRUDRepo) AppendAudit(ctx context.Context, entity string, entityID int64, action string, details map[string]any) error {
	return nil
}

var errNotFound = &notFoundError{}

type notFoundError struct{}

func (n *notFoundError) Error() string { return "not found" }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

const testSchema = `{"device_id":"text","collected_at":"timestamp","metric_name":"text","metric_value":"double","unit":"text"}`
const testRules = `[{"source":"device_id","target":"device_id"},{"source":"collected_at","target":"collected_at"},{"source":"metric_name","target":"metric_name"},{"source":"metric_value","target":"metric_value"},{"source":"unit","target":"unit"}]`

func TestValidateDefinitionOK(t *testing.T) {
	if err := ValidateDefinition(testSchema, testRules, `{}`, `["device_id"]`); err != nil {
		t.Fatalf("expected valid, got %v", err)
	}
}

func TestValidateDefinitionBadSchema(t *testing.T) {
	if err := ValidateDefinition(`not-json`, testRules, `{}`, `[]`); err == nil {
		t.Fatal("expected error for invalid schema")
	}
}

func TestValidateDefinitionUnknownTarget(t *testing.T) {
	bad := `[{"source":"a","target":"nope"}]`
	if err := ValidateDefinition(testSchema, bad, `{}`, `[]`); err == nil {
		t.Fatal("expected error for undeclared rule target")
	}
}

func TestManagerCreatePublishRollback(t *testing.T) {
	repo := newFakeCRUDRepo()
	m := NewManager(repo)
	ctx := context.Background()

	p, err := m.Create(ctx, "custom", testSchema, testRules, `{}`, `["device_id","metric_value"]`)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if p.Version != "v1" {
		t.Errorf("version = %q, want v1", p.Version)
	}
	if !domain.MappingStatus(p.Status).IsDraft() {
		t.Errorf("new profile should be draft, got %q", p.Status)
	}

	pub, err := m.Publish(ctx, p.ID)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if !pub.Active || !domain.MappingStatus(pub.Status).IsPublished() {
		t.Errorf("published profile should be active, got active=%v status=%q", pub.Active, pub.Status)
	}

	// A second version becomes the active one, then roll back to the first.
	p2, _ := m.Create(ctx, "custom2", testSchema, testRules, `{}`, `["device_id"]`)
	if _, err := m.Publish(ctx, p2.ID); err != nil {
		t.Fatalf("Publish p2: %v", err)
	}
	rolled, err := m.Rollback(ctx, p.ID)
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if !rolled.Active {
		t.Errorf("rollback should re-activate original version")
	}
}

func TestManagerCannotUpdatePublished(t *testing.T) {
	repo := newFakeCRUDRepo()
	m := NewManager(repo)
	ctx := context.Background()
	p, _ := m.Create(ctx, "c", testSchema, testRules, `{}`, `[]`)
	if _, err := m.Publish(ctx, p.ID); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if _, err := m.Update(ctx, p.ID, Params{Name: "changed", Schema: testSchema, Rules: testRules, UnitMap: `{}`, RequiredFields: `[]`}); err == nil {
		t.Fatal("expected error updating a published version")
	}
}

func TestManagerCannotRollbackDraft(t *testing.T) {
	repo := newFakeCRUDRepo()
	m := NewManager(repo)
	ctx := context.Background()
	p, _ := m.Create(ctx, "c", testSchema, testRules, `{}`, `[]`)
	if _, err := m.Rollback(ctx, p.ID); err == nil {
		t.Fatal("expected error rolling back to a draft")
	}
}

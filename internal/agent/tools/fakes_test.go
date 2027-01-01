package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var allKinds = []agent.SessionKind{
	agent.KindArchitect, agent.KindEngineer, agent.KindReviewer,
	agent.KindTriager, agent.KindDispatcher, agent.KindAssistant,
}

const testTenant = tenant.ID("tenant-a")

var errNotUsed = errors.New("fake: not used by these tests")

// tenantOf returns the tenant ctx carries, empty when none.
func tenantOf(ctx context.Context) tenant.ID {
	t, _ := tenant.FromContext(ctx)
	return t
}

type fakeCallers struct {
	caller agent.Caller
	err    error
}

func (f *fakeCallers) CallerOf(context.Context) (agent.Caller, error) {
	return f.caller, f.err
}

// fakeStore keeps questions by ID and records every call with the tenant of
// its context.
type fakeStore struct {
	questions map[agent.QuestionID]agent.QuestionRecord
	recorded  []port.QuestionInput
	calls     []string
	tenants   []tenant.ID
}

func newFakeStore() *fakeStore {
	return &fakeStore{questions: map[agent.QuestionID]agent.QuestionRecord{}}
}

func (s *fakeStore) note(ctx context.Context, call string) {
	s.calls = append(s.calls, call)
	s.tenants = append(s.tenants, tenantOf(ctx))
}

func (s *fakeStore) Session(ctx context.Context, _ *gorm.DB, _ ids.SessionID) (agent.SessionRecord, error) {
	s.note(ctx, "Session")
	return agent.SessionRecord{}, errNotUsed
}

func (s *fakeStore) Run(ctx context.Context, _ *gorm.DB, _ ids.RunID) (agent.RunRecord, error) {
	s.note(ctx, "Run")
	return agent.RunRecord{}, errNotUsed
}

func (s *fakeStore) RecordQuestion(ctx context.Context, q port.QuestionInput) (agent.QuestionRecord, bool, error) {
	s.note(ctx, "RecordQuestion")
	if rec, ok := s.questions[q.ID]; ok {
		return rec, true, nil
	}
	s.recorded = append(s.recorded, q)
	rec := agent.QuestionRecord{ID: q.ID, Run: q.Run, Target: q.Target, TargetProject: q.TargetProject, Text: q.Text}
	s.questions[q.ID] = rec
	return rec, false, nil
}

// fakeLedger answers Item from items and records every call with the tenant
// of its context.
type fakeLedger struct {
	items   map[ids.ItemID]port.ItemInfo
	calls   []string
	tenants []tenant.ID
}

var _ port.Ledger = (*fakeLedger)(nil)

func (l *fakeLedger) note(ctx context.Context, call string) {
	l.calls = append(l.calls, call)
	l.tenants = append(l.tenants, tenantOf(ctx))
}

func (l *fakeLedger) Item(ctx context.Context, _ *gorm.DB, id ids.ItemID) (port.ItemInfo, error) {
	l.note(ctx, "Item")
	info, ok := l.items[id]
	if !ok {
		return port.ItemInfo{}, port.ErrUnknownItem
	}
	return info, nil
}

func (l *fakeLedger) RecordWorkItem(ctx context.Context, _ *gorm.DB, _ port.WorkItemReport) (bool, error) {
	l.note(ctx, "RecordWorkItem")
	return false, errNotUsed
}

func (l *fakeLedger) RecordDecision(ctx context.Context, _ *gorm.DB, _ port.DecisionInput) (ids.DecisionID, bool, error) {
	l.note(ctx, "RecordDecision")
	return "", false, errNotUsed
}

func (l *fakeLedger) DecisionRun(ctx context.Context, _ *gorm.DB, _ ids.DecisionID) (ids.RunID, error) {
	l.note(ctx, "DecisionRun")
	return "", errNotUsed
}

func (l *fakeLedger) CorrectDecision(ctx context.Context, _ *gorm.DB, _ port.DecisionCorrection) error {
	l.note(ctx, "CorrectDecision")
	return errNotUsed
}

// world is a tenant with two projects: projectA holds taskA and its unit
// unitA, projectB holds taskB and its unit unitB.
type world struct {
	projectA, projectB ids.ProjectID
	taskA, taskB       ids.ItemID
	unitA, unitB       ids.ItemID
}

func newWorld() world {
	return world{
		projectA: ids.New[ids.ProjectID](), projectB: ids.New[ids.ProjectID](),
		taskA: ids.New[ids.ItemID](), taskB: ids.New[ids.ItemID](),
		unitA: ids.New[ids.ItemID](), unitB: ids.New[ids.ItemID](),
	}
}

func (w world) ledger() *fakeLedger {
	return &fakeLedger{items: map[ids.ItemID]port.ItemInfo{
		w.taskA: {ID: w.taskA, Kind: port.ItemTask, Project: w.projectA, Task: w.taskA},
		w.taskB: {ID: w.taskB, Kind: port.ItemTask, Project: w.projectB, Task: w.taskB},
		w.unitA: {ID: w.unitA, Kind: port.ItemUnit, Project: w.projectA, Task: w.taskA, Unit: w.unitA},
		w.unitB: {ID: w.unitB, Kind: port.ItemUnit, Project: w.projectB, Task: w.taskB, Unit: w.unitB},
	}}
}

// caller returns a live caller of kind k in testTenant: an architect of
// taskA, an engineer of unitA, and for any other kind the project alone.
func (w world) caller(k agent.SessionKind) agent.Caller {
	owner := agent.Owner{Project: w.projectA}
	switch k {
	case agent.KindArchitect:
		owner.Item = w.taskA
	case agent.KindEngineer:
		owner.Item = w.unitA
	}
	return agent.Caller{
		Tenant: testTenant, Run: ids.New[ids.RunID](), Session: ids.New[ids.SessionID](),
		Kind: k, Owner: owner, Live: true,
	}
}

// rig is the tools built on fakes, by ID.
type rig struct {
	callers *fakeCallers
	store   *fakeStore
	ledger  *fakeLedger
	tools   map[string]Tool
}

func newRig(w world, c agent.Caller) *rig {
	r := &rig{callers: &fakeCallers{caller: c}, store: newFakeStore(), ledger: w.ledger(), tools: map[string]Tool{}}
	for _, tl := range Tools(Deps{Store: r.store, Ledger: r.ledger, Callers: r.callers}) {
		r.tools[tl.ID] = tl
	}
	return r
}

// portCalls returns every call the store and ledger fakes received.
func (r *rig) portCalls() []string {
	return append(append([]string(nil), r.store.calls...), r.ledger.calls...)
}

// post calls tl with body encoded as JSON, in testTenant.
func post(t *testing.T, tl Tool, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	gin.SetMode(gin.TestMode)
	d := tl.Operation.Descriptor()
	e := gin.New()
	e.Handle(d.Method, d.Path, tl.Handler)
	rec := httptest.NewRecorder()
	ctx := tenanttest.Enter(t, context.Background(), testTenant)
	req := httptest.NewRequest(d.Method, d.Path, bytes.NewReader(raw)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	e.ServeHTTP(rec, req)
	return rec
}

// problemOf decodes the problem document of a failed call.
func problemOf(t *testing.T, rec *httptest.ResponseRecorder) (typ, detail string) {
	t.Helper()
	var p struct {
		Type   string `json:"type"`
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("body %q is not a problem document: %v", rec.Body, err)
	}
	return p.Type, p.Detail
}

// decode decodes the answer of a successful call into out.
func decode(t *testing.T, rec *httptest.ResponseRecorder, out any) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200; body %s", rec.Code, rec.Body)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
		t.Fatalf("body %q: %v", rec.Body, err)
	}
}

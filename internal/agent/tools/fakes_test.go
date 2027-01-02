package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var allKinds = []agent.SessionKind{
	agent.KindArchitect, agent.KindEngineer, agent.KindReviewer,
	agent.KindTriager, agent.KindDispatcher, agent.KindAssistant,
}

const testTenant = tenant.ID("tenant-a")

// tenantOf returns the tenant ctx carries, empty when none.
func tenantOf(ctx context.Context) tenant.ID {
	t, _ := tenant.FromContext(ctx)
	return t
}

// inTransaction reports whether tx is a handle inside an open transaction.
func inTransaction(tx *gorm.DB) bool {
	if tx == nil {
		return false
	}
	_, ok := tx.Statement.ConnPool.(gorm.TxCommitter)
	return ok
}

type fakeCallers struct {
	caller agent.Caller
	err    error
}

func (f *fakeCallers) CallerOf(context.Context) (agent.Caller, error) {
	return f.caller, f.err
}

// fakeStore keeps sessions, runs and questions by ID and records every call
// with the tenant of its context and every tx it is given. It embeds a nil
// port.Store so that the assertion below checks its own methods against the
// port; any other method of the port panics.
type fakeStore struct {
	port.Store
	sessions  map[ids.SessionID]agent.SessionRecord
	runs      map[ids.RunID]agent.RunRecord
	questions map[agent.QuestionID]agent.QuestionRecord
	recorded  []port.QuestionInput
	calls     []string
	tenants   []tenant.ID
	txs       []*gorm.DB
}

var (
	_ port.Store = (*fakeStore)(nil)
	_ Store      = (*fakeStore)(nil)
)

func newFakeStore() *fakeStore {
	return &fakeStore{
		sessions:  map[ids.SessionID]agent.SessionRecord{},
		runs:      map[ids.RunID]agent.RunRecord{},
		questions: map[agent.QuestionID]agent.QuestionRecord{},
	}
}

func (s *fakeStore) note(ctx context.Context, call string) {
	s.calls = append(s.calls, call)
	s.tenants = append(s.tenants, tenantOf(ctx))
}

func (s *fakeStore) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	s.note(ctx, "Session")
	s.txs = append(s.txs, tx)
	rec, ok := s.sessions[id]
	if !ok {
		return agent.SessionRecord{}, agent.ErrUnknownSession
	}
	return rec, nil
}

func (s *fakeStore) Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (agent.RunRecord, error) {
	s.note(ctx, "Run")
	s.txs = append(s.txs, tx)
	rec, ok := s.runs[id]
	if !ok {
		return agent.RunRecord{}, agent.ErrUnknownRun
	}
	return rec, nil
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

// fakeLedger answers Item from items and Decision from decisionRecords, keeps
// what its writes record, and records every call with the tenant of its
// context and every tx it is given. A recorded decision is a duplicate when
// one with the same project, item and content was recorded by a run in
// SessionRuns; a work item report when one with the same item and event was
// recorded.
type fakeLedger struct {
	items           map[ids.ItemID]port.ItemInfo
	decisionRecords map[ids.DecisionID]port.DecisionRecord
	decisions       map[ids.DecisionID]port.DecisionInput
	recorded        []port.DecisionInput
	corrections     []port.DecisionCorrection
	reports         []port.WorkItemReport
	// write, when set, runs first in every write with its tx; an error it
	// returns is the write's.
	write   func(tx *gorm.DB) error
	calls   []string
	tenants []tenant.ID
	txs     []*gorm.DB
}

var _ port.Ledger = (*fakeLedger)(nil)

func (l *fakeLedger) note(ctx context.Context, tx *gorm.DB, call string) {
	l.calls = append(l.calls, call)
	l.tenants = append(l.tenants, tenantOf(ctx))
	l.txs = append(l.txs, tx)
}

func (l *fakeLedger) writeFirst(tx *gorm.DB) error {
	if l.write == nil {
		return nil
	}
	return l.write(tx)
}

func (l *fakeLedger) Item(ctx context.Context, tx *gorm.DB, id ids.ItemID) (port.ItemInfo, error) {
	l.note(ctx, tx, "Item")
	info, ok := l.items[id]
	if !ok {
		return port.ItemInfo{}, port.ErrUnknownItem
	}
	return info, nil
}

func (l *fakeLedger) RecordWorkItem(ctx context.Context, tx *gorm.DB, r port.WorkItemReport) (bool, error) {
	l.note(ctx, tx, "RecordWorkItem")
	if err := l.writeFirst(tx); err != nil {
		return false, err
	}
	for _, old := range l.reports {
		if old.Item == r.Item && old.Event == r.Event {
			return true, nil
		}
	}
	l.reports = append(l.reports, r)
	return false, nil
}

func (l *fakeLedger) RecordDecision(ctx context.Context, tx *gorm.DB, d port.DecisionInput) (ids.DecisionID, bool, error) {
	l.note(ctx, tx, "RecordDecision")
	if err := l.writeFirst(tx); err != nil {
		return "", false, err
	}
	for id, old := range l.decisions {
		same := old.Project == d.Project && old.Item == d.Item && reflect.DeepEqual(old.DecisionContent, d.DecisionContent)
		if same && slices.Contains(d.SessionRuns, l.decisionRecords[id].Run) {
			return id, true, nil
		}
	}
	id := ids.New[ids.DecisionID]()
	if l.decisions == nil {
		l.decisions = map[ids.DecisionID]port.DecisionInput{}
	}
	if l.decisionRecords == nil {
		l.decisionRecords = map[ids.DecisionID]port.DecisionRecord{}
	}
	l.decisions[id] = d
	l.decisionRecords[id] = port.DecisionRecord{Run: d.Run, RegisteredByTool: true}
	l.recorded = append(l.recorded, d)
	return id, false, nil
}

func (l *fakeLedger) Decision(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (port.DecisionRecord, error) {
	l.note(ctx, tx, "Decision")
	rec, ok := l.decisionRecords[id]
	if !ok {
		return port.DecisionRecord{}, port.ErrUnknownDecision
	}
	return rec, nil
}

func (l *fakeLedger) CorrectDecision(ctx context.Context, tx *gorm.DB, c port.DecisionCorrection) error {
	l.note(ctx, tx, "CorrectDecision")
	if err := l.writeFirst(tx); err != nil {
		return err
	}
	l.corrections = append(l.corrections, c)
	return nil
}

// world is a tenant with two projects: projectA holds taskA, its unit unitA
// and unitA's work item workA; projectB holds taskB, its unit unitB and
// unitB's work item workB.
type world struct {
	projectA, projectB ids.ProjectID
	taskA, taskB       ids.ItemID
	unitA, unitB       ids.ItemID
	workA, workB       ids.ItemID
}

func newWorld() world {
	return world{
		projectA: ids.New[ids.ProjectID](), projectB: ids.New[ids.ProjectID](),
		taskA: ids.New[ids.ItemID](), taskB: ids.New[ids.ItemID](),
		unitA: ids.New[ids.ItemID](), unitB: ids.New[ids.ItemID](),
		workA: ids.New[ids.ItemID](), workB: ids.New[ids.ItemID](),
	}
}

func (w world) ledger() *fakeLedger {
	return &fakeLedger{items: map[ids.ItemID]port.ItemInfo{
		w.taskA: {ID: w.taskA, Kind: port.ItemTask, Project: w.projectA, Task: w.taskA},
		w.taskB: {ID: w.taskB, Kind: port.ItemTask, Project: w.projectB, Task: w.taskB},
		w.unitA: {ID: w.unitA, Kind: port.ItemUnit, Project: w.projectA, Task: w.taskA, Unit: w.unitA},
		w.unitB: {ID: w.unitB, Kind: port.ItemUnit, Project: w.projectB, Task: w.taskB, Unit: w.unitB},
		w.workA: {ID: w.workA, Kind: port.ItemWorkItem, Project: w.projectA, Task: w.taskA, Unit: w.unitA},
		w.workB: {ID: w.workB, Kind: port.ItemWorkItem, Project: w.projectB, Task: w.taskB, Unit: w.unitB},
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

// rig is the tools built on fakes, by ID. The store holds the caller's
// session, whose runs are earlierRun and the caller's run, and the caller's
// run record.
type rig struct {
	callers    *fakeCallers
	store      *fakeStore
	ledger     *fakeLedger
	db         *gorm.DB
	earlierRun ids.RunID
	tools      map[string]Tool
}

// newRig builds the tools without a database.
func newRig(w world, c agent.Caller) *rig {
	return buildRig(w, c, nil)
}

// newDBRig builds the tools on an empty SQLite database of the test.
func newDBRig(t *testing.T, w world, c agent.Caller) *rig {
	t.Helper()
	return buildRig(w, c, dbtest.OpenWith(t, sqlitetest.Options{Log: t}).DB())
}

func buildRig(w world, c agent.Caller, handle *gorm.DB) *rig {
	r := &rig{
		callers: &fakeCallers{caller: c}, store: newFakeStore(), ledger: w.ledger(), db: handle,
		earlierRun: ids.New[ids.RunID](), tools: map[string]Tool{},
	}
	r.store.sessions[c.Session] = agent.SessionRecord{
		ID: c.Session, Kind: c.Kind, Owner: c.Owner, Runs: []ids.RunID{r.earlierRun, c.Run},
	}
	r.store.runs[c.Run] = agent.RunRecord{ID: c.Run, Session: c.Session, Kind: c.Kind, Owner: c.Owner}
	for _, tl := range Tools(Deps{DB: handle, Store: r.store, Ledger: r.ledger, Callers: r.callers}) {
		r.tools[tl.ID] = tl
	}
	return r
}

// portCalls returns every call the store and ledger fakes received.
func (r *rig) portCalls() []string {
	return append(append([]string(nil), r.store.calls...), r.ledger.calls...)
}

// requireOneTransaction fails the test unless the fakes received a tx and
// every tx they received since the rig was built, or since their txs were
// cleared, is inside a transaction and all belong to the same one.
func (r *rig) requireOneTransaction(t *testing.T) {
	t.Helper()
	txs := append(append([]*gorm.DB(nil), r.store.txs...), r.ledger.txs...)
	if len(txs) == 0 {
		t.Fatal("no port call received a tx")
	}
	for i, tx := range txs {
		if !inTransaction(tx) {
			t.Fatalf("tx %d of %d is not inside a transaction", i+1, len(txs))
		}
		if tx.Statement.ConnPool != txs[0].Statement.ConnPool {
			t.Fatalf("tx %d of %d belongs to another transaction", i+1, len(txs))
		}
	}
}

// post calls tl with body encoded as JSON, in testTenant, with the log
// records of the call written to the test's output.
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
	logged := log.WithLogger(context.Background(), slog.New(slog.NewTextHandler(t.Output(), nil)))
	ctx := tenanttest.Enter(t, logged, testTenant)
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

// errLedgerRefused is a ledger failure the tools do not map to a problem.
var errLedgerRefused = errors.New("fake: the ledger refused the write")

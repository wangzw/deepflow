package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vislake/speed/pkg/changelog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// markerTable is the table fakeStore.Persist writes one row into per call.
const markerTable = "CREATE TABLE pipeline_markers (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL)"

var (
	errLoad    = errors.New("load failed")
	errPersist = errors.New("persist failed")
	errApply   = errors.New("derivation apply failed")
	errCompare = errors.New("derivation compare failed")
	errChanged = errors.New("derivation changed items failed")
	errAppend  = errors.New("append failed")
	errProject = errors.New("projects port failed")
)

// countMarkers returns the marker rows tx sees.
func countMarkers(tb testing.TB, tx *gorm.DB) int64 {
	tb.Helper()
	var n int64
	if err := tx.Raw("SELECT COUNT(*) FROM pipeline_markers").Scan(&n).Error; err != nil {
		tb.Fatalf("counting markers: %v", err)
	}
	return n
}

// markerLabels returns the labels of the marker rows tx sees, in insertion
// order.
func markerLabels(tb testing.TB, tx *gorm.DB) []string {
	tb.Helper()
	var labels []string
	if err := tx.Raw("SELECT label FROM pipeline_markers ORDER BY id").Scan(&labels).Error; err != nil {
		tb.Fatalf("reading markers: %v", err)
	}
	return labels
}

type loadCall struct {
	tx    *gorm.DB
	scope model.Scope
	// markers is the number of marker rows tx held when Load ran.
	markers int64
}

// fakeStore returns a new Book from book on every Load and writes one marker
// row labelled with Writes.By.Reason per Persist, through the given handle. A
// set persistErr is returned after the marker row is written.
type fakeStore struct {
	mu         sync.Mutex
	book       func() *model.Book
	loadErr    error
	persistErr error
	loads      []loadCall
	persists   []model.Writes
}

func (s *fakeStore) Load(_ context.Context, tx *gorm.DB, scope model.Scope) (*model.Book, error) {
	var markers int64
	if err := tx.Raw("SELECT COUNT(*) FROM pipeline_markers").Scan(&markers).Error; err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loads = append(s.loads, loadCall{tx: tx, scope: scope, markers: markers})
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	if s.book != nil {
		return s.book(), nil
	}
	return &model.Book{}, nil
}

func (s *fakeStore) Persist(_ context.Context, tx *gorm.DB, w model.Writes) error {
	if err := tx.Exec("INSERT INTO pipeline_markers (label) VALUES (?)", w.By.Reason).Error; err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.persists = append(s.persists, w)
	return s.persistErr
}

func (s *fakeStore) loadCalls() []loadCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]loadCall(nil), s.loads...)
}

func (s *fakeStore) persistCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.persists)
}

// fakeDerivation answers from the test's script. Apply returns a new empty
// Book; Compare returns compare(w), or by default itemChange of every item in
// w.Items; ChangedItems returns changed. Each call is recorded.
type fakeDerivation struct {
	mu         sync.Mutex
	compare    func(w model.Writes) []ledger.Change
	changed    []ids.ItemID
	applyErr   error
	compareErr error
	changedErr error
	calls      []derivationCall
}

type derivationCall struct {
	method        string
	before, after *model.Book
	writes        model.Writes
}

func (d *fakeDerivation) record(c derivationCall) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, c)
}

func (d *fakeDerivation) Apply(before *model.Book, w model.Writes) (*model.Book, error) {
	after := &model.Book{}
	d.record(derivationCall{method: "Apply", before: before, after: after, writes: w})
	if d.applyErr != nil {
		return nil, d.applyErr
	}
	return after, nil
}

func (d *fakeDerivation) Compare(before, after *model.Book, w model.Writes) ([]ledger.Change, error) {
	d.record(derivationCall{method: "Compare", before: before, after: after, writes: w})
	if d.compareErr != nil {
		return nil, d.compareErr
	}
	if d.compare != nil {
		return d.compare(w), nil
	}
	var changes []ledger.Change
	for _, it := range w.Items {
		changes = append(changes, itemChange(it))
	}
	return changes, nil
}

func (d *fakeDerivation) ChangedItems(b *model.Book, w model.Writes) ([]ids.ItemID, error) {
	d.record(derivationCall{method: "ChangedItems", before: b, writes: w})
	if d.changedErr != nil {
		return nil, d.changedErr
	}
	return d.changed, nil
}

func (d *fakeDerivation) methods() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	names := make([]string, len(d.calls))
	for i, c := range d.calls {
		names[i] = c.method
	}
	return names
}

func (d *fakeDerivation) callsTo(method string) []derivationCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []derivationCall
	for _, c := range d.calls {
		if c.method == method {
			out = append(out, c)
		}
	}
	return out
}

// itemChange is the change these tests derive for a new item: its created
// event, under the item's project.
func itemChange(it ledger.ItemRecord) ledger.Change {
	return ledger.Change{
		Project: it.Project,
		Item:    it.ID,
		Kind:    ledger.ChangeEvent,
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindEvent, ID: "created-" + string(it.ID)}},
		Detail:  ledger.ChangeDetail{EventKind: ledger.EventCreated},
	}
}

// fakeMutation returns writes and err from Apply and records the Book and Env
// it received.
type fakeMutation struct {
	scope  model.Scope
	writes model.Writes
	err    error
	mu     sync.Mutex
	books  []*model.Book
	envs   []model.Env
}

func (m *fakeMutation) Scope() model.Scope { return m.scope }

func (m *fakeMutation) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.books = append(m.books, b)
	m.envs = append(m.envs, env)
	return m.writes, m.err
}

func (m *fakeMutation) applyCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.envs)
}

// counterIDs gives identifiers numbered from 1 with a prefix per kind.
type counterIDs struct{ n atomic.Int64 }

func (c *counterIDs) next(prefix string) string { return fmt.Sprintf("%s-%d", prefix, c.n.Add(1)) }

func (c *counterIDs) ItemID() ids.ItemID             { return ids.ItemID(c.next("item")) }
func (c *counterIDs) EventID() ids.EventID           { return ids.EventID(c.next("event")) }
func (c *counterIDs) HoldID() ids.HoldID             { return ids.HoldID(c.next("hold")) }
func (c *counterIDs) SubmissionID() ids.SubmissionID { return ids.SubmissionID(c.next("submission")) }
func (c *counterIDs) ApprovalID() ids.ApprovalID     { return ids.ApprovalID(c.next("approval")) }
func (c *counterIDs) DecisionID() ids.DecisionID     { return ids.DecisionID(c.next("decision")) }
func (c *counterIDs) PendingID() ids.PendingID       { return ids.PendingID(c.next("pending")) }

// fakeProjects reports the projects in registered and records each call.
type fakeProjects struct {
	mu         sync.Mutex
	registered map[ids.ProjectID]bool
	err        error
	calls      []projectCall
}

type projectCall struct {
	tx      *gorm.DB
	project ids.ProjectID
}

func (p *fakeProjects) Registered(_ context.Context, tx *gorm.DB, project ids.ProjectID) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, projectCall{tx: tx, project: project})
	if p.err != nil {
		return false, p.err
	}
	return p.registered[project], nil
}

func (p *fakeProjects) projectCalls() []projectCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]projectCall(nil), p.calls...)
}

// failingLog passes every call to Log except the failAt-th Append, counted
// from 1 over the log's life, which fails with errAppend; 0 fails none.
type failingLog struct {
	changelog.Log
	failAt  int64
	appends atomic.Int64
}

func (l *failingLog) Append(tx *gorm.DB, stream string, r changelog.Record) (int64, error) {
	if l.appends.Add(1) == l.failAt {
		return 0, errAppend
	}
	return l.Log.Append(tx, stream, r)
}

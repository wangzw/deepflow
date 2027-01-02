package dashboard

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ UnitsFlow      = (*unitsFlowFake)(nil)
	_ UnitsLedger    = (*unitsLedgerFake)(nil)
	_ UnitsReconcile = (*unitsReconcileFake)(nil)
	_ UnitsAgent     = (*unitsAgentFake)(nil)
)

// unitsFlowFake returns all its states whatever the query, so that the reader's
// own filtering is visible.
type unitsFlowFake struct {
	fakeLabelLog
	states  []UnitState
	queries []UnitsQuery
}

func (f *unitsFlowFake) Units(ctx context.Context, tx *gorm.DB, q UnitsQuery) ([]UnitState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, q)
	if err := f.begin(ctx, tx, []string{string(q.Project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.states), nil
}

// unitsLedgerFake returns the records of the units asked for.
type unitsLedgerFake struct {
	fakeLabelLog
	records []UnitRecord
}

func (f *unitsLedgerFake) Records(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]UnitRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, fakeLabelStrings(units)); err != nil {
		return nil, err
	}
	asked := fakeLabelAsked(units)
	out := []UnitRecord{}
	for _, r := range f.records {
		if asked[r.ID] {
			out = append(out, r)
		}
	}
	return out, nil
}

type unitsReconcileFake struct {
	fakeLabelLog
	waits []UnitWaitFacts
}

func (f *unitsReconcileFake) Waiting(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]UnitWaitFacts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.waits), nil
}

type unitsAgentFake struct {
	fakeLabelLog
	activity []UnitActivity
}

func (f *unitsAgentFake) Activity(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]UnitActivity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.activity), nil
}

// unitsPorts holds the fakes of every port of the units block. Tests fill the
// facts before the first read.
type unitsPorts struct {
	flow      *unitsFlowFake
	ledger    *unitsLedgerFake
	reconcile *unitsReconcileFake
	agent     *unitsAgentFake
	items     *fakeLabelItems
	sessions  *fakeLabelSessions
	markdown  *fakeMarkdown
}

func newUnitsPorts() *unitsPorts {
	return &unitsPorts{
		flow: &unitsFlowFake{}, ledger: &unitsLedgerFake{}, reconcile: &unitsReconcileFake{}, agent: &unitsAgentFake{},
		items:    &fakeLabelItems{},
		sessions: &fakeLabelSessions{labels: map[ids.SessionID]SessionLabel{}},
		markdown: &fakeMarkdown{},
	}
}

func (p *unitsPorts) options(db *gorm.DB, loc *time.Location) UnitsOptions {
	return UnitsOptions{
		DB: db, Location: loc, Markdown: p.markdown, Flow: p.flow, Ledger: p.ledger, Reconcile: p.reconcile,
		Agent: p.agent, Items: p.items, Sessions: p.sessions,
	}
}

func (p *unitsPorts) reader(t *testing.T, loc *time.Location) BlockReader {
	t.Helper()
	r, err := NewUnitsReader(p.options(sqlitetest.Open(t).DB(), loc))
	if err != nil {
		t.Fatalf("NewUnitsReader: %v", err)
	}
	return r
}

// reverse reverses every list of facts the fakes return, those inside a fact
// included, except Behind, whose order means something.
func (p *unitsPorts) reverse() {
	slices.Reverse(p.flow.states)
	slices.Reverse(p.ledger.records)
	for _, r := range p.ledger.records {
		slices.Reverse(r.Dependencies)
		slices.Reverse(r.Blocks)
		slices.Reverse(r.Holds)
	}
	slices.Reverse(p.reconcile.waits)
	for _, w := range p.reconcile.waits {
		slices.Reverse(w.Direct)
		slices.Reverse(w.Ends)
		slices.Reverse(w.Via)
	}
	slices.Reverse(p.agent.activity)
	for _, a := range p.agent.activity {
		slices.Reverse(a.Questions)
	}
	slices.Reverse(p.items.items)
}

// txs returns the tx of every call the fakes received.
func (p *unitsPorts) txs() []*gorm.DB {
	var out []*gorm.DB
	for _, f := range []*fakeLabelLog{&p.flow.fakeLabelLog, &p.ledger.fakeLabelLog, &p.reconcile.fakeLabelLog, &p.agent.fakeLabelLog} {
		for _, c := range f.calls() {
			out = append(out, c.Tx)
		}
	}
	return out
}

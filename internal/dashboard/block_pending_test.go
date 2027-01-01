package dashboard

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ PendingsPort = (*fakePendings)(nil)

// fakePendings is a PendingsPort returning its facts as they are, whatever
// project was asked for.
type fakePendings struct {
	fakeLabelLog
	facts []PendingFact
	holds []PendingHoldFact
}

func (f *fakePendings) OpenPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]PendingFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{"open", string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.facts), nil
}

func (f *fakePendings) HeldForPending(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]PendingHoldFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{"held", string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.holds), nil
}

func pendingForget(logs ...*fakeLabelLog) {
	for _, l := range logs {
		l.mu.Lock()
		l.log = nil
		l.mu.Unlock()
	}
}

var pendingT0 = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func pendingLabelPorts() *fakeLabelPorts {
	p := newFakeLabelPorts()
	p.items.items = []ItemLabel{
		{ID: "i1", Kind: ItemUnit, Project: "p1", Title: "Unit one"},
		{ID: "i2", Kind: ItemUnit, Project: "p1", Title: "Alpha unit"},
		{ID: "i3", Kind: ItemTask, Project: "p1", Title: "Unit one"},
	}
	p.projects.projects = []Project{{ID: "p1", Name: "Alpha"}}
	p.runs.sessions = map[ids.RunID]ids.SessionID{"r1": "s1"}
	p.sessions.labels = map[ids.SessionID]SessionLabel{"s1": {ID: "s1", Kind: SessionEngineer, Item: &ItemLabel{ID: "i1"}}}
	return p
}

func newPendingTestReader(t *testing.T, db *gorm.DB, port *fakePendings, lp *fakeLabelPorts, md Markdown) BlockReader {
	t.Helper()
	r, err := newPendingReader(db, port, lp.labeler(t), md)
	if err != nil {
		t.Fatalf("newPendingReader: %v", err)
	}
	return r
}

func readPending(t *testing.T, r BlockReader, req ReadRequest) []PendingItem {
	t.Helper()
	v, err := r.Read(inTenant(t), nil, req)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return v.(PendingBlock).Items
}

func TestPendingBlockTextsAndOrder(t *testing.T) {
	md := &fakeMarkdown{}
	port := &fakePendings{facts: []PendingFact{
		{ID: "pd3", Question: "Third?", Project: "p1", RaisedAt: pendingT0.Add(time.Hour)},
		{
			ID: "pd2", Question: "Second?", Background: "why *so*", Options: []string{"yes", "  ", "no"},
			Recommendation: "  ", Project: "p1", RaisedAt: pendingT0,
		},
		{ID: "pd1", Question: "First?", Recommendation: "take yes", Project: "p1", RaisedAt: pendingT0},
	}}
	db := sqlitetest.Open(t).DB()
	r := newPendingTestReader(t, db, port, pendingLabelPorts(), md)
	got := readPending(t, r, ReadRequest{})

	var order []ids.PendingID
	for _, p := range got {
		order = append(order, p.ID)
	}
	if !reflect.DeepEqual(order, []ids.PendingID{"pd1", "pd2", "pd3"}) {
		t.Errorf("order %v, want oldest first with the id as tie-break", order)
	}
	second := got[1]
	if second.QuestionHTML != "Second?" || second.BackgroundHTML != "<p>why *so*</p>" {
		t.Errorf("question %q background %q", second.QuestionHTML, second.BackgroundHTML)
	}
	if second.RecommendationHTML != "" {
		t.Errorf("blank recommendation = %q, want empty", second.RecommendationHTML)
	}
	wantOpts := []PendingOption{{HTML: "yes"}, {HTML: ""}, {HTML: "no"}}
	if !reflect.DeepEqual(second.Options, wantOpts) {
		t.Errorf("options %v, want %v", second.Options, wantOpts)
	}
	if got[0].RecommendationHTML != "<p>take yes</p>" {
		t.Errorf("recommendation %q, want a block", got[0].RecommendationHTML)
	}
	if !slices.Equal(md.blocks, []string{"why *so*", "take yes"}) && !slices.Equal(md.blocks, []string{"take yes", "why *so*"}) {
		t.Errorf("Block rendered %q, want only the background and the recommendation", md.blocks)
	}
	wantInline := []string{"First?", "Second?", "yes", "no", "Third?"}
	slices.Sort(wantInline)
	gotInline := slices.Sorted(slices.Values(md.inline))
	if !slices.Equal(gotInline, wantInline) {
		t.Errorf("Inline rendered %q, want the questions and non-blank options %q", gotInline, wantInline)
	}

	port.facts = nil
	if got := readPending(t, r, ReadRequest{}); got == nil || len(got) != 0 {
		t.Errorf("no pending items gives %#v, want an empty list", got)
	}
	boom := errors.New("boom")
	port.fail = boom
	if _, err := r.Read(inTenant(t), nil, ReadRequest{}); !errors.Is(err, boom) || !strings.Contains(err.Error(), "pending") {
		t.Errorf("failed port: error %v, want one wrapping boom and naming the block", err)
	}

	checkReaderContract(t, BlockPending, ReadRequest{Project: "p1"},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			p := &fakePendings{
				facts: []PendingFact{
					{ID: "pd2", Question: "Second?", Raiser: "r1", Item: "i1", Project: "p1", RaisedAt: pendingT0},
					{ID: "pd1", Question: "First?", Project: "p1", Item: "i2", RaisedAt: pendingT0},
					{ID: "pd3", Question: "Third?", Project: "p1", RaisedAt: pendingT0.Add(time.Hour).In(time.FixedZone("x", 3600))},
				},
				holds: []PendingHoldFact{{Pending: "pd1", Item: "i3"}, {Pending: "pd1", Item: "i1"}},
			}
			lp := pendingLabelPorts()
			if reversed {
				slices.Reverse(p.facts)
				slices.Reverse(p.holds)
				lp.reverse()
			}
			return newPendingTestReader(t, db, p, lp, &fakeMarkdown{}), func() []*gorm.DB {
				// Each call hands out the txs seen since the last one, so
				// the checker's count-based slicing sees only new calls.
				txs := lp.txs()
				for _, c := range p.calls() {
					txs = append(txs, c.Tx)
				}
				pendingForget(&lp.items.fakeLabelLog, &lp.pendings.fakeLabelLog, &lp.sessions.fakeLabelLog,
					&lp.runs.fakeLabelLog, &lp.actions.fakeLabelLog, &lp.train.fakeLabelLog,
					&lp.projects.fakeLabelLog, &p.fakeLabelLog)
				return txs
			}
		})
}

func TestPendingBlockBlocksWhat(t *testing.T) {
	port := &fakePendings{
		facts: []PendingFact{
			{ID: "pd1", Question: "a", Item: "i1", Project: "p1", RaisedAt: pendingT0},
			{ID: "pd2", Question: "b", Project: "p1", RaisedAt: pendingT0.Add(time.Minute)},
			{ID: "pd3", Question: "c", Item: "i9", Project: "p1", RaisedAt: pendingT0.Add(2 * time.Minute)},
		},
		holds: []PendingHoldFact{
			{Pending: "pd1", Item: "i3"},
			{Pending: "pd1", Item: "i1"},
			{Pending: "pd1", Item: "i2"},
			{Pending: "pd1", Item: "i3"},
			{Pending: "pd1", Item: "i8"},
			{Pending: "pd7", Item: "i2"},
		},
	}
	lp := pendingLabelPorts()
	r := newPendingTestReader(t, sqlitetest.Open(t).DB(), port, lp, &fakeMarkdown{})
	got := readPending(t, r, ReadRequest{Project: "p1"})

	wantFirst := []ItemLabel{
		{ID: "i2", Kind: ItemUnit, Project: "p1", Title: "Alpha unit"},
		{ID: "i1", Kind: ItemUnit, Project: "p1", Title: "Unit one"},
		{ID: "i3", Kind: ItemTask, Project: "p1", Title: "Unit one"},
	}
	if !reflect.DeepEqual(got[0].Blocks, wantFirst) {
		t.Errorf("blocks of pd1 = %+v, want %+v", got[0].Blocks, wantFirst)
	}
	if b := got[1].Blocks; b == nil || len(b) != 0 {
		t.Errorf("blocks with no subject and no hold = %#v, want an empty list", b)
	}
	if b := got[2].Blocks; b == nil || len(b) != 0 {
		t.Errorf("blocks of an unknown item = %#v, want an empty list", b)
	}
	for _, c := range port.calls() {
		if c.Args[0][1] != "p1" {
			t.Errorf("port call %+v did not get the project", c)
		}
	}
	if n := len(lp.items.calls()); n != 1 {
		t.Errorf("item lookup called %d times, want once", n)
	}
}

func TestPendingBlockTargetAndRaiser(t *testing.T) {
	port := &fakePendings{facts: []PendingFact{
		{ID: "pd1", Question: "q", Item: "i1", Raiser: "r1", Project: "p1", RaisedAt: pendingT0},
		{ID: "pd2", Question: "q", TargetBranch: "release/1", Credential: "ci", Project: "p1", RaisedAt: pendingT0.Add(time.Minute)},
		{ID: "pd3", Question: "q", Credential: "deploy-key", Project: "p1", Raiser: "r9", RaisedAt: pendingT0.Add(2 * time.Minute)},
		{ID: "pd4", Question: "q", Project: "p1", RaisedAt: pendingT0.Add(3 * time.Minute)},
		{ID: "pd5", Question: "q", Report: "rp1", Project: "p1", RaisedAt: pendingT0.Add(4 * time.Minute)},
	}}
	r := newPendingTestReader(t, sqlitetest.Open(t).DB(), port, pendingLabelPorts(), &fakeMarkdown{})
	got := readPending(t, r, ReadRequest{})

	unit := ItemLabel{ID: "i1", Kind: ItemUnit, Project: "p1", Title: "Unit one"}
	wantTargets := []ObjectLabel{
		{Kind: ObjectItem, ID: "i1", Project: "p1", Item: &unit, Title: "Unit one"},
		{Kind: ObjectProject, ID: "p1", Project: "p1", Title: "release/1"},
		{Kind: ObjectProject, ID: "p1", Project: "p1", Title: "deploy-key"},
		{Kind: ObjectProject, ID: "p1", Project: "p1", Title: "Alpha"},
		{Kind: ObjectProject, ID: "p1", Project: "p1", Title: "Alpha"},
	}
	for i, want := range wantTargets {
		if !reflect.DeepEqual(got[i].Target, want) {
			t.Errorf("target of %s = %+v, want %+v", got[i].ID, got[i].Target, want)
		}
	}

	wantSession := &SessionLabel{ID: "s1", Kind: SessionEngineer, Item: &unit}
	if got[0].RaisedBy.Engine || !reflect.DeepEqual(got[0].RaisedBy.Session, wantSession) {
		t.Errorf("raiser of pd1 = %+v, want session s1 with its item", got[0].RaisedBy)
	}
	if got[1].RaisedBy.Session != nil || !got[1].RaisedBy.Engine {
		t.Errorf("raiser of pd2 = %+v, want the engine", got[1].RaisedBy)
	}
	if got[2].RaisedBy.Engine || got[2].RaisedBy.Session != nil {
		t.Errorf("raiser of pd3 = %+v, want a session agent no longer knows: not the engine, no session", got[2].RaisedBy)
	}
}

func TestPendingReaderRequiresParts(t *testing.T) {
	_, err := newPendingReader(nil, nil, nil, nil)
	if err == nil {
		t.Fatal("newPendingReader with no parts succeeded")
	}
	for _, want := range []string{"nil db", "nil pendings", "nil labeler", "nil markdown"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	lp := newFakeLabelPorts()
	if _, err := newPendingReader(sqlitetest.Open(t).DB(), &fakePendings{}, lp.labeler(t), &fakeMarkdown{}); err != nil {
		t.Errorf("newPendingReader with parts: %v", err)
	}
}

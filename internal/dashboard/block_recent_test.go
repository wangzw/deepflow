package dashboard

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ RecentLedgerPort    = (*fakeRecentLedger)(nil)
	_ RecentFlowPort      = (*fakeRecentFlow)(nil)
	_ RecentAnomaliesPort = (*fakeRecentAnomalies)(nil)
)

type fakeRecentLedger struct {
	fakeLabelLog
	facts []LedgerEventFact
}

func (f *fakeRecentLedger) RecentLedger(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]LedgerEventFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project), strconv.Itoa(limit)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.facts), nil
}

type fakeRecentFlow struct {
	fakeLabelLog
	facts []FlowEventFact
}

func (f *fakeRecentFlow) RecentFlow(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]FlowEventFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project), strconv.Itoa(limit)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.facts), nil
}

type fakeRecentAnomalies struct {
	fakeLabelLog
	facts []AnomalyEventFact
}

func (f *fakeRecentAnomalies) RecentAnomalies(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]AnomalyEventFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project), strconv.Itoa(limit)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.facts), nil
}

type recentFakes struct {
	ledger    *fakeRecentLedger
	flow      *fakeRecentFlow
	anomalies *fakeRecentAnomalies
}

func (r recentFakes) sources() RecentSources {
	return RecentSources{Ledger: r.ledger, Flow: r.flow, Anomalies: r.anomalies}
}

func (r recentFakes) reverse() {
	slices.Reverse(r.ledger.facts)
	slices.Reverse(r.flow.facts)
	slices.Reverse(r.anomalies.facts)
}

var recentT0 = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func recentLabelPorts() *fakeLabelPorts {
	p := newFakeLabelPorts()
	p.items.items = []ItemLabel{{ID: "i1", Kind: ItemUnit, Project: "p1", Title: "Unit one"}}
	p.pendings.questions = []PendingQuestion{{ID: "pd1", Item: "i1", Question: "Which  branch?\n"}}
	return p
}

func newRecentTestReader(t *testing.T, db *gorm.DB, f recentFakes, lp *fakeLabelPorts, md Markdown) BlockReader {
	t.Helper()
	r, err := newRecentReader(db, f.sources(), lp.labeler(t), md)
	if err != nil {
		t.Fatalf("newRecentReader: %v", err)
	}
	return r
}

func newRecentFakes() recentFakes {
	return recentFakes{&fakeRecentLedger{}, &fakeRecentFlow{}, &fakeRecentAnomalies{}}
}

func readRecent(t *testing.T, r BlockReader, req ReadRequest) []RecentEvent {
	t.Helper()
	v, err := r.Read(inTenant(t), nil, req)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return v.(RecentBlock).Events
}

func TestRecentBlockMergesNewestFirst(t *testing.T) {
	build := func(reversed bool) (recentFakes, *fakeLabelPorts) {
		f := newRecentFakes()
		for i := range 7 {
			at := recentT0.Add(time.Duration(i) * time.Hour)
			f.ledger.facts = append(f.ledger.facts, LedgerEventFact{ID: fmt.Sprint("e", i), Kind: RecentUnitLanded, At: at, Project: "p1", Item: "i1"})
			f.flow.facts = append(f.flow.facts, FlowEventFact{ID: fmt.Sprint("e", i), Kind: RecentControlNotApplied, At: at.Add(time.Minute), Project: "p1", Outcome: "pause"})
			f.anomalies.facts = append(f.anomalies.facts, AnomalyEventFact{ID: fmt.Sprint("e", i), Kind: RecentAnomalyAppeared, At: at.Add(2 * time.Minute), Project: "p1", Key: "stall:x"})
		}
		// A tie with the newest ledger event: the larger prefixed id is first.
		f.flow.facts = append(f.flow.facts, FlowEventFact{ID: "tie", Kind: RecentControlNotApplied, At: recentT0.Add(6 * time.Hour), Project: "p1"})
		lp := recentLabelPorts()
		if reversed {
			f.reverse()
			lp.reverse()
		}
		return f, lp
	}
	f, lp := build(false)
	r := newRecentTestReader(t, sqlitetest.Open(t).DB(), f, lp, &fakeMarkdown{})
	got := readRecent(t, r, ReadRequest{Project: "p1"})
	if len(got) != 12 {
		t.Fatalf("got %d events, want 12", len(got))
	}
	var gotIDs []string
	for _, e := range got {
		gotIDs = append(gotIDs, e.ID)
	}
	want := []string{
		"reconcile:e6", "flow:e6", "ledger:e6", "flow:tie",
		"reconcile:e5", "flow:e5", "ledger:e5",
		"reconcile:e4", "flow:e4", "ledger:e4",
		"reconcile:e3", "flow:e3",
	}
	if !slices.Equal(gotIDs, want) {
		t.Errorf("ids %v, want %v", gotIDs, want)
	}
	for _, c := range append(append(f.ledger.calls(), f.flow.calls()...), f.anomalies.calls()...) {
		if !reflect.DeepEqual(c.Args, [][]string{{"p1", "12"}}) {
			t.Errorf("port call %+v, want project p1 and limit 12", c)
		}
	}
	if n := len(lp.items.calls()); n != 1 {
		t.Errorf("item lookup called %d times, want one Resolve", n)
	}

	checkReaderContract(t, BlockRecent, ReadRequest{Project: "p1"},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			f, lp := build(reversed)
			return newRecentTestReader(t, db, f, lp, &fakeMarkdown{}), func() []*gorm.DB {
				txs := lp.txs()
				for _, l := range []*fakeLabelLog{&f.ledger.fakeLabelLog, &f.flow.fakeLabelLog, &f.anomalies.fakeLabelLog} {
					for _, c := range l.calls() {
						txs = append(txs, c.Tx)
					}
				}
				pendingForget(&lp.items.fakeLabelLog, &lp.pendings.fakeLabelLog, &lp.sessions.fakeLabelLog,
					&lp.runs.fakeLabelLog, &lp.actions.fakeLabelLog, &lp.train.fakeLabelLog,
					&lp.projects.fakeLabelLog, &f.ledger.fakeLabelLog, &f.flow.fakeLabelLog, &f.anomalies.fakeLabelLog)
				return txs
			}
		})
}

func TestRecentBlockKindsAndOutcomes(t *testing.T) {
	f := newRecentFakes()
	demand := &DemandLabel{Kind: DemandRequirement, ID: "d1", Project: "p1", Title: "Req"}
	at := func(i int) time.Time { return recentT0.Add(time.Duration(i) * time.Minute) }
	f.ledger.facts = []LedgerEventFact{
		{ID: "1", Kind: RecentUnitLanded, At: at(1), Project: "p1", Item: "i1", Outcome: "ignored"},
		{ID: "2", Kind: RecentUnitEnded, At: at(2), Project: "p1", Item: "i1", Outcome: "completed"},
		{ID: "3", Kind: RecentPendingRaised, At: at(3), Project: "p1", Pending: "pd1", Outcome: "ignored"},
		{ID: "4", Kind: RecentPendingAnswered, At: at(4), Project: "p1", Pending: "pd1"},
	}
	f.flow.facts = []FlowEventFact{
		{ID: "5", Kind: RecentDemandDone, At: at(5), Project: "p1", Demand: demand, Outcome: "done"},
		{ID: "6", Kind: RecentReportConcluded, At: at(6), Project: "p1", Demand: demand, Outcome: "accepted"},
		{ID: "7", Kind: RecentControlNotApplied, At: at(7), Project: "p1", Demand: demand, Outcome: "pause"},
	}
	f.anomalies.facts = []AnomalyEventFact{
		{ID: "8", Kind: RecentAnomalyAppeared, At: at(8), Project: "p1", Key: "platform-token:gh", First: &ObjectRef{Kind: ObjectItem, ID: "i1", Project: "p1"}},
		{ID: "9", Kind: RecentAnomalyCleared, At: at(9), Project: "p1", Key: "stall"},
	}
	r := newRecentTestReader(t, sqlitetest.Open(t).DB(), f, recentLabelPorts(), &fakeMarkdown{})
	got := readRecent(t, r, ReadRequest{})
	if len(got) != 9 {
		t.Fatalf("got %d events, want 9", len(got))
	}
	byID := map[string]RecentEvent{}
	for _, e := range got {
		byID[e.ID] = e
	}
	unit := &ItemLabel{ID: "i1", Kind: ItemUnit, Project: "p1", Title: "Unit one"}
	itemObj := &ObjectLabel{Kind: ObjectItem, ID: "i1", Project: "p1", Item: unit, Title: "Unit one"}
	pendObj := &ObjectLabel{Kind: ObjectPending, ID: "pd1", Project: "p1", Item: unit, Title: "Which branch?"}
	cases := []struct {
		id      string
		subject *ObjectLabel
		demand  *DemandLabel
		outcome string
	}{
		{"ledger:1", itemObj, nil, ""},
		{"ledger:2", itemObj, nil, "completed"},
		{"ledger:3", pendObj, nil, ""},
		{"ledger:4", pendObj, nil, ""},
		{"flow:5", nil, demand, "done"},
		{"flow:6", nil, demand, "accepted"},
		{"flow:7", nil, nil, "pause"},
		{"reconcile:8", itemObj, nil, "platform-token"},
		{"reconcile:9", nil, nil, "stall"},
	}
	for _, c := range cases {
		e := byID[c.id]
		if !reflect.DeepEqual(e.Subject, c.subject) || !reflect.DeepEqual(e.Demand, c.demand) || e.Outcome != c.outcome {
			t.Errorf("%s = subject %+v demand %+v outcome %q, want %+v %+v %q", c.id, e.Subject, e.Demand, e.Outcome, c.subject, c.demand, c.outcome)
		}
	}

	f.flow.facts = append(f.flow.facts, FlowEventFact{ID: "x", Kind: "bogus", At: at(10)})
	_, err := r.Read(inTenant(t), nil, ReadRequest{})
	if err == nil || strings.Contains(err.Error(), "bogus") || !strings.Contains(err.Error(), "recent") {
		t.Errorf("unknown kind: error %v, want one naming the block and not the kind", err)
	}
}

func TestRecentBlockDetailText(t *testing.T) {
	md := &fakeMarkdown{}
	f := newRecentFakes()
	long := strings.Repeat("a", 400)
	f.ledger.facts = []LedgerEventFact{
		{ID: "1", Kind: RecentPendingAnswered, At: recentT0, Pending: "pd1", Detail: "use  *main*\n"},
		{ID: "2", Kind: RecentUnitEnded, At: recentT0.Add(time.Minute), Item: "i1", Outcome: "cancelled", Detail: "   "},
	}
	f.flow.facts = []FlowEventFact{{ID: "3", Kind: RecentControlNotApplied, At: recentT0.Add(2 * time.Minute), Outcome: "pause", Detail: long}}
	f.anomalies.facts = []AnomalyEventFact{{ID: "4", Kind: RecentAnomalyCleared, At: recentT0.Add(3 * time.Minute), Key: "stall"}}
	r := newRecentTestReader(t, sqlitetest.Open(t).DB(), f, recentLabelPorts(), md)
	got := readRecent(t, r, ReadRequest{})

	byID := map[string]RecentEvent{}
	for _, e := range got {
		byID[e.ID] = e
	}
	if h := byID["ledger:1"].DetailHTML; h != "use *main*" {
		t.Errorf("answer detail = %q, want it flattened and rendered inline", h)
	}
	if h := byID["ledger:2"].DetailHTML; h != "" {
		t.Errorf("blank detail = %q, want empty", h)
	}
	if h := byID["reconcile:4"].DetailHTML; h != "" {
		t.Errorf("anomaly event detail = %q, want empty", h)
	}
	cut := string(byID["flow:3"].DetailHTML)
	if n := len([]rune(cut)); n != 300 || !strings.HasSuffix(cut, "…") {
		t.Errorf("long detail has %d characters, want 300 ending in an ellipsis", n)
	}
	if len(md.inline) != 2 {
		t.Errorf("Inline called for %q, want the two non-blank details only", md.inline)
	}
	if len(md.blocks) != 0 {
		t.Errorf("Block called for %q, want never", md.blocks)
	}
}

func TestRecentReaderRequiresParts(t *testing.T) {
	_, err := newRecentReader(nil, RecentSources{}, nil, nil)
	if err == nil {
		t.Fatal("newRecentReader with no parts succeeded")
	}
	for _, want := range []string{"nil db", "nil ledger", "nil flow", "nil anomalies", "nil labeler", "nil markdown"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	f := newRecentFakes()
	if _, err := newRecentReader(sqlitetest.Open(t).DB(), f.sources(), newFakeLabelPorts().labeler(t), &fakeMarkdown{}); err != nil {
		t.Errorf("newRecentReader with parts: %v", err)
	}
}

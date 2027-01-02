package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ TrainTrain = (*trainTrainFake)(nil)
	_ TrainFlow  = (*trainFlowFake)(nil)
)

// trainTrainFake returns all its views whatever the project, so that the
// reader's own filtering is visible.
type trainTrainFake struct {
	fakeLabelLog
	views []TrainProjectFact
}

func (f *trainTrainFake) Views(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]TrainProjectFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.views), nil
}

type trainFlowFake struct {
	fakeLabelLog
	holds []TrainHoldsFact
}

func (f *trainFlowFake) Blockers(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]TrainHoldsFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.holds), nil
}

type trainPorts struct {
	train    *trainTrainFake
	flow     *trainFlowFake
	items    *fakeLabelItems
	sessions *fakeLabelSessions
	markdown *fakeMarkdown
}

func newTrainPorts() *trainPorts {
	p := &trainPorts{
		train: &trainTrainFake{}, flow: &trainFlowFake{}, items: &fakeLabelItems{},
		sessions: &fakeLabelSessions{labels: map[ids.SessionID]SessionLabel{}}, markdown: &fakeMarkdown{},
	}
	for _, id := range []string{"3", "7", "11", "12", "13"} {
		p.items.items = append(p.items.items, unitsUnitLabel(id))
	}
	return p
}

func (p *trainPorts) options(db *gorm.DB) TrainOptions {
	return TrainOptions{DB: db, Markdown: p.markdown, Train: p.train, Flow: p.flow, Items: p.items, Sessions: p.sessions}
}

func (p *trainPorts) reader(t *testing.T) BlockReader {
	t.Helper()
	r, err := NewTrainReader(p.options(sqlitetest.Open(t).DB()))
	if err != nil {
		t.Fatalf("NewTrainReader: %v", err)
	}
	return r
}

func (p *trainPorts) read(t *testing.T, project ids.ProjectID) TrainBlock {
	t.Helper()
	v, err := p.reader(t).Read(inTenant(t), nil, ReadRequest{Project: project, Now: unitsNow})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	b, ok := v.(TrainBlock)
	if !ok {
		t.Fatalf("Read returned %T, want TrainBlock", v)
	}
	return b
}

// trainOne puts one project with one branch of the given state on the train.
func trainOne(p *trainPorts, paused, broken bool) {
	b := TrainBranchFact{Target: "main", Broken: broken, BrokenSince: new(unitsDay(5, 0))}
	v := TrainProjectFact{Project: "p1", Paused: paused, Branches: []TrainBranchFact{b}}
	if paused {
		v.PausedSince = new(unitsDay(2, 0))
	}
	p.train.views = []TrainProjectFact{v}
}

// trainScenario fills the fakes so that every member of the train block has a
// value: project p1 is paused with a broken branch "main" and a branch
// "release", project p2 has a normal branch.
func trainScenario(p *trainPorts) {
	waitEntry := &WorkWaitFact{
		Kind: WaitTrainEntry, Since: new(unitsDay(5, 2)),
		Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectTrainEntry, ID: "e9", Project: "p1"}, Item: "12"},
	}
	main := TrainBranchFact{
		Target: "main", Broken: true, BrokenSince: new(unitsDay(5, 0)),
		LastLanded: &TrainLandingFact{Unit: "3", At: unitsDay(4, 0)},
		Segments: []TrainItemFact{
			{Unit: "12", State: TrainChecking, Since: unitsDay(5, 1), CheckRequest: unitsRef("cr12"), Urgent: true, Waiting: &WorkWaitFact{Kind: WaitCheckCapacity}},
			{Unit: "13", State: TrainAwaitingCheck, Since: unitsDay(5, 2), Waiting: waitEntry},
		},
		Queue: []TrainItemFact{
			{Unit: "14", State: TrainQueued, Behind: "13", Since: unitsDay(5, 3)},
			{Unit: "11", State: TrainQueued, Since: unitsDay(5, 4), Waiting: &WorkWaitFact{Kind: WaitTargetBroken}},
		},
		Blockers: []TrainBlockerFact{
			{Unit: "12", Since: unitsDay(5, 1), Segments: 1, Entries: 2},
			{Unit: "7", Since: unitsDay(4, 5)},
		},
	}
	p.train.views = []TrainProjectFact{
		{Project: "p2", Branches: []TrainBranchFact{{Target: "main"}}},
		{Project: "p1", Paused: true, PausedSince: new(unitsDay(2, 0)), Branches: []TrainBranchFact{{Target: "release"}, main}},
	}
	p.flow.holds = []TrainHoldsFact{{Unit: "12", Holds: []WorkHoldFact{
		{Kind: HoldArchitect, Reason: "later *r*", Since: unitsDay(5, 3), ByUser: true},
		{Kind: HoldConflict, Reason: "first", Since: unitsDay(5, 1)},
	}}}
}

// reverse reverses every list the fakes return whose order the block does not
// keep: the items of a branch stay.
func (p *trainPorts) reverse() {
	slices.Reverse(p.train.views)
	for _, v := range p.train.views {
		slices.Reverse(v.Branches)
		for _, b := range v.Branches {
			slices.Reverse(b.Blockers)
		}
	}
	slices.Reverse(p.flow.holds)
	for _, h := range p.flow.holds {
		slices.Reverse(h.Holds)
	}
	slices.Reverse(p.items.items)
}

// TestTrainBlockHeldUnit checks the walkthrough of design-dashboard "走查": a
// held unit at the head of the train with segments behind it.
func TestTrainBlockHeldUnit(t *testing.T) {
	setup := func(bl TrainBlockerFact, holds ...WorkHoldFact) *trainPorts {
		p := newTrainPorts()
		trainOne(p, false, false)
		p.train.views[0].Branches[0].Blockers = []TrainBlockerFact{bl}
		if holds != nil {
			p.flow.holds = []TrainHoldsFact{{Unit: bl.Unit, Holds: holds}}
		}
		return p
	}
	hold := WorkHoldFact{Kind: HoldArchitect, Reason: "wait <b>", Since: unitsDay(5, 2)}

	t.Run("two segments behind", func(t *testing.T) {
		p := setup(TrainBlockerFact{Unit: "12", Since: unitsDay(5, 1), Segments: 2}, hold)
		got := p.read(t, "").Projects[0].Branches[0].Blockers
		want := []TrainBlocker{{
			Unit: unitsUnitLabel("12"), Since: unitsDay(5, 1), SegmentsWaiting: 2,
			Holds: []Hold{{Kind: HoldArchitect, ReasonHTML: "wait &lt;b&gt;", Since: unitsDay(5, 2)}},
		}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("blockers = %+v\nwant %+v", got, want)
		}
		if !slices.Equal(p.markdown.inline, []string{"wait <b>"}) || len(p.markdown.blocks) != 0 {
			t.Errorf("renderer got inline %q and block %q, want one inline text", p.markdown.inline, p.markdown.blocks)
		}
	})

	t.Run("segments and entries are summed", func(t *testing.T) {
		for _, c := range []struct{ segments, entries, want int }{{1, 2, 3}, {0, 2, 2}, {0, 0, 0}} {
			p := setup(TrainBlockerFact{Unit: "12", Since: unitsDay(5, 1), Segments: c.segments, Entries: c.entries}, hold)
			if got := p.read(t, "").Projects[0].Branches[0].Blockers[0].SegmentsWaiting; got != c.want {
				t.Errorf("segments %d and entries %d: waiting = %d, want %d", c.segments, c.entries, got, c.want)
			}
		}
	})

	t.Run("no holds from flow", func(t *testing.T) {
		p := setup(TrainBlockerFact{Unit: "12", Since: unitsDay(5, 1), Segments: 2})
		got := p.read(t, "").Projects[0].Branches[0].Blockers
		if len(got) != 1 || got[0].Holds == nil || len(got[0].Holds) != 0 || got[0].SegmentsWaiting != 2 {
			t.Errorf("blockers = %+v, want the blocker kept with an empty list of holds", got)
		}
	})
}

// TestTrainBranchState checks that a broken branch wins over a paused project.
func TestTrainBranchState(t *testing.T) {
	for _, c := range []struct {
		name           string
		paused, broken bool
		want           BranchState
	}{
		{"broken and paused", true, true, BranchBroken},
		{"broken", false, true, BranchBroken},
		{"paused", true, false, BranchPaused},
		{"normal", false, false, BranchNormal},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newTrainPorts()
			trainOne(p, c.paused, c.broken)
			proj := p.read(t, "").Projects[0]
			b := proj.Branches[0]
			if b.State != c.want {
				t.Errorf("state = %s, want %s", b.State, c.want)
			}
			if c.broken != (b.BrokenSince != nil) || (c.broken && !b.BrokenSince.Equal(unitsDay(5, 0))) {
				t.Errorf("broken_since = %v for broken %v", b.BrokenSince, c.broken)
			}
			if proj.Paused != c.paused || c.paused != (proj.PausedSince != nil) {
				t.Errorf("project paused %v since %v, want paused %v", proj.Paused, proj.PausedSince, c.paused)
			}
		})
	}
}

// TestTrainReaderJoinsSources checks the join of the two sources, the order of
// the block, the labels, the transactions and the failures.
func TestTrainReaderJoinsSources(t *testing.T) {
	p := newTrainPorts()
	trainScenario(p)
	r := p.reader(t)
	read := func(project ids.ProjectID) TrainBlock {
		v, err := r.Read(inTenant(t), nil, ReadRequest{Project: project, Now: unitsNow})
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		return v.(TrainBlock)
	}
	got := read("")
	checkShape(t, "train", got)

	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var decoded TrainBlock
	if err = strictDecode(raw, &decoded); err != nil {
		t.Fatalf("the block does not decode strictly: %v", err)
	}

	if len(got.Projects) != 2 || got.Projects[0].Project != "p1" || got.Projects[1].Project != "p2" {
		t.Fatalf("projects = %+v, want p1 and p2", got.Projects)
	}
	p1 := got.Projects[0]
	if len(p1.Branches) != 2 || p1.Branches[0].Target != "main" || p1.Branches[1].Target != "release" {
		t.Fatalf("branches = %+v, want main and release", p1.Branches)
	}
	main := p1.Branches[0]
	if main.State != BranchBroken || p1.Branches[1].State != BranchPaused || got.Projects[1].Branches[0].State != BranchNormal {
		t.Errorf("states = %s, %s, %s", main.State, p1.Branches[1].State, got.Projects[1].Branches[0].State)
	}

	wantLanded := &Landing{Unit: unitsUnitLabel("3"), At: unitsDay(4, 0)}
	if !reflect.DeepEqual(main.LastLanded, wantLanded) || p1.Branches[1].LastLanded != nil {
		t.Errorf("last landed = %+v and %+v", main.LastLanded, p1.Branches[1].LastLanded)
	}
	order := func(items []TrainItem) []ids.ItemID {
		out := []ids.ItemID{}
		for _, it := range items {
			out = append(out, it.Unit.ID)
		}
		return out
	}
	if s, q := order(main.Segments), order(main.Queue); !slices.Equal(s, []ids.ItemID{"12", "13"}) || !slices.Equal(q, []ids.ItemID{"14", "11"}) {
		t.Errorf("segments %v and queue %v, want the order of the port", s, q)
	}
	seg := main.Segments[0]
	if seg.State != TrainChecking || !seg.Urgent || !reflect.DeepEqual(seg.CheckRequest, unitsRef("cr12")) || seg.Waiting == nil || seg.Waiting.Kind != WaitCheckCapacity || seg.Behind != nil {
		t.Errorf("segment 12 = %+v", seg)
	}
	entry := main.Segments[1].Waiting
	if entry == nil || entry.Kind != WaitTrainEntry || entry.Object == nil || entry.Object.Kind != ObjectTrainEntry || entry.Object.ID != "e9" ||
		entry.Object.Item == nil || entry.Object.Item.Title != "Unit 12" || entry.Since == nil || !entry.Since.Equal(unitsDay(5, 2)) {
		t.Errorf("wait of segment 13 = %+v", entry)
	}
	queued := main.Queue[0]
	wantUnknown := ItemLabel{ID: "14", Kind: ItemUnit, Project: "p1"}
	wantBehind := unitsUnitLabel("13")
	if !reflect.DeepEqual(queued.Unit, wantUnknown) || !reflect.DeepEqual(queued.Behind, &wantBehind) || queued.Waiting != nil {
		t.Errorf("queue entry 14 = %+v, want a label built from the fact, behind unit 13", queued)
	}
	if w := main.Queue[1].Waiting; w == nil || w.Kind != WaitTargetBroken || w.Object != nil {
		t.Errorf("wait of entry 11 = %+v", w)
	}

	if len(main.Blockers) != 2 || main.Blockers[0].Unit.ID != "7" || main.Blockers[1].Unit.ID != "12" {
		t.Fatalf("blockers = %+v, want units 7 then 12 by time", main.Blockers)
	}
	if b := main.Blockers[1]; b.SegmentsWaiting != 3 || len(b.Holds) != 2 || b.Holds[0].ReasonHTML != "first" || b.Holds[1].ReasonHTML != "later *r*" || !b.Holds[1].ByUser {
		t.Errorf("blocker 12 = %+v", b)
	}
	if b := main.Blockers[0]; len(b.Holds) != 0 || b.Holds == nil {
		t.Errorf("blocker 7 = %+v, want an empty list of holds", b)
	}

	want := map[string]bool{"TrainProject": true, "TrainBranch": true, "TrainItem": true, "TrainBlocker": true, "Landing": true}
	seen := map[string]bool{}
	present(got, seen)
	for _, key := range memberKeys(reachable([]reflect.Type{reflect.TypeFor[TrainBlock]()})) {
		if typ, _, _ := strings.Cut(key, "."); want[typ] && !seen[key] {
			t.Errorf("nothing in the scenario gives %s a value", key)
		}
	}

	p.reverse()
	again, err := json.Marshal(read(""))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, again) {
		t.Errorf("the block depends on the order of the facts:\n%s\n%s", raw, again)
	}

	t.Run("narrowing", func(t *testing.T) {
		p := newTrainPorts()
		trainScenario(p)
		got := p.read(t, "p2")
		if len(got.Projects) != 1 || got.Projects[0].Project != "p2" {
			t.Errorf("projects = %+v, want only p2", got.Projects)
		}
		for name, calls := range map[string][]fakeLabelCall{"train": p.train.calls(), "flow": p.flow.calls()} {
			if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, [][]string{{"p2"}}) {
				t.Errorf("%s calls = %+v, want one for p2", name, calls)
			}
		}
	})

	t.Run("labels are looked up once", func(t *testing.T) {
		p := newTrainPorts()
		trainScenario(p)
		p.read(t, "")
		if c := p.items.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{"11", "12", "13", "14", "3", "7"}}) {
			t.Errorf("item lookups = %+v, want one for the units of the facts", c)
		}
	})

	t.Run("transactions", func(t *testing.T) {
		calls := func(p *trainPorts) []*gorm.DB {
			var txs []*gorm.DB
			for _, f := range []*fakeLabelLog{&p.train.fakeLabelLog, &p.flow.fakeLabelLog, &p.items.fakeLabelLog} {
				for _, c := range f.calls() {
					txs = append(txs, c.Tx)
				}
			}
			return txs
		}
		p := newTrainPorts()
		trainScenario(p)
		handle := sqlitetest.Open(t).DB()
		r, err := NewTrainReader(p.options(handle))
		if err != nil {
			t.Fatal(err)
		}
		err = db.Transact(inTenant(t), handle, func(ctx context.Context, caller *gorm.DB) error {
			if _, rerr := r.Read(ctx, caller, ReadRequest{Now: unitsNow}); rerr != nil {
				return rerr
			}
			txs := calls(p)
			if len(txs) != 3 {
				t.Errorf("%d port calls, want 3", len(txs))
			}
			for _, tx := range txs {
				if tx == nil || tx.Statement.ConnPool != caller.Statement.ConnPool {
					t.Errorf("a port was not given the caller's transaction: %v", tx)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Transact: %v", err)
		}

		own := newTrainPorts()
		trainScenario(own)
		own.read(t, "")
		txs := calls(own)
		for _, tx := range txs {
			if tx == nil {
				t.Fatal("a port was given no transaction")
			}
			if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok || tx.Statement.ConnPool != txs[0].Statement.ConnPool {
				t.Errorf("the ports were not given one transaction")
			}
		}
	})

	t.Run("failures", func(t *testing.T) {
		ready := func() *trainPorts {
			p := newTrainPorts()
			trainScenario(p)
			return p
		}
		readErr := func(p *trainPorts) error {
			_, err := p.reader(t).Read(inTenant(t), nil, ReadRequest{Now: unitsNow})
			return err
		}
		_, err := ready().reader(t).Read(context.Background(), nil, ReadRequest{Now: unitsNow})
		if !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
			t.Errorf("without a tenant: error = %v, want tenant.ErrNoTenantInContext itself", err)
		}
		cause := errors.New("lower module down")
		for name, fail := range map[string]func(*trainPorts){
			"train": func(p *trainPorts) { p.train.fail = cause },
			"flow":  func(p *trainPorts) { p.flow.fail = cause },
			"items": func(p *trainPorts) { p.items.fail = cause },
		} {
			p := ready()
			fail(p)
			if err := readErr(p); !errors.Is(err, cause) || !strings.Contains(err.Error(), string(BlockTrain)) || strings.Contains(err.Error(), cause.Error()) {
				t.Errorf("port %s: error = %v, want the port's error wrapped with the block name and not its text", name, err)
			}
		}
		for name, c := range map[string]struct {
			change func(*trainPorts)
			want   string
		}{
			"two projects": {func(p *trainPorts) { p.train.views = append(p.train.views, p.train.views[0]) }, "project"},
			"two branches": {func(p *trainPorts) {
				b := &p.train.views[1].Branches
				*b = append(*b, (*b)[0])
			}, "branch"},
			"two hold facts": {func(p *trainPorts) { p.flow.holds = append(p.flow.holds, p.flow.holds[0]) }, "unit 12"},
		} {
			p := ready()
			c.change(p)
			if err := readErr(p); err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "main") || strings.Contains(err.Error(), "release") {
				t.Errorf("%s: error = %v, want one naming %q and no value of a port", name, err, c.want)
			}
		}

		handle := sqlitetest.Open(t).DB()
		for name, change := range map[string]func(*TrainOptions){
			"DB":       func(o *TrainOptions) { o.DB = nil },
			"Markdown": func(o *TrainOptions) { o.Markdown = nil },
			"Train":    func(o *TrainOptions) { o.Train = nil },
			"Flow":     func(o *TrainOptions) { o.Flow = nil },
			"Items":    func(o *TrainOptions) { o.Items = nil },
			"Sessions": func(o *TrainOptions) { o.Sessions = nil },
		} {
			o := ready().options(handle)
			change(&o)
			if r, err := NewTrainReader(o); err == nil || r != nil || !strings.Contains(err.Error(), "nil "+name) {
				t.Errorf("without %s: reader %v, error %v; want an error naming it", name, r, err)
			}
		}
		if r, err := NewTrainReader(ready().options(handle)); err != nil || r.Name() != BlockTrain {
			t.Errorf("reader %v, error %v; want a reader of the train block", r, err)
		}
	})
}

// TestTrainBlockNullMembers checks that every nullable member of the block is
// null for some input of the ports, and that the null reaches the encoded
// block: a branch that is neither broken nor paused has no since, a branch
// that has landed nothing has no last landing, an item that waits for nothing
// and has no check request has neither, and a unit the ledger does not know
// has no issue.
func TestTrainBlockNullMembers(t *testing.T) {
	p := newTrainPorts()
	trainScenario(p)
	got := p.read(t, "")

	var normal, main *TrainBranch
	for i := range got.Projects {
		for j := range got.Projects[i].Branches {
			b := &got.Projects[i].Branches[j]
			switch {
			case got.Projects[i].Project == "p2":
				normal = b
			case b.Target == "main":
				main = b
			}
		}
	}
	if normal == nil || main == nil {
		t.Fatalf("the block lacks the branches of the scenario: %+v", got)
	}
	if normal.State != BranchNormal || normal.BrokenSince != nil || normal.LastLanded != nil {
		t.Errorf("normal branch = %+v, want normal with null broken_since and last_landed", normal)
	}
	for _, pr := range got.Projects {
		if pr.Project == "p2" && (pr.Paused || pr.PausedSince != nil) {
			t.Errorf("project p2 = %+v, want not paused and null paused_since", pr)
		}
	}
	q := main.Queue[0]
	if q.Unit.ID != "14" || q.Unit.Issue != nil || q.Waiting != nil || q.CheckRequest != nil || q.Behind == nil {
		t.Errorf("queue item 14 = %+v, want a unit without issue, waiting or check request, behind 13", q)
	}
	if s := main.Segments[1]; s.Behind != nil || s.CheckRequest != nil {
		t.Errorf("segment 13 = %+v, want null behind and check_request", s)
	}

	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"paused_since", "broken_since", "last_landed", "waiting", "behind", "check_request", "issue"} {
		if !bytes.Contains(raw, []byte(`"`+member+`":null`)) {
			t.Errorf("the encoded block has no null %s", member)
		}
	}

	// Waits whose objects belong to no unit: a pending item, and a session
	// that works for no unit.
	q2 := newTrainPorts()
	q2.sessions.labels["s1"] = SessionLabel{ID: "s1", Kind: SessionEngineer}
	q2.train.views = []TrainProjectFact{{Project: "p1", Branches: []TrainBranchFact{{Target: "main", Segments: []TrainItemFact{
		{Unit: "12", State: TrainAwaitingAnswer, Since: unitsDay(5, 1), Waiting: &WorkWaitFact{
			Kind: WaitPending, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectPending, ID: "4", Project: "p1"}},
		}},
		{Unit: "13", State: TrainBuilding, Since: unitsDay(5, 2), Waiting: &WorkWaitFact{
			Kind: WaitSession, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectSession, ID: "s1", Project: "p1"}},
		}},
	}}}}}
	second := q2.read(t, "")

	seen := map[string]bool{}
	workNull(got, seen)
	workNull(second, seen)
	workCheckNulls(t, reflect.TypeFor[TrainBlock](), seen, nil)
}

// TestTrainBlockLeavesOutHoldsOfOtherUnits checks that the holds flow gives
// for a unit that blocks no branch, and the text of those holds, stay out of
// the block and out of the renderer.
func TestTrainBlockLeavesOutHoldsOfOtherUnits(t *testing.T) {
	p := newTrainPorts()
	trainScenario(p)
	p.flow.holds = append(p.flow.holds, TrainHoldsFact{Unit: "13", Holds: []WorkHoldFact{
		{Kind: HoldOther, Reason: "not a blocker", Since: unitsDay(5, 0)},
	}})
	got := p.read(t, "")
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("not a blocker")) {
		t.Errorf("the block holds the reason of a unit that blocks nothing: %s", raw)
	}
	if slices.Contains(p.markdown.inline, "not a blocker") {
		t.Errorf("the renderer got the reason of a unit that blocks nothing: %v", p.markdown.inline)
	}
}

package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	unitsZone = time.FixedZone("UTC+8", 8*3600)
	// unitsNow is 10:00 on 2027-01-08 in unitsZone.
	unitsNow = time.Date(2027, 1, 8, 2, 0, 0, 0, time.UTC)
)

func unitsDay(d, h int) time.Time { return time.Date(2027, 1, d, h, 0, 0, 0, time.UTC) }

func unitsRef(id string) *Ref { return &Ref{Text: "#" + id, URL: "https://example.test/" + id} }

func unitsUnitLabel(id string) ItemLabel {
	return ItemLabel{ID: ids.ItemID(id), Kind: ItemUnit, Project: "p1", Issue: unitsRef(id), Title: "Unit " + id}
}

func unitsRead(t *testing.T, r BlockReader, tx *gorm.DB, project ids.ProjectID) UnitsBlock {
	t.Helper()
	v, err := r.Read(inTenant(t), tx, ReadRequest{Project: project, Now: unitsNow})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	b, ok := v.(UnitsBlock)
	if !ok {
		t.Fatalf("Read returned %T, want UnitsBlock", v)
	}
	return b
}

func unitsIDs(b UnitsBlock) []ids.ItemID {
	out := []ids.ItemID{}
	for _, u := range b.Units {
		out = append(out, u.ID)
	}
	return out
}

func unitsByID(t *testing.T, b UnitsBlock, id ids.ItemID) Unit {
	t.Helper()
	for _, u := range b.Units {
		if u.ID == id {
			return u
		}
	}
	t.Fatalf("unit %s is not in the block %v", id, unitsIDs(b))
	return Unit{}
}

func unitsState(p *unitsPorts, id string) *UnitState {
	for i := range p.flow.states {
		if p.flow.states[i].ID == ids.ItemID(id) {
			return &p.flow.states[i]
		}
	}
	panic("no state " + id)
}

func unitsRecord(p *unitsPorts, id string) *UnitRecord {
	for i := range p.ledger.records {
		if p.ledger.records[i].ID == ids.ItemID(id) {
			return &p.ledger.records[i]
		}
	}
	panic("no record " + id)
}

// unitsAdd adds a unit of project p1 with a record of task 20.
func unitsAdd(p *unitsPorts, id string, status UnitStatus, since time.Time) {
	p.flow.states = append(p.flow.states, UnitState{ID: ids.ItemID(id), Project: "p1", Status: status, Since: since})
	p.ledger.records = append(p.ledger.records, UnitRecord{ID: ids.ItemID(id), Task: "20", Priority: PriorityNormal})
}

// unitsAddEnded adds an ended unit of project p1 that ended at at.
func unitsAddEnded(p *unitsPorts, id string, kind EndKind, at time.Time) {
	unitsAdd(p, id, StatusEnded, at)
	r := unitsRecord(p, id)
	r.Ended, r.EndedAt = &kind, &at
}

// unitsLabelItems makes the ledger know units 1 to 13 and task 20, except the
// units in unknown.
func unitsLabelItems(p *unitsPorts, unknown ...string) {
	p.items.items = []ItemLabel{{ID: "20", Kind: ItemTask, Project: "p1", Issue: unitsRef("20"), Title: "Task twenty"}}
	for n := 1; n <= 13; n++ {
		if id := strconv.Itoa(n); !slices.Contains(unknown, id) {
			p.items.items = append(p.items.items, unitsUnitLabel(id))
		}
	}
}

// unitsScenario fills the fakes with one unit per status (ids 1 to 9 in the
// order of the statuses), an ended unit one second before the window (10), one
// ended at the window's start (11) and a unit of project p2 (12).
func unitsScenario(p *unitsPorts) {
	for i, s := range []UnitStatus{
		StatusPlanning, StatusPlanPending, StatusToStart, StatusImplementing, StatusInReview,
		StatusApproved, StatusOnTrain, StatusBoardingProblem,
	} {
		unitsAdd(p, strconv.Itoa(i+1), s, unitsDay(3, i+1))
	}
	unitsAddEnded(p, "9", EndLanded, time.Date(2027, 1, 7, 20, 0, 0, 0, time.UTC))
	unitsAddEnded(p, "10", EndCompleted, time.Date(2027, 1, 1, 15, 59, 59, 0, time.UTC))
	unitsAddEnded(p, "11", EndCancelled, time.Date(2027, 1, 1, 16, 0, 0, 0, time.UTC))
	unitsAdd(p, "12", StatusImplementing, unitsDay(3, 12))
	unitsState(p, "12").Project = "p2"
	unitsLabelItems(p, "8")

	unitsState(p, "2").Behind = []ids.ItemID{"1", "3"}
	unitsState(p, "4").Demand = &DemandLabel{Kind: DemandRequirement, ID: "r1", Project: "p1", Title: "Requirement one"}
	unitsState(p, "5").Rework = true
	unitsState(p, "8").Rework = true

	r1 := unitsRecord(p, "1")
	r1.Blocks = []ids.ItemID{"2"}
	r1.Dependencies = []UnitDependencyFact{
		{Kind: DependencyKindDependency, On: "4", Step: "implemented", Limit: LimitStart},
		{Kind: DependencyKindWait, On: "20", Step: "done", Limit: LimitBoard},
		{Kind: DependencyKindDependency, On: "6", Step: "landed", Limit: LimitPlan, Met: true},
	}
	unitsRecord(p, "2").Dependencies = []UnitDependencyFact{{Kind: DependencyKindDependency, On: "1", Step: "landed", Limit: LimitStart}}
	r4 := unitsRecord(p, "4")
	r4.Priority, r4.WorkItemsDone, r4.WorkItems, r4.Blocks = PriorityHigh, 2, 5, []ids.ItemID{"2", "1", "1"}
	unitsRecord(p, "6").Holds = []WorkHoldFact{
		{Kind: HoldOther, Reason: "later", Since: unitsDay(5, 0)},
		{Kind: HoldHalted, Reason: "stopped <b>x</b>", Since: unitsDay(4, 0), ByUser: true},
	}
	unitsRecord(p, "7").Holds = []WorkHoldFact{{Kind: HoldIterationLimit, Reason: "limit", Since: unitsDay(4, 7)}}

	p.sessions.labels["s2"] = SessionLabel{ID: "s2", Kind: SessionArchitect, Item: &ItemLabel{ID: "4", Kind: ItemUnit, Project: "p1", Title: "old"}}
	p.reconcile.waits = []UnitWaitFacts{{
		Unit: "2",
		Direct: []WorkWaitFact{
			{Kind: WaitItem, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectItem, ID: "1", Project: "p1"}}, Step: "landed", Since: new(unitsDay(5, 10))},
			{Kind: WaitPending, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectPending, ID: "7", Project: "p1"}, Item: "4", Title: "Which db?"}, Since: new(unitsDay(4, 10))},
			{Kind: WaitSession, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectSession, ID: "s2", Project: "p1"}}},
			{Kind: WaitScheduledResume, Until: new(unitsDay(9, 0))},
			{Kind: WaitOther, Detail: "manual"},
		},
		Ends: []WorkWaitFact{
			{Kind: WaitUserPause, Since: new(unitsDay(6, 0))},
			{Kind: WaitPending, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectPending, ID: "7", Project: "p1"}, Item: "4", Title: "Which db?"}, Since: new(unitsDay(4, 10))},
		},
		Via: []ids.ItemID{"3", "1"},
	}}
	p.agent.activity = []UnitActivity{{
		Unit: "4", Running: true, Tokens: &TokenCounts{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4},
		Questions: []UnitQuestionFact{
			{Text: "why?", AskedAt: unitsDay(5, 1), By: &WorkSessionRef{ID: "s2"}},
			{Text: "earlier?", AskedAt: unitsDay(4, 1)},
		},
	}}
}

// TestUnitsReaderJoinsSources checks the block of a scenario with a unit in
// every stage against the value the rules give.
func TestUnitsReaderJoinsSources(t *testing.T) {
	p := newUnitsPorts()
	unitsScenario(p)
	r := p.reader(t, unitsZone)
	got := unitsRead(t, r, nil, "")
	checkShape(t, "units", got)

	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var decoded UnitsBlock
	if err = strictDecode(raw, &decoded); err != nil {
		t.Fatalf("the block does not decode strictly: %v", err)
	}
	if bytes.Contains(bytes.ToLower(raw), []byte("sandbox")) {
		t.Error("the block names a sandbox")
	}

	wantOrder := []ids.ItemID{"5", "6", "7", "8", "1", "2", "3", "4", "12", "9", "11"}
	if ids := unitsIDs(got); !slices.Equal(ids, wantOrder) {
		t.Errorf("order = %v, want %v", ids, wantOrder)
	}

	rows := []struct {
		id        ids.ItemID
		stage     Stage
		attention []Attention
		steps     int
	}{
		{"1", StageQueued, []Attention{}, 1},
		{"2", StageQueued, []Attention{}, 2},
		{"3", StageQueued, []Attention{}, 0},
		{"4", StageInProgress, []Attention{}, -1},
		{"5", StageInReview, []Attention{AttentionRework}, -1},
		{"6", StageReady, []Attention{AttentionHeld}, -1},
		{"7", StageReady, []Attention{AttentionHeld, AttentionIterationLimit}, -1},
		{"8", StageReady, []Attention{AttentionRework, AttentionBoardingProblem}, -1},
		{"9", StageDone, []Attention{}, -1},
	}
	for _, row := range rows {
		u := unitsByID(t, got, row.id)
		steps := -1
		if u.StepsToStart != nil {
			steps = *u.StepsToStart
		}
		if u.Stage != row.stage || !reflect.DeepEqual(u.Attention, row.attention) || steps != row.steps {
			t.Errorf("unit %s: stage %s, attention %v, steps %d; want %s, %v, %d", row.id, u.Stage, u.Attention, steps, row.stage, row.attention, row.steps)
		}
	}

	wantEnded := Unit{
		ID: "9", Project: "p1", Issue: unitsRef("9"), Title: "Unit 9",
		Task:   ItemLabel{ID: "20", Kind: ItemTask, Project: "p1", Issue: unitsRef("20"), Title: "Task twenty"},
		Status: StatusEnded, Stage: StageDone, Ended: new(EndLanded), StatusSince: unitsDay(7, 20),
		EndedAt: new(unitsDay(7, 20)), EndedDay: new(Date("2027-01-08")), Priority: PriorityNormal,
		Attention: []Attention{}, Holds: []Hold{}, Dependencies: []Dependency{}, Questions: []Question{}, Blocks: []ItemLabel{},
	}
	if u := unitsByID(t, got, "9"); !reflect.DeepEqual(u, wantEnded) {
		t.Errorf("unit 9 = %+v\nwant %+v", u, wantEnded)
	}

	wantRunning := Unit{
		ID: "4", Project: "p1", Issue: unitsRef("4"), Title: "Unit 4",
		Task:   ItemLabel{ID: "20", Kind: ItemTask, Project: "p1", Issue: unitsRef("20"), Title: "Task twenty"},
		Demand: &DemandLabel{Kind: DemandRequirement, ID: "r1", Project: "p1", Title: "Requirement one"},
		Status: StatusImplementing, Stage: StageInProgress, StatusSince: unitsDay(3, 4), Priority: PriorityHigh, Running: true,
		Attention: []Attention{}, Holds: []Hold{}, WorkItems: WorkItemCounts{Done: 2, Total: 5}, Dependencies: []Dependency{},
		Questions: []Question{
			{HTML: "<p>earlier?</p>", AskedAt: unitsDay(4, 1)},
			{HTML: "<p>why?</p>", AskedAt: unitsDay(5, 1), By: &SessionLabel{
				ID: "s2", Kind: SessionArchitect, Item: func() *ItemLabel { l := unitsUnitLabel("4"); return &l }(),
			}},
		},
		Blocks: []ItemLabel{unitsUnitLabel("1"), unitsUnitLabel("2")},
		Tokens: &TokenCounts{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4},
	}
	if u := unitsByID(t, got, "4"); !reflect.DeepEqual(u, wantRunning) {
		t.Errorf("unit 4 = %+v\nwant %+v", u, wantRunning)
	}

	u1 := unitsByID(t, got, "1")
	wantDeps := []Dependency{
		{Kind: DependencyKindDependency, On: unitsUnitLabel("4"), Step: "implemented", Limits: LimitStart},
		{Kind: DependencyKindDependency, On: unitsUnitLabel("6"), Step: "landed", Limits: LimitPlan, Met: true},
		{Kind: DependencyKindWait, On: ItemLabel{ID: "20", Kind: ItemTask, Project: "p1", Issue: unitsRef("20"), Title: "Task twenty"}, Step: "done", Limits: LimitBoard},
	}
	if !reflect.DeepEqual(u1.Dependencies, wantDeps) {
		t.Errorf("unit 1 dependencies = %+v\nwant %+v", u1.Dependencies, wantDeps)
	}
	if u8 := unitsByID(t, got, "8"); u8.Title != "" || u8.Issue != nil {
		t.Errorf("unit 8, unknown to the ledger, has title %q and issue %v", u8.Title, u8.Issue)
	}

	want := map[string]bool{"Unit": true, "UnitWaiting": true, "WorkItemCounts": true, "Dependency": true, "Question": true, "Hold": true, "Wait": true}
	seen := map[string]bool{}
	present(got, seen)
	for _, key := range memberKeys(reachable([]reflect.Type{reflect.TypeFor[UnitsBlock]()})) {
		if typ, _, _ := strings.Cut(key, "."); want[typ] && !seen[key] {
			t.Errorf("no unit of the scenario gives %s a value", key)
		}
	}

	p.reverse()
	again, err := json.Marshal(unitsRead(t, r, nil, ""))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, again) {
		t.Errorf("the block depends on the order of the facts:\n%s\n%s", raw, again)
	}
}

// TestUnitsReaderWindow checks the window the port is asked for and the days
// of units that ended around the local midnights.
func TestUnitsReaderWindow(t *testing.T) {
	setup := func() *unitsPorts {
		p := newUnitsPorts()
		unitsAdd(p, "1", StatusImplementing, unitsDay(7, 0))
		unitsAddEnded(p, "2", EndLanded, time.Date(2027, 1, 1, 15, 59, 59, 0, time.UTC))
		unitsAddEnded(p, "3", EndLanded, time.Date(2027, 1, 1, 16, 0, 0, 0, time.UTC))
		unitsAddEnded(p, "4", EndLanded, time.Date(2027, 1, 7, 15, 30, 0, 0, time.UTC))
		unitsAddEnded(p, "5", EndLanded, time.Date(2027, 1, 7, 16, 30, 0, 0, time.UTC))
		unitsLabelItems(p)
		return p
	}

	p := setup()
	got := unitsRead(t, p.reader(t, unitsZone), nil, "")
	if q := p.flow.queries; len(q) != 1 || !q[0].EndedSince.Equal(time.Date(2027, 1, 2, 0, 0, 0, 0, unitsZone)) || q[0].Project != "" {
		t.Errorf("query = %+v, want ended since 2027-01-02 00:00 +08:00", q)
	}
	if ids := unitsIDs(got); slices.Contains(ids, "2") || len(ids) != 4 {
		t.Errorf("units = %v, want 1, 3, 4, 5 without 2, which ended a second before the window", ids)
	}
	for id, day := range map[ids.ItemID]Date{"3": "2027-01-02", "4": "2027-01-07", "5": "2027-01-08"} {
		if u := unitsByID(t, got, id); u.EndedDay == nil || *u.EndedDay != day {
			t.Errorf("unit %s ended_day = %v, want %s", id, u.EndedDay, day)
		}
	}

	p = setup()
	got = unitsRead(t, p.reader(t, time.UTC), nil, "")
	if q := p.flow.queries; len(q) != 1 || !q[0].EndedSince.Equal(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("UTC query = %+v, want ended since 2027-01-02 00:00 UTC", q)
	}
	if ids := unitsIDs(got); slices.Contains(ids, "3") || len(ids) != 3 {
		t.Errorf("UTC units = %v, want 1, 4, 5 without 3", ids)
	}
	if u := unitsByID(t, got, "5"); u.EndedDay == nil || *u.EndedDay != "2027-01-07" {
		t.Errorf("UTC unit 5 ended_day = %v, want 2027-01-07", u.EndedDay)
	}
}

// TestUnitInOneStageOnly checks that every unit is listed once, in the stage of
// its status, and that only ended units are in the done stage.
func TestUnitInOneStageOnly(t *testing.T) {
	p := newUnitsPorts()
	statuses := []UnitStatus{
		StatusPlanning, StatusPlanPending, StatusToStart, StatusImplementing, StatusInReview,
		StatusApproved, StatusOnTrain, StatusBoardingProblem,
	}
	for i, s := range statuses {
		unitsAdd(p, strconv.Itoa(i+1), s, unitsDay(3, i))
	}
	unitsAddEnded(p, "9", EndLanded, unitsDay(7, 1))
	unitsLabelItems(p)
	got := unitsRead(t, p.reader(t, unitsZone), nil, "")

	seen := map[ids.ItemID]bool{}
	for _, u := range got.Units {
		if seen[u.ID] {
			t.Errorf("unit %s is listed twice", u.ID)
		}
		seen[u.ID] = true
		if want, _ := StageOf(u.Status); u.Stage != want || (u.Stage == StageDone) != (u.Status == StatusEnded) {
			t.Errorf("unit %s: status %s in stage %s, want %s", u.ID, u.Status, u.Stage, want)
		}
	}
	if len(got.Units) != 9 {
		t.Errorf("%d units, want 9", len(got.Units))
	}
}

// TestUnitsReaderWaiting checks the waiting member of a unit: the facts, the
// unit it is behind, since when, the end and the units passed.
func TestUnitsReaderWaiting(t *testing.T) {
	p := newUnitsPorts()
	unitsScenario(p)
	p.reconcile.waits = append(p.reconcile.waits, UnitWaitFacts{
		Unit:   "3",
		Direct: []WorkWaitFact{{Kind: WaitDispatchStop}},
	})
	got := unitsRead(t, p.reader(t, unitsZone), nil, "")

	l1, l3, l4 := unitsUnitLabel("1"), unitsUnitLabel("3"), unitsUnitLabel("4")
	pending := &ObjectLabel{Kind: ObjectPending, ID: "7", Project: "p1", Item: &l4, Title: "Which db?"}
	want := &UnitWaiting{
		Facts: []Wait{
			{Kind: WaitPending, Object: pending, Since: new(unitsDay(4, 10))},
			{Kind: WaitItem, Object: &ObjectLabel{Kind: ObjectItem, ID: "1", Project: "p1", Item: &l1, Title: "Unit 1"}, Step: "landed", Since: new(unitsDay(5, 10))},
			{Kind: WaitOther, Detail: "manual"},
			{Kind: WaitScheduledResume, Until: new(unitsDay(9, 0))},
			{Kind: WaitSession, Object: &ObjectLabel{
				Kind: ObjectSession, ID: "s2", Project: "p1", Item: &l4,
				Session: &SessionLabel{ID: "s2", Kind: SessionArchitect, Item: &l4},
			}},
		},
		Behind: &l1,
		Since:  new(unitsDay(4, 10)),
		End:    &Wait{Kind: WaitPending, Object: pending, Since: new(unitsDay(4, 10))},
		Via:    []ItemLabel{l1, l3},
	}
	if w := unitsByID(t, got, "2").Waiting; !reflect.DeepEqual(w, want) {
		gotJSON, _ := json.Marshal(w)
		wantJSON, _ := json.Marshal(want)
		t.Errorf("unit 2 waiting = %s\nwant %s", gotJSON, wantJSON)
	}

	u3 := unitsByID(t, got, "3")
	if w := u3.Waiting; w == nil || w.Since == nil || !w.Since.Equal(u3.StatusSince) || w.End != nil || w.Behind != nil || w.Via == nil || len(w.Facts) != 1 {
		t.Errorf("unit 3 waiting = %+v, want one fact, since its status_since, no end, no behind and an empty via", w)
	}
	if w := unitsByID(t, got, "4").Waiting; w != nil {
		t.Errorf("unit 4 is not in the reconcile facts but has waiting %+v", w)
	}
}

// TestUnitsReaderMarkdown checks that hold reasons and questions reach the
// block only through the renderer, once each, and only for units in the block.
func TestUnitsReaderMarkdown(t *testing.T) {
	p := newUnitsPorts()
	unitsAdd(p, "1", StatusApproved, unitsDay(3, 0))
	unitsAddEnded(p, "2", EndLanded, time.Date(2027, 1, 1, 15, 0, 0, 0, time.UTC))
	unitsRecord(p, "1").Holds = []WorkHoldFact{{Kind: HoldArchitect, Reason: "r1 <i>", Since: unitsDay(4, 0)}}
	unitsRecord(p, "2").Holds = []WorkHoldFact{{Kind: HoldOther, Reason: "dropped", Since: unitsDay(1, 0)}}
	p.agent.activity = []UnitActivity{{Unit: "1", Questions: []UnitQuestionFact{{Text: "q <b>", AskedAt: unitsDay(4, 1)}}}}
	unitsLabelItems(p)
	got := unitsRead(t, p.reader(t, unitsZone), nil, "")

	if !slices.Equal(p.markdown.inline, []string{"r1 <i>"}) || !slices.Equal(p.markdown.blocks, []string{"q <b>"}) {
		t.Errorf("renderer got inline %q and block %q, want one of each", p.markdown.inline, p.markdown.blocks)
	}
	u := unitsByID(t, got, "1")
	if len(u.Holds) != 1 || u.Holds[0].ReasonHTML != "r1 &lt;i&gt;" || len(u.Questions) != 1 || u.Questions[0].HTML != "<p>q &lt;b&gt;</p>" {
		t.Errorf("holds %+v and questions %+v do not carry the rendered text", u.Holds, u.Questions)
	}
}

// TestUnitsReaderNarrowing checks that the project reaches every port, that
// unknown labels fall back, and which transaction the ports are given.
func TestUnitsReaderNarrowing(t *testing.T) {
	setup := func() *unitsPorts {
		p := newUnitsPorts()
		unitsAdd(p, "1", StatusImplementing, unitsDay(3, 0))
		unitsAdd(p, "2", StatusImplementing, unitsDay(3, 1))
		unitsState(p, "2").Project = "p2"
		unitsAdd(p, "3", StatusPlanning, unitsDay(3, 2))
		unitsRecord(p, "3").Dependencies = []UnitDependencyFact{{Kind: DependencyKindDependency, On: "1", Step: "done", Limit: LimitPlan}}
		return p
	}

	t.Run("project", func(t *testing.T) {
		p := setup()
		got := unitsRead(t, p.reader(t, unitsZone), nil, "p1")
		if order := unitsIDs(got); !slices.Equal(order, []ids.ItemID{"1", "3"}) {
			t.Errorf("units = %v, want 1 and 3 without the unit of p2", order)
		}
		if q := p.flow.queries; len(q) != 1 || q[0].Project != "p1" {
			t.Errorf("flow query = %+v, want project p1", q)
		}
		for name, calls := range map[string][]fakeLabelCall{"reconcile": p.reconcile.calls(), "agent": p.agent.calls()} {
			if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, [][]string{{"p1"}}) {
				t.Errorf("%s calls = %+v, want one for p1", name, calls)
			}
		}
		if c := p.ledger.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{"1", "3"}}) {
			t.Errorf("ledger calls = %+v, want one for units 1 and 3", c)
		}
		u := unitsByID(t, got, "3")
		wantTask := ItemLabel{ID: "20", Kind: ItemTask, Project: "p1"}
		wantOn := ItemLabel{ID: "1", Kind: ItemUnit, Project: "p1"}
		if u.Title != "" || !reflect.DeepEqual(u.Task, wantTask) || len(u.Dependencies) != 1 || !reflect.DeepEqual(u.Dependencies[0].On, wantOn) {
			t.Errorf("unit 3 = %+v, want labels built from the facts", u)
		}
	})

	t.Run("caller transaction", func(t *testing.T) {
		p := setup()
		unitsLabelItems(p)
		handle := sqlitetest.Open(t).DB()
		r, err := NewUnitsReader(p.options(handle, unitsZone))
		if err != nil {
			t.Fatal(err)
		}
		err = db.Transact(inTenant(t), handle, func(ctx context.Context, caller *gorm.DB) error {
			if _, rerr := r.Read(ctx, caller, ReadRequest{Now: unitsNow}); rerr != nil {
				return rerr
			}
			txs := append(p.txs(), p.items.calls()[0].Tx)
			if len(txs) != 5 {
				t.Errorf("%d port calls, want 5", len(txs))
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
	})

	t.Run("own transaction", func(t *testing.T) {
		p := setup()
		unitsLabelItems(p)
		unitsRead(t, p.reader(t, unitsZone), nil, "")
		txs := append(p.txs(), p.items.calls()[0].Tx)
		for _, tx := range txs {
			if tx == nil {
				t.Fatal("a port was given no transaction")
			}
			if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok || tx.Statement.ConnPool != txs[0].Statement.ConnPool {
				t.Errorf("the ports were not given one transaction")
			}
		}
	})
}

// TestUnitsReaderFailures checks the errors of a read and the refusals of the
// constructor.
func TestUnitsReaderFailures(t *testing.T) {
	ready := func() *unitsPorts {
		p := newUnitsPorts()
		unitsAdd(p, "1", StatusImplementing, unitsDay(3, 0))
		unitsAddEnded(p, "2", EndLanded, unitsDay(7, 0))
		unitsRecord(p, "1").Dependencies = []UnitDependencyFact{{Kind: DependencyKindDependency, On: "2", Step: "landed"}}
		unitsLabelItems(p)
		return p
	}
	read := func(p *unitsPorts) error {
		_, err := p.reader(t, unitsZone).Read(inTenant(t), nil, ReadRequest{Now: unitsNow})
		return err
	}

	t.Run("no tenant", func(t *testing.T) {
		_, err := ready().reader(t, unitsZone).Read(context.Background(), nil, ReadRequest{Now: unitsNow})
		if !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
			t.Errorf("error = %v, want tenant.ErrNoTenantInContext itself", err)
		}
	})

	cause := errors.New("lower module down")
	for name, fail := range map[string]func(*unitsPorts){
		"flow":      func(p *unitsPorts) { p.flow.fail = cause },
		"ledger":    func(p *unitsPorts) { p.ledger.fail = cause },
		"reconcile": func(p *unitsPorts) { p.reconcile.fail = cause },
		"agent":     func(p *unitsPorts) { p.agent.fail = cause },
		"items":     func(p *unitsPorts) { p.items.fail = cause },
	} {
		t.Run("port "+name, func(t *testing.T) {
			p := ready()
			fail(p)
			if err := read(p); !errors.Is(err, cause) || !strings.Contains(err.Error(), string(BlockUnits)) || strings.Contains(err.Error(), cause.Error()) {
				t.Errorf("error = %v, want the port's error wrapped with the block name and not its text", err)
			}
		})
	}

	for name, c := range map[string]struct {
		change func(*unitsPorts)
		want   string
	}{
		"unknown status":     {func(p *unitsPorts) { unitsState(p, "1").Status = "bogus" }, "unit 1"},
		"no record":          {func(p *unitsPorts) { p.ledger.records = p.ledger.records[1:] }, "unit 1"},
		"two records":        {func(p *unitsPorts) { p.ledger.records = append(p.ledger.records, p.ledger.records[0]) }, "unit 1"},
		"two states":         {func(p *unitsPorts) { p.flow.states = append(p.flow.states, p.flow.states[0]) }, "unit 1"},
		"ended without end":  {func(p *unitsPorts) { unitsRecord(p, "2").Ended = nil }, "unit 2"},
		"unfinished an end":  {func(p *unitsPorts) { unitsRecord(p, "1").Ended = new(EndLanded) }, "unit 1"},
		"ended without time": {func(p *unitsPorts) { unitsRecord(p, "2").EndedAt = nil }, "unit 2"},
		"unfinished a time":  {func(p *unitsPorts) { unitsRecord(p, "1").EndedAt = new(unitsDay(3, 0)) }, "unit 1"},
	} {
		t.Run(name, func(t *testing.T) {
			p := ready()
			c.change(p)
			if err := read(p); err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "bogus") {
				t.Errorf("error = %v, want one naming %q and no value of a port", err, c.want)
			}
		})
	}

	t.Run("constructor", func(t *testing.T) {
		p := ready()
		handle := sqlitetest.Open(t).DB()
		for name, change := range map[string]func(*UnitsOptions){
			"DB":        func(o *UnitsOptions) { o.DB = nil },
			"Markdown":  func(o *UnitsOptions) { o.Markdown = nil },
			"Flow":      func(o *UnitsOptions) { o.Flow = nil },
			"Ledger":    func(o *UnitsOptions) { o.Ledger = nil },
			"Reconcile": func(o *UnitsOptions) { o.Reconcile = nil },
			"Agent":     func(o *UnitsOptions) { o.Agent = nil },
			"Items":     func(o *UnitsOptions) { o.Items = nil },
			"Sessions":  func(o *UnitsOptions) { o.Sessions = nil },
		} {
			o := p.options(handle, nil)
			change(&o)
			if r, err := NewUnitsReader(o); err == nil || r != nil || !strings.Contains(err.Error(), "nil "+name) {
				t.Errorf("without %s: reader %v, error %v; want an error naming it", name, r, err)
			}
		}
		if r, err := NewUnitsReader(p.options(handle, nil)); err != nil || r.Name() != BlockUnits {
			t.Errorf("a nil Location: reader %v, error %v; want a reader of the units block", r, err)
		}
	})
}

// TestUnitsReaderNullMembers checks that every nullable member of the block
// is null for some input of the ports, and that the null reaches the encoded
// block: a unit with no issue, of a task with no issue, that has not ended,
// waits for nothing, has no demand, no tokens and a question that no session
// asked.
func TestUnitsReaderNullMembers(t *testing.T) {
	seen := map[string]bool{}

	p := newUnitsPorts()
	unitsScenario(p)
	got := unitsRead(t, p.reader(t, unitsZone), nil, "")
	workNull(got, seen)

	// Units with no label, a task with no issue, and waits whose objects
	// belong to no unit and no session, and a session that works for no unit.
	q := newUnitsPorts()
	unitsScenario(q)
	q.items.items[0].Issue = nil
	q.sessions.labels["s3"] = SessionLabel{ID: "s3", Kind: SessionEngineer}
	q.reconcile.waits = append(q.reconcile.waits, UnitWaitFacts{
		Unit: "3",
		Direct: []WorkWaitFact{
			{Kind: WaitPending, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectPending, ID: "8", Project: "p1"}}},
			{Kind: WaitSession, Object: &WorkObjectRef{ObjectRef: ObjectRef{Kind: ObjectSession, ID: "s3", Project: "p1"}}},
		},
	})
	q.agent.activity[0].Questions = append(q.agent.activity[0].Questions, UnitQuestionFact{Text: "who?", AskedAt: unitsDay(6, 1), By: &WorkSessionRef{ID: "s3"}})
	second := unitsRead(t, q.reader(t, unitsZone), nil, "")
	workNull(second, seen)
	raw, err := json.Marshal([]UnitsBlock{got, second})
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"issue", "demand", "ended", "ended_at", "ended_day", "waiting", "steps_to_start", "tokens", "behind", "end", "by", "since"} {
		if !bytes.Contains(raw, []byte(`"`+member+`":null`)) {
			t.Errorf("the encoded blocks have no null %s", member)
		}
	}
	for _, u := range second.Units {
		if u.Task.Issue != nil {
			t.Errorf("unit %s has task issue %v, want null", u.ID, u.Task.Issue)
		}
	}

	workCheckNulls(t, reflect.TypeFor[UnitsBlock](), seen, map[string]string{
		"UnitWaiting.since": "the reader falls back to the unit's status_since, so a waiting unit always has a moment",
	})
}

// TestUnitsReaderCycleDoesNotDependOnPortOrder checks that the steps of units
// that wait for each other do not change with the order the ports return them
// in.
func TestUnitsReaderCycleDoesNotDependOnPortOrder(t *testing.T) {
	build := func() *unitsPorts {
		p := newUnitsPorts()
		for _, id := range []string{"1", "2", "3"} {
			unitsAdd(p, id, StatusToStart, unitsDay(3, 0))
		}
		unitsRecord(p, "1").Dependencies = []UnitDependencyFact{{Kind: DependencyKindDependency, On: "2", Step: "landed", Limit: LimitStart}}
		unitsRecord(p, "2").Dependencies = []UnitDependencyFact{{Kind: DependencyKindDependency, On: "3", Step: "landed", Limit: LimitStart}}
		unitsRecord(p, "3").Dependencies = []UnitDependencyFact{{Kind: DependencyKindDependency, On: "1", Step: "landed", Limit: LimitStart}}
		unitsLabelItems(p)
		return p
	}
	steps := func(p *unitsPorts) map[ids.ItemID]int {
		out := map[ids.ItemID]int{}
		for _, u := range unitsRead(t, p.reader(t, unitsZone), nil, "").Units {
			if u.StepsToStart == nil {
				t.Fatalf("unit %s has no steps", u.ID)
			}
			out[u.ID] = *u.StepsToStart
		}
		return out
	}
	want := steps(build())
	for range 2 {
		p := build()
		p.reverse()
		if got := steps(p); !reflect.DeepEqual(got, want) {
			t.Errorf("steps with the ports reversed = %v, want %v", got, want)
		}
		p.flow.states = append(p.flow.states[1:], p.flow.states[0])
		if got := steps(p); !reflect.DeepEqual(got, want) {
			t.Errorf("steps with the ports rotated = %v, want %v", got, want)
		}
	}
}

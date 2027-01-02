package dashboard

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var labelTestKinds = []ObjectKind{
	ObjectItem, ObjectRun, ObjectSession, ObjectAction, ObjectTrainEntry, ObjectSegment,
	ObjectSandbox, ObjectProject, ObjectPending, ObjectArchitectQueue, ObjectConversation,
}

// TestLabelerResolvesInBatches checks that one Resolve calls each port once
// with every identifier once, passes the caller's tx, and returns a port's
// error wrapped with no labels.
func TestLabelerResolvesInBatches(t *testing.T) {
	script := func() *fakeLabelPorts {
		p := newFakeLabelPorts()
		for i := range 15 {
			p.runs.sessions[ids.RunID(fmt.Sprintf("run-%d", i))] = ids.SessionID(fmt.Sprintf("session-%d", i%3))
		}
		for i := range 3 {
			p.sessions.labels[ids.SessionID(fmt.Sprintf("session-%d", i))] = SessionLabel{
				Kind: SessionEngineer, Item: &ItemLabel{ID: ids.ItemID(fmt.Sprintf("item-s%d", i))},
			}
		}
		p.pendings.questions = []PendingQuestion{{ID: "pending-0", Item: "item-p"}, {ID: "pending-1", Item: "item-0"}}
		p.actions.owners = []OwnerFact{{ID: "action-0", Item: "item-a"}, {ID: "action-1", Item: "item-0"}}
		p.train.entries = []OwnerFact{{ID: "train-entry-0", Item: "item-t"}}
		p.train.segments = []OwnerFact{{ID: "segment-1", Item: "item-t"}}
		p.projects.projects = []Project{{ID: "project-0", Name: "Zero"}}
		return p
	}
	need := &LabelNeed{}
	for i := range 40 {
		kind := labelTestKinds[i%len(labelTestKinds)]
		need.Object(ObjectRef{Kind: kind, ID: fmt.Sprintf("%s-%d", kind, i/len(labelTestKinds)%2), Project: "p1"})
	}
	for i := range 15 {
		need.Run(ids.RunID(fmt.Sprintf("run-%d", i)))
	}
	for i := range 10 {
		need.Item(ids.ItemID(fmt.Sprintf("item-%d", i)))
	}
	need.Item("")
	need.Run("")

	p := script()
	ctx := inTenant(t)
	caller := &gorm.DB{}
	labels, err := p.labeler(t).Resolve(ctx, caller, need)
	if err != nil || labels == nil {
		t.Fatalf("Resolve: %v", err)
	}

	var runs, items []string
	for i := range 15 {
		runs = append(runs, fmt.Sprintf("run-%d", i))
	}
	for i := range 10 {
		items = append(items, fmt.Sprintf("item-%d", i))
	}
	items = append(items, "item-s0", "item-s1", "item-s2", "item-p", "item-a", "item-t")
	slices.Sort(runs)
	slices.Sort(items)
	want := map[string][][]string{
		"Runs":     {runs},
		"Sessions": {{"session-0", "session-1", "session-2"}},
		"Pendings": {{"pending-0", "pending-1"}},
		"Actions":  {{"action-0", "action-1"}},
		"Train":    {{"train-entry-0", "train-entry-1"}, {"segment-0", "segment-1"}},
		"Projects": nil,
		"Items":    {items},
	}
	for port, calls := range p.calls() {
		if len(calls) != 1 {
			t.Errorf("%s: %d calls, want 1", port, len(calls))
			continue
		}
		if calls[0].Tx != caller {
			t.Errorf("%s: got another tx than the caller's", port)
		}
		if !reflect.DeepEqual(calls[0].Args, want[port]) {
			t.Errorf("%s: asked for %q, want %q", port, calls[0].Args, want[port])
		}
	}

	for _, port := range []string{"Items", "Pendings", "Sessions", "Runs", "Actions", "Train", "Projects"} {
		p := script()
		cause := fmt.Errorf("%s down", port)
		map[string]*fakeLabelLog{
			"Items": &p.items.fakeLabelLog, "Pendings": &p.pendings.fakeLabelLog,
			"Sessions": &p.sessions.fakeLabelLog, "Runs": &p.runs.fakeLabelLog,
			"Actions": &p.actions.fakeLabelLog, "Train": &p.train.fakeLabelLog,
			"Projects": &p.projects.fakeLabelLog,
		}[port].fail = cause
		labels, err := p.labeler(t).Resolve(ctx, caller, need)
		if !errors.Is(err, cause) || labels != nil {
			t.Errorf("%s failing: Resolve = %v, %v; want the wrapped cause and no labels", port, labels, err)
		}
	}

	empty := newFakeLabelPorts()
	if labels, err := empty.labeler(t).Resolve(ctx, caller, nil); err != nil || labels == nil {
		t.Errorf("Resolve(nil need) = %v, %v; want empty labels", labels, err)
	}
	for port, calls := range empty.calls() {
		if len(calls) != 0 {
			t.Errorf("Resolve(nil need) called %s", port)
		}
	}
}

// TestLabelerObjectLabels checks the label of an object of each kind, and
// the item, session and wait labels, against the rules of the labeler.
func TestLabelerObjectLabels(t *testing.T) {
	unitOne := ItemLabel{ID: "item-1", Kind: ItemUnit, Project: "p1", Issue: &Ref{Text: "#1", URL: "https://example.com/issues/1"}, Title: "Unit one"}
	taskTwo := ItemLabel{ID: "item-2", Kind: ItemTask, Project: "p1", Title: "Task two"}
	unitThree := ItemLabel{ID: "item-3", Kind: ItemUnit, Project: "p1", Title: "Unit three"}
	agentsNine := ItemLabel{ID: "item-9", Kind: ItemUnit, Project: "p2", Title: "Unit nine"}
	question := "Which\n\tbranch  should\x07we\r\nuse? " + strings.Repeat("é", 300)
	title := "Which branch should we use? " + strings.Repeat("é", 171) + "…"

	p := newFakeLabelPorts()
	p.items.items = []ItemLabel{unitOne, taskTwo, unitThree}
	p.sessions.labels = map[ids.SessionID]SessionLabel{
		"sess-1": {ID: "sess-1", Kind: SessionEngineer, Item: &ItemLabel{ID: "item-3", Title: "as agent has it"}},
		"sess-2": {Kind: "janitor"},
		"sess-3": {ID: "sess-3", Kind: SessionReviewer, Item: &agentsNine},
	}
	p.runs.sessions = map[ids.RunID]ids.SessionID{"run-1": "sess-1", "run-3": "sess-gone"}
	p.pendings.questions = []PendingQuestion{{ID: "pend-1", Item: "item-2", Question: question}}
	p.actions.owners = []OwnerFact{{ID: "act-1", Item: "item-1"}, {ID: "act-2", Item: "item-gone"}}
	p.train.entries = []OwnerFact{{ID: "entry-1", Item: "item-1"}}
	p.train.segments = []OwnerFact{{ID: "seg-1", Item: "item-2"}}
	p.projects.projects = []Project{{ID: "p1", Name: "Project One"}, {ID: "p2", Name: "Project Two"}}

	sessOne := SessionLabel{ID: "sess-1", Kind: SessionEngineer, Item: &unitThree}
	sessTwo := SessionLabel{ID: "sess-2", Kind: SessionOther}
	sessThree := SessionLabel{ID: "sess-3", Kind: SessionReviewer, Item: &agentsNine}
	cases := []struct {
		ref  ObjectRef
		want ObjectLabel
	}{
		{ObjectRef{ObjectItem, "item-1", "p1"}, ObjectLabel{Kind: ObjectItem, ID: "item-1", Project: "p1", Item: &unitOne, Title: "Unit one"}},
		{ObjectRef{ObjectRun, "run-1", "p1"}, ObjectLabel{Kind: ObjectRun, ID: "run-1", Project: "p1", Item: &unitThree, Session: &sessOne}},
		{ObjectRef{ObjectRun, "run-3", "p1"}, ObjectLabel{Kind: ObjectRun, ID: "run-3", Project: "p1"}},
		{ObjectRef{ObjectSession, "sess-2", ""}, ObjectLabel{Kind: ObjectSession, ID: "sess-2", Session: &sessTwo}},
		{ObjectRef{ObjectSession, "sess-3", "p2"}, ObjectLabel{Kind: ObjectSession, ID: "sess-3", Project: "p2", Item: &agentsNine, Session: &sessThree}},
		{ObjectRef{ObjectAction, "act-1", "p1"}, ObjectLabel{Kind: ObjectAction, ID: "act-1", Project: "p1", Item: &unitOne}},
		{ObjectRef{ObjectAction, "act-2", "p1"}, ObjectLabel{Kind: ObjectAction, ID: "act-2", Project: "p1"}},
		{ObjectRef{ObjectTrainEntry, "entry-1", "p1"}, ObjectLabel{Kind: ObjectTrainEntry, ID: "entry-1", Project: "p1", Item: &unitOne}},
		{ObjectRef{ObjectSegment, "seg-1", "p1"}, ObjectLabel{Kind: ObjectSegment, ID: "seg-1", Project: "p1", Item: &taskTwo}},
		{ObjectRef{ObjectSandbox, "sandbox-7f3a", "p1"}, ObjectLabel{Kind: ObjectSandbox, Project: "p1"}},
		{ObjectRef{ObjectPending, "pend-1", "p1"}, ObjectLabel{Kind: ObjectPending, ID: "pend-1", Project: "p1", Item: &taskTwo, Title: title}},
		{ObjectRef{ObjectProject, "p2", "p2"}, ObjectLabel{Kind: ObjectProject, ID: "p2", Project: "p2", Title: "Project Two"}},
		{ObjectRef{ObjectArchitectQueue, "queue-1", "p1"}, ObjectLabel{Kind: ObjectArchitectQueue, ID: "queue-1", Project: "p1"}},
		{ObjectRef{ObjectConversation, "conv-1", ""}, ObjectLabel{Kind: ObjectConversation, ID: "conv-1"}},
	}
	need := &LabelNeed{}
	for _, c := range cases {
		need.Object(c.ref)
	}
	need.Run("run-1")
	need.Run("run-3")
	need.Item("item-1")
	labels, err := p.labeler(t).Resolve(inTenant(t), nil, need)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for _, c := range cases {
		if got := labels.Object(c.ref); !reflect.DeepEqual(got, c.want) {
			t.Errorf("Object(%v) = %s, want %s", c.ref, labelTestJSON(t, got), labelTestJSON(t, c.want))
		}
	}
	if utf8.RuneCountInString(title) != 200 || strings.ContainsAny(title, "\n\t\r\x07") {
		t.Fatalf("the expected title is not one line of 200 characters: %q", title)
	}

	if got := labels.Item("item-1"); !reflect.DeepEqual(got, &unitOne) {
		t.Errorf("Item(item-1) = %v, want %v", got, unitOne)
	}
	if got := labels.Item("item-gone"); got != nil {
		t.Errorf("Item(item-gone) = %v, want nil", got)
	}
	changed := labels.Item("item-1")
	changed.Title, changed.Issue.Text = "changed", "changed"
	if got := labels.Item("item-1"); !reflect.DeepEqual(got, &unitOne) {
		t.Errorf("changing a returned label changed the labels: Item(item-1) = %v", got)
	}
	if got := labels.Session("run-1"); !reflect.DeepEqual(got, &sessOne) {
		t.Errorf("Session(run-1) = %v, want %v", got, sessOne)
	}
	for _, run := range []ids.RunID{"run-3", "run-unknown"} {
		if got := labels.Session(run); got != nil {
			t.Errorf("Session(%s) = %v, want nil", run, got)
		}
	}

	local := time.FixedZone("UTC+8", 8*3600)
	since := time.Date(2027, 1, 2, 9, 30, 0, 0, local)
	until := time.Date(2027, 1, 2, 18, 0, 0, 0, local)
	sinceUTC, untilUTC := since.UTC(), until.UTC()
	unitObject := ObjectLabel{Kind: ObjectItem, ID: "item-1", Project: "p1", Item: &unitOne, Title: "Unit one"}
	for _, c := range []struct {
		fact WaitFact
		want Wait
	}{
		{
			WaitFact{Kind: WaitItem, Object: &ObjectRef{ObjectItem, "item-1", "p1"}, Step: "approved", Since: &since},
			Wait{Kind: WaitItem, Object: &unitObject, Step: "approved", Since: &sinceUTC},
		},
		{
			WaitFact{Kind: WaitScheduledResume, Until: &until},
			Wait{Kind: WaitScheduledResume, Until: &untilUTC},
		},
		{
			WaitFact{Kind: WaitOther, Detail: "waits for the weather"},
			Wait{Kind: WaitOther, Detail: "waits for the weather"},
		},
	} {
		got := labels.Wait(c.fact)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("Wait(%v) = %s, want %s", c.fact, labelTestJSON(t, got), labelTestJSON(t, c.want))
		}
		for _, tm := range []*time.Time{got.Since, got.Until} {
			if tm != nil && tm.Location() != time.UTC {
				t.Errorf("Wait(%v) holds %v, not in UTC", c.fact, tm)
			}
		}
	}
}

// TestLabelerKeepsUnknownObjects checks that objects no port knows keep
// their kind, identifier and project, with no title, item or session.
func TestLabelerKeepsUnknownObjects(t *testing.T) {
	p := newFakeLabelPorts()
	need := &LabelNeed{}
	var refs []ObjectRef
	for _, kind := range append(slices.Clone(labelTestKinds), "future-kind") {
		if kind == ObjectSandbox {
			continue
		}
		ref := ObjectRef{Kind: kind, ID: "unknown-" + string(kind), Project: "p1"}
		refs = append(refs, ref)
		need.Object(ref)
	}
	need.Run("run-unknown")
	need.Item("item-unknown")
	labels, err := p.labeler(t).Resolve(inTenant(t), nil, need)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	for _, ref := range refs {
		want := ObjectLabel{Kind: ref.Kind, ID: ref.ID, Project: ref.Project}
		if got := labels.Object(ref); !reflect.DeepEqual(got, want) {
			t.Errorf("Object(%v) = %s, want %s", ref, labelTestJSON(t, got), labelTestJSON(t, want))
		}
	}
	if got := labels.Session("run-unknown"); got != nil {
		t.Errorf("Session(run-unknown) = %v, want nil", got)
	}
	if got := labels.Item("item-unknown"); got != nil {
		t.Errorf("Item(item-unknown) = %v, want nil", got)
	}
}

// TestNewLabelerNamesMissingSources checks that newLabeler refuses sources
// with nil members in one error naming each of them.
func TestNewLabelerNamesMissingSources(t *testing.T) {
	names := []string{"Items", "Pendings", "Sessions", "Runs", "Actions", "Train", "Projects"}
	if l, err := newLabeler(labelSources{}); err == nil || l != nil {
		t.Fatalf("newLabeler with no sources = %v, %v; want an error", l, err)
	} else {
		for _, n := range names {
			if !strings.Contains(err.Error(), "nil "+n) {
				t.Errorf("error %q does not name %s", err, n)
			}
		}
	}

	src := newFakeLabelPorts().sources()
	src.Runs, src.Projects = nil, nil
	_, err := newLabeler(src)
	if err == nil || err.Error() != "dashboard: labeler: nil Runs; nil Projects" {
		t.Errorf("newLabeler without Runs and Projects: error %v, want one naming exactly those", err)
	}

	if _, err := newLabeler(newFakeLabelPorts().sources()); err != nil {
		t.Errorf("newLabeler with every source: %v", err)
	}
}

func labelTestJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return string(raw)
}

// TestLabelerTrainEntryAndSegmentShareID checks that a train entry and a
// segment with the same identifier each get their own owning unit.
func TestLabelerTrainEntryAndSegmentShareID(t *testing.T) {
	unitOne := ItemLabel{ID: "item-1", Kind: ItemUnit, Project: "p1", Title: "Unit one"}
	unitTwo := ItemLabel{ID: "item-2", Kind: ItemUnit, Project: "p1", Title: "Unit two"}
	p := newFakeLabelPorts()
	p.items.items = []ItemLabel{unitOne, unitTwo}
	p.train.entries = []OwnerFact{{ID: "7", Item: "item-1"}}
	p.train.segments = []OwnerFact{{ID: "7", Item: "item-2"}}

	entry := ObjectRef{ObjectTrainEntry, "7", "p1"}
	segment := ObjectRef{ObjectSegment, "7", "p1"}
	need := &LabelNeed{}
	need.Object(entry)
	need.Object(segment)
	labels, err := p.labeler(t).Resolve(inTenant(t), nil, need)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got := labels.Object(entry).Item; !reflect.DeepEqual(got, &unitOne) {
		t.Errorf("entry 7 owner = %v, want %v", got, unitOne)
	}
	if got := labels.Object(segment).Item; !reflect.DeepEqual(got, &unitTwo) {
		t.Errorf("segment 7 owner = %v, want %v", got, unitTwo)
	}
}

// TestLabelerTrainOwnersPerProject checks that train owners are asked once per
// project with that project's identifiers, that two projects holding the same
// entry identifier each get their own owner, and that a train reference
// without a project is not asked.
func TestLabelerTrainOwnersPerProject(t *testing.T) {
	unitOne := ItemLabel{ID: "item-1", Kind: ItemUnit, Project: "p1", Title: "Unit one"}
	unitTwo := ItemLabel{ID: "item-2", Kind: ItemUnit, Project: "p2", Title: "Unit two"}
	p := newFakeLabelPorts()
	p.items.items = []ItemLabel{unitOne, unitTwo}
	p.train.byProject = map[ids.ProjectID]TrainOwnerFacts{
		"p1": {Entries: []OwnerFact{{ID: "7", Item: "item-1"}}, Segments: []OwnerFact{{ID: "s", Item: "item-1"}}},
		"p2": {Entries: []OwnerFact{{ID: "7", Item: "item-2"}}},
	}

	entry1 := ObjectRef{ObjectTrainEntry, "7", "p1"}
	entry2 := ObjectRef{ObjectTrainEntry, "7", "p2"}
	segment1 := ObjectRef{ObjectSegment, "s", "p1"}
	bare := ObjectRef{ObjectTrainEntry, "7", ""}
	need := &LabelNeed{}
	for _, ref := range []ObjectRef{entry1, entry2, segment1, bare} {
		need.Object(ref)
	}
	labels, err := p.labeler(t).Resolve(inTenant(t), nil, need)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	if got := labels.Object(entry1).Item; !reflect.DeepEqual(got, &unitOne) {
		t.Errorf("entry 7 of p1 owner = %v, want %v", got, unitOne)
	}
	if got := labels.Object(entry2).Item; !reflect.DeepEqual(got, &unitTwo) {
		t.Errorf("entry 7 of p2 owner = %v, want %v", got, unitTwo)
	}
	if got := labels.Object(segment1).Item; !reflect.DeepEqual(got, &unitOne) {
		t.Errorf("segment s of p1 owner = %v, want %v", got, unitOne)
	}
	if got := labels.Object(bare); got.Item != nil || got.ID != "7" {
		t.Errorf("entry 7 without a project = %+v, want its bare label", got)
	}

	calls := p.train.calls()
	if len(calls) != 2 {
		t.Fatalf("train owners asked %d times, want once per project (2)", len(calls))
	}
	want := []struct {
		project  ids.ProjectID
		entries  []string
		segments []string
	}{{"p1", []string{"7"}, []string{"s"}}, {"p2", []string{"7"}, []string{}}}
	for i, w := range want {
		if p.train.projects[i] != w.project || len(calls[i].Args) != 2 ||
			!slices.Equal(calls[i].Args[0], w.entries) || !slices.Equal(calls[i].Args[1], w.segments) {
			t.Errorf("call %d = project %q, %q; want project %q, %q", i, p.train.projects[i], calls[i].Args, w.project, [][]string{w.entries, w.segments})
		}
	}
}

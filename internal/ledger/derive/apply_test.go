package derive

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// applyRefs names the records of applyBook that the cases write to.
type applyRefs struct {
	cause, caused, deleted, returned, landed, sized ledger.EventRecord
	live                                            ledger.ConstraintKey
	hold                                            ids.HoldID
	submission                                      ids.SubmissionID
	decision                                        ids.DecisionID
	pending                                         ids.PendingID
}

// applyBook builds the same Book on every call: task-t, unit-u and work-w
// with records of every kind and every optional part set somewhere.
func applyBook() (*model.Book, applyRefs) {
	f := newFixture()
	var r applyRefs
	task := f.task("task-t")
	unit := f.unit("unit-u", task)
	f.workItem("work-w", unit)
	f.book.Items[unit].Unit.IntroducedBy = &ledger.IntroducedBy{Units: []ids.ItemID{"unit-x"}}

	r.cause = f.event(task, ledger.NoMoreUnits{})
	r.caused = f.event(task, ledger.VerificationPassed{Grounds: "all units landed"})
	eventIn(f.book, r.caused).By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: r.cause.ID}
	r.deleted = f.event(unit, ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "42", Link: "https://example.com/42"}})
	f.deleteEvent(r.deleted)
	eventIn(f.book, r.deleted).Corrections = []ledger.CorrectionRecord{{
		At: f.tick(), By: fixtureEngine, Reason: "wrong reason",
		Event: &ledger.EventFix{Reason: ptr("old"), Cause: &ledger.Cause{}, IssueTexts: map[string]string{}},
	}}
	r.returned = f.event(unit, ledger.Returned{
		Submission: "submission-1", ReturnKind: ledger.ReturnKindReview, Issues: reviewIssues("i1", "i2"),
	})
	r.landed = f.event(unit, ledger.Landed{Base: "b1", Tip: "t1"})
	r.sized = f.event("work-w", ledger.Landed{Base: "b0", Tip: "t0", Size: &ledger.ChangeSize{Files: 1}})

	r.live = dependency(unit, "unit-v", ledger.UntilLanded, ledger.BlocksStart)
	f.constraint(r.live, "needs the schema")
	f.removeConstraint(r.live)
	f.constraint(r.live, "needs the schema again")

	r.hold = f.hold(unit)
	h := f.book.Holds[r.hold]
	h.Counterpart, h.Awaiting = "unit-v", ledger.HoldAwaiting{Change: "schema-landed"}
	f.book.Holds[r.hold] = h
	f.release(f.hold(task))

	f.plan(unit, 1)
	f.book.PlanVersions[unit][0].Credentials = []string{"deploy-key"}
	r.submission = "submission-1"
	f.submit(unit, r.submission, 1)
	s := f.book.Submissions[r.submission]
	s.Commits, s.Size = &ledger.CommitRange{Base: "b1", Tip: "t1"}, &ledger.ChangeSize{Files: 2}
	s.Evidence, s.Report, s.Export = &ledger.Artifact{Path: "e"}, &ledger.Artifact{Path: "r"}, &ledger.Artifact{Path: "x"}
	f.book.Submissions[r.submission] = s

	r.decision = f.decision(unit, "i1")
	d := f.book.Decisions[r.decision]
	d.Options, d.Basis = []string{"accept", "reject"}, &ledger.Basis{Grant: "grant-1"}
	d.Corrections = []ledger.CorrectionRecord{{At: f.tick(), By: fixtureEngine, Reason: "typo", Decision: &ledger.DecisionFix{
		Question: ptr("q"), Options: []string{}, Choice: ptr("c"), Rationale: ptr("r"), Undo: ptr("u"), Basis: &ledger.Basis{},
	}}}
	f.book.Decisions[r.decision] = d

	r.pending = "pending-1"
	f.book.Pendings[r.pending] = ledger.PendingRecord{
		ID: r.pending, Subject: ledger.PendingSubject{Project: fixtureProject, Item: unit},
		Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsItem, Question: "which schema",
		Options: []string{"a", "b"}, RaisedAt: f.tick(),
	}
	f.book.Pendings["pending-2"] = ledger.PendingRecord{
		ID: "pending-2", Subject: ledger.PendingSubject{Project: fixtureProject}, Kind: ledger.PendingKindBlocker,
		Notes:     []ledger.PendingNote{{At: f.tick(), Text: "asked"}},
		Answer:    &ledger.PendingAnswer{At: f.tick(), Text: "yes"},
		Withdrawn: &ledger.Removal{At: f.tick(), Reason: "moot"},
	}
	return f.book, r
}

func ptr[T any](v T) *T { return &v }

func eventIn(b *model.Book, e ledger.EventRecord) *ledger.EventRecord {
	for i := range b.Events[e.Item] {
		if b.Events[e.Item][i].ID == e.ID {
			return &b.Events[e.Item][i]
		}
	}
	panic(fmt.Sprintf("no event %s of %s", e.ID, e.Item))
}

func liveIn(b *model.Book, k ledger.ConstraintKey) *ledger.ConstraintRecord {
	for i := range b.Constraints {
		if c := &b.Constraints[i]; c.Key == k && c.Removed == nil {
			return c
		}
	}
	panic(fmt.Sprintf("no live constraint %+v", k))
}

// applyCase is a write with one field of model.Writes set, the Book Apply
// gives as an edit of applyBook, and what ChangedItems gives.
type applyCase struct {
	field   string
	w       model.Writes
	want    func(b *model.Book)
	changed []ids.ItemID
}

func applyCases(r applyRefs) []applyCase {
	at := fixtureBase.Add(24 * time.Hour)
	rem := ledger.Removal{At: at, By: fixtureEngine, Reason: "done"}
	del := ledger.Deletion{At: at, By: fixtureEngine, Reason: "registered twice"}
	size := ledger.ChangeSize{Files: 3, CodeAdded: 40}
	newItem := ledger.ItemRecord{
		ID: "work-n", Kind: ledger.ItemWorkItem, Project: fixtureProject, Parent: "unit-u", Title: "new",
		CreatedAt: at, CreatedBy: fixtureEngine, WorkItem: &ledger.WorkItemFields{Number: "W2"},
	}
	late := ledger.EventRecord{ID: "event-late", Item: "unit-u", Seq: 101, Kind: ledger.EventCompleted, Payload: ledger.Completed{}}
	early := ledger.EventRecord{
		ID: "event-early", Item: "unit-u", Seq: 100, Kind: ledger.EventStarted, Payload: ledger.Started{},
		By: ledger.By{Cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: r.deleted.ID}},
	}
	waitRec := ledger.ConstraintRecord{Key: wait("unit-u", "unit-v"), Reason: "shares a table", RegisteredAt: at}
	newHold := ledger.HoldRecord{ID: "hold-new", Item: "task-t", Reason: "waiting-for-user", Counterpart: "unit-u"}
	version := ledger.PlanVersionRecord{Item: "unit-u", Version: 2, CopyPath: "v2.md", Credentials: []string{"key"}}
	submission := ledger.SubmissionRecord{ID: "submission-2", Unit: "unit-u", PlanVersion: 1, RegisteredAt: at}
	onItem := ledger.DecisionRecord{ID: "decision-w", Project: fixtureProject, Item: "work-w", Question: "q"}
	onProject := ledger.DecisionRecord{ID: "decision-p", Project: fixtureProject, Question: "q"}
	pendingItem := ledger.PendingRecord{ID: "pending-w", Subject: ledger.PendingSubject{Project: fixtureProject, Item: "work-w"}}
	pendingProject := ledger.PendingRecord{ID: "pending-p", Subject: ledger.PendingSubject{Project: fixtureProject}}
	note := ledger.PendingNote{At: at, Text: "asked again"}
	answer := ledger.PendingAnswer{At: at, Text: "schema a", By: fixtureEngine}
	causeFix := ledger.Cause{Kind: ledger.CauseKindEvent, Event: r.deleted.ID}
	eventRec := ledger.CorrectionRecord{At: at, Reason: "wrong cause", Event: &ledger.EventFix{Reason: ptr(""), Cause: &ledger.Cause{}}}
	issueRec := ledger.CorrectionRecord{At: at, Reason: "unclear", Event: &ledger.EventFix{IssueTexts: map[string]string{"i2": "issue i2"}}}
	decisionRec := ledger.CorrectionRecord{At: at, Reason: "typo", Decision: &ledger.DecisionFix{
		Question: ptr("are the issues valid"), Options: []string{"accept", "reject"}, Basis: &ledger.Basis{Grant: "grant-1"},
	}}
	return []applyCase{
		{field: "By", w: model.Writes{By: ledger.By{Registrant: fixtureEngine, Reason: "nothing"}}, want: func(*model.Book) {}},
		{
			field: "Items", w: model.Writes{Items: []ledger.ItemRecord{newItem}},
			want: func(b *model.Book) { b.Items[newItem.ID] = newItem }, changed: []ids.ItemID{"work-n"},
		},
		{
			field: "ItemUpdates", w: model.Writes{ItemUpdates: []model.ItemUpdate{
				{New: ledger.ItemRecord{ID: "unit-u", Title: "unit", CreatedAt: at, Unit: &ledger.UnitFields{
					Priority: ledger.PriorityHigh, Urgent: true, Theme: true, Fix: true, IntroducedBy: &ledger.IntroducedBy{Unknown: "?"},
				}}},
				{New: ledger.ItemRecord{ID: "task-t", Title: "task", Task: &ledger.TaskFields{
					Scope: "scope", DoneCriteria: "criteria", TargetBranch: "release",
				}}},
			}},
			want: func(b *model.Book) {
				t, u := b.Items["task-t"], b.Items["unit-u"]
				t.Title, t.Task.Scope, t.Task.DoneCriteria = "task", "scope", "criteria"
				u.Title, u.Unit.Priority, u.Unit.Urgent, u.Unit.Theme = "unit", ledger.PriorityHigh, true, true
				u.Unit.IntroducedBy = &ledger.IntroducedBy{Unknown: "?"}
				b.Items["task-t"], b.Items["unit-u"] = t, u
			},
			changed: []ids.ItemID{"task-t", "unit-u"},
		},
		{
			field: "Events", w: model.Writes{Events: []ledger.EventRecord{late, early}},
			want: func(b *model.Book) {
				e := early
				e.CauseDeleted = true
				b.Events["unit-u"] = append(b.Events["unit-u"], e, late)
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Deletions", w: model.Writes{Deletions: []model.EventDeletion{{Event: r.cause.ID, Deletion: del}}},
			want: func(b *model.Book) {
				eventIn(b, r.cause).Deleted = &del
				eventIn(b, r.caused).CauseDeleted = true
			},
			changed: []ids.ItemID{"task-t"},
		},
		{
			field: "Sizes", w: model.Writes{Sizes: []model.SizeWrite{{Event: r.landed.ID, New: size}}},
			want: func(b *model.Book) {
				e := eventIn(b, r.landed)
				e.Payload = ledger.Landed{Base: "b1", Tip: "t1", Size: &size}
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Constraints", w: model.Writes{Constraints: []ledger.ConstraintRecord{waitRec}},
			want:    func(b *model.Book) { b.Constraints = append(b.Constraints, waitRec) },
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "ConstraintReasons", w: model.Writes{ConstraintReasons: []model.ConstraintReason{{Key: r.live, New: "new"}}},
			want:    func(b *model.Book) { liveIn(b, r.live).Reason = "new" },
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "ConstraintRemovals", w: model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{Key: r.live, Removal: rem}}},
			want:    func(b *model.Book) { liveIn(b, r.live).Removed = &rem },
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Holds", w: model.Writes{Holds: []ledger.HoldRecord{newHold}},
			want: func(b *model.Book) { b.Holds[newHold.ID] = newHold }, changed: []ids.ItemID{"task-t"},
		},
		{
			field: "HoldUpdates", w: model.Writes{HoldUpdates: []model.HoldUpdate{
				{Hold: r.hold, New: ledger.HoldAwaiting{Pending: r.pending}},
			}},
			want: func(b *model.Book) {
				h := b.Holds[r.hold]
				h.Awaiting = ledger.HoldAwaiting{Pending: r.pending}
				b.Holds[r.hold] = h
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "HoldReleases", w: model.Writes{HoldReleases: []model.HoldRelease{{Hold: r.hold, Removal: rem}}},
			want: func(b *model.Book) {
				h := b.Holds[r.hold]
				h.Released = &rem
				b.Holds[r.hold] = h
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "PlanVersions", w: model.Writes{PlanVersions: []ledger.PlanVersionRecord{version}},
			want:    func(b *model.Book) { b.PlanVersions["unit-u"] = append(b.PlanVersions["unit-u"], version) },
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Submissions", w: model.Writes{Submissions: []ledger.SubmissionRecord{submission}},
			want: func(b *model.Book) { b.Submissions[submission.ID] = submission }, changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Repoints", w: model.Writes{Repoints: []model.Repoint{{Submission: r.submission, Old: 1, New: 2, Reason: "v2"}}},
			want: func(b *model.Book) {
				s := b.Submissions[r.submission]
				s.PlanVersion = 2
				b.Submissions[r.submission] = s
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Decisions", w: model.Writes{Decisions: []ledger.DecisionRecord{onItem, onProject}},
			want:    func(b *model.Book) { b.Decisions[onItem.ID], b.Decisions[onProject.ID] = onItem, onProject },
			changed: []ids.ItemID{"work-w"},
		},
		{
			field: "Corrections", w: model.Writes{Corrections: []model.CorrectionWrite{
				{Event: r.caused.ID, Record: eventRec, NewEvent: &ledger.EventFix{Reason: ptr("fixed"), Cause: &causeFix}},
				{Event: r.returned.ID, Record: issueRec, NewEvent: &ledger.EventFix{IssueTexts: map[string]string{"i2": "clear"}}},
				{Decision: r.decision, Record: decisionRec, NewDecision: &ledger.DecisionFix{
					Question: ptr("new question"), Options: []string{}, Basis: &ledger.Basis{},
				}},
			}},
			want: func(b *model.Book) {
				e := eventIn(b, r.caused)
				e.By.Reason, e.By.Cause, e.CauseDeleted = "fixed", causeFix, true
				e.Corrections = append(e.Corrections, eventRec)
				e = eventIn(b, r.returned)
				e.Payload.(ledger.Returned).Issues[1].Text = "clear"
				e.Corrections = append(e.Corrections, issueRec)
				d := b.Decisions[r.decision]
				d.Question, d.Options, d.Basis = "new question", []string{}, nil
				d.Corrections = append(d.Corrections, decisionRec)
				b.Decisions[r.decision] = d
			},
			changed: []ids.ItemID{"task-t", "unit-u"},
		},
		{
			field: "Pendings", w: model.Writes{Pendings: []ledger.PendingRecord{pendingItem, pendingProject}},
			want: func(b *model.Book) {
				b.Pendings[pendingItem.ID], b.Pendings[pendingProject.ID] = pendingItem, pendingProject
			},
			changed: []ids.ItemID{"work-w"},
		},
		{
			field: "PendingNotes", w: model.Writes{PendingNotes: []model.PendingNoteWrite{{Pending: r.pending, Note: note}}},
			want: func(b *model.Book) {
				p := b.Pendings[r.pending]
				p.Notes = append(p.Notes, note)
				b.Pendings[r.pending] = p
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "PendingAnswers", w: model.Writes{PendingAnswers: []model.PendingAnswerWrite{{Pending: r.pending, Answer: answer}}},
			want: func(b *model.Book) {
				p := b.Pendings[r.pending]
				p.Answer = &answer
				b.Pendings[r.pending] = p
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "PendingWithdrawals", w: model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{Pending: r.pending, Removal: rem}}},
			want: func(b *model.Book) {
				p := b.Pendings[r.pending]
				p.Withdrawn = &rem
				b.Pendings[r.pending] = p
			},
			changed: []ids.ItemID{"unit-u"},
		},
		{
			field: "Duplicate", w: model.Writes{
				Duplicate: ledger.RecordRef{Kind: ledger.RecordKindEvent, ID: string(r.cause.ID)},
				Items:     []ledger.ItemRecord{newItem}, Deletions: []model.EventDeletion{{Event: r.cause.ID}},
			},
			want: func(*model.Book) {},
		},
	}
}

// checkCasesCoverWrites fails unless the cases are one per field of
// model.Writes, in declaration order, each setting only its field.
func checkCasesCoverWrites(t *testing.T, cases []applyCase) {
	t.Helper()
	typ := reflect.TypeFor[model.Writes]()
	var fields, names []string
	for i := range typ.NumField() {
		fields = append(fields, typ.Field(i).Name)
	}
	for _, c := range cases {
		names = append(names, c.field)
		v := reflect.ValueOf(c.w)
		for i := range v.NumField() {
			if f := typ.Field(i).Name; f != c.field && c.field != "Duplicate" && !v.Field(i).IsZero() {
				t.Errorf("case %s also sets %s", c.field, f)
			}
		}
	}
	if !slices.Equal(names, fields) {
		t.Errorf("cases are %v; want one per field of model.Writes: %v", names, fields)
	}
}

// bookDiff names the fields and keys at which two Books differ.
func bookDiff(got, want *model.Book) string {
	var out []string
	g, w := reflect.ValueOf(got).Elem(), reflect.ValueOf(want).Elem()
	for i := range g.NumField() {
		gf, wf, name := g.Field(i), w.Field(i), g.Type().Field(i).Name
		if reflect.DeepEqual(gf.Interface(), wf.Interface()) {
			continue
		}
		if gf.Kind() != reflect.Map {
			out = append(out, fmt.Sprintf("%s: %+v, want %+v", name, gf, wf))
			continue
		}
		keys := map[string]reflect.Value{}
		for _, k := range append(gf.MapKeys(), wf.MapKeys()...) {
			keys[k.String()] = k
		}
		for _, k := range slices.Sorted(maps.Keys(keys)) {
			gv, wv := gf.MapIndex(keys[k]), wf.MapIndex(keys[k])
			if !gv.IsValid() || !wv.IsValid() || !reflect.DeepEqual(gv.Interface(), wv.Interface()) {
				out = append(out, fmt.Sprintf("%s[%s]: %+v, want %+v", name, k, gv, wv))
			}
		}
	}
	return strings.Join(out, "\n")
}

// TestApplyEveryWrite checks the record each field of model.Writes stores and
// that nothing else in the Book changes.
func TestApplyEveryWrite(t *testing.T) {
	_, r := applyBook()
	cases := applyCases(r)
	checkCasesCoverWrites(t, cases)
	for _, c := range cases {
		b, _ := applyBook()
		want, _ := applyBook()
		c.want(want)
		got, err := Apply(b, c.w)
		if err != nil {
			t.Errorf("%s: Apply: %v", c.field, err)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Apply differs:\n%s", c.field, bookDiff(got, want))
		}
	}
}

// addresses records the pointers, maps and slice arrays reachable from v.
func addresses(v reflect.Value, path string, seen map[uintptr]string) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Map:
		if v.IsNil() {
			return
		}
		seen[v.Pointer()] = path
		if v.Kind() == reflect.Pointer {
			addresses(v.Elem(), path, seen)
			return
		}
		for it := v.MapRange(); it.Next(); {
			addresses(it.Value(), fmt.Sprintf("%s[%v]", path, it.Key()), seen)
		}
	case reflect.Slice:
		if v.Cap() > 0 {
			seen[v.Pointer()] = path
		}
		for i := range v.Len() {
			addresses(v.Index(i), fmt.Sprintf("%s[%d]", path, i), seen)
		}
	case reflect.Interface:
		if !v.IsNil() {
			addresses(v.Elem(), path, seen)
		}
	case reflect.Struct:
		if v.Type() == reflect.TypeFor[time.Time]() {
			return
		}
		for i := range v.NumField() {
			addresses(v.Field(i), path+"."+v.Type().Field(i).Name, seen)
		}
	default:
	}
}

// shared returns a path in got whose memory is also reachable from in.
func shared(got, in any) (string, bool) {
	theirs, ours := map[uintptr]string{}, map[uintptr]string{}
	addresses(reflect.ValueOf(in), "", theirs)
	addresses(reflect.ValueOf(got), "", ours)
	for _, p := range slices.Sorted(maps.Keys(ours)) {
		if _, ok := theirs[p]; ok {
			return ours[p], true
		}
	}
	return "", false
}

// TestApplyLeavesInputUnchanged checks that Apply modifies neither the Book
// nor the write and that its result shares no memory with either.
func TestApplyLeavesInputUnchanged(t *testing.T) {
	var fields []string
	for i := range reflect.TypeFor[model.Book]().NumField() {
		fields = append(fields, reflect.TypeFor[model.Book]().Field(i).Name)
	}
	if copied := []string{
		"Items", "Events", "Constraints", "Holds", "PlanVersions", "Submissions", "Decisions", "Pendings", "Projects",
	}; !slices.Equal(fields, copied) {
		t.Errorf("model.Book has fields %v; cloneBook copies %v", fields, copied)
	}
	_, r := applyBook()
	fresh := applyCases(r)
	for i, c := range applyCases(r) {
		b, _ := applyBook()
		got, err := Apply(b, c.w)
		if err != nil {
			t.Errorf("%s: Apply: %v", c.field, err)
			continue
		}
		if before, _ := applyBook(); !reflect.DeepEqual(b, before) {
			t.Errorf("%s: Apply modified the Book:\n%s", c.field, bookDiff(b, before))
		}
		if !reflect.DeepEqual(c.w, fresh[i].w) {
			t.Errorf("%s: Apply modified the write", c.field)
		}
		if path, ok := shared(got, b); ok {
			t.Errorf("%s: the result shares %s with the Book", c.field, path)
		}
		if path, ok := shared(got, c.w); ok {
			t.Errorf("%s: the result shares %s with the write", c.field, path)
		}
	}
}

// TestApplyIncomplete checks that a row updating a record the Book lacks
// returns ErrIncomplete naming that record.
func TestApplyIncomplete(t *testing.T) {
	_, r := applyBook()
	gone := dependency("unit-u", "unit-v", ledger.UntilLanded, ledger.BlocksPlan)
	cases := []struct {
		name, record string
		w            model.Writes
	}{
		{"item update", `item "item-gone"`, model.Writes{ItemUpdates: []model.ItemUpdate{{New: ledger.ItemRecord{ID: "item-gone"}}}}},
		{"deletion", `event "event-gone"`, model.Writes{Deletions: []model.EventDeletion{{Event: "event-gone"}}}},
		{"size", `event "event-gone"`, model.Writes{Sizes: []model.SizeWrite{{Event: "event-gone"}}}},
		{"reason", `constraint "unit-u/unit-v/landed/plan"`, model.Writes{ConstraintReasons: []model.ConstraintReason{{Key: gone}}}},
		{
			"removal of a removed constraint", `constraint "unit-u/unit-v/landed/start"`,
			model.Writes{ConstraintRemovals: []model.ConstraintRemoval{{Key: r.live}, {Key: r.live}}},
		},
		{"hold update", `hold "hold-gone"`, model.Writes{HoldUpdates: []model.HoldUpdate{{Hold: "hold-gone"}}}},
		{"hold release", `hold "hold-gone"`, model.Writes{HoldReleases: []model.HoldRelease{{Hold: "hold-gone"}}}},
		{"repoint", `submission "submission-gone"`, model.Writes{Repoints: []model.Repoint{{Submission: "submission-gone"}}}},
		{"event correction", `event "event-gone"`, model.Writes{Corrections: []model.CorrectionWrite{{Event: "event-gone"}}}},
		{
			"decision correction", `decision "decision-gone"`,
			model.Writes{Corrections: []model.CorrectionWrite{{Decision: "decision-gone"}}},
		},
		{"note", `pending "pending-gone"`, model.Writes{PendingNotes: []model.PendingNoteWrite{{Pending: "pending-gone"}}}},
		{"answer", `pending "pending-gone"`, model.Writes{PendingAnswers: []model.PendingAnswerWrite{{Pending: "pending-gone"}}}},
		{
			"withdrawal", `pending "pending-gone"`,
			model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{Pending: "pending-gone"}}},
		},
	}
	for _, c := range cases {
		b, _ := applyBook()
		got, err := Apply(b, c.w)
		if got != nil || !errors.Is(err, ErrIncomplete) || !strings.Contains(err.Error(), c.record) {
			t.Errorf("%s: Apply = %t, %v; want ErrIncomplete naming %s", c.name, got != nil, err, c.record)
		}
	}
}

// TestApplyRefusesDefects checks that rows the tables would refuse return an
// error other than ErrIncomplete.
func TestApplyRefusesDefects(t *testing.T) {
	_, r := applyBook()
	texts := func(e ledger.EventRecord, id string) model.CorrectionWrite {
		return model.CorrectionWrite{Event: e.ID, NewEvent: &ledger.EventFix{IssueTexts: map[string]string{id: "text"}}}
	}
	cases := []struct {
		name string
		w    model.Writes
	}{
		{"second deletion", model.Writes{Deletions: []model.EventDeletion{{Event: r.deleted.ID}}}},
		{"second size", model.Writes{Sizes: []model.SizeWrite{{Event: r.sized.ID}}}},
		{"size of another kind", model.Writes{Sizes: []model.SizeWrite{{Event: r.returned.ID}}}},
		{"second unremoved constraint", model.Writes{Constraints: []ledger.ConstraintRecord{{Key: r.live}}}},
		{"correction of nothing", model.Writes{Corrections: []model.CorrectionWrite{{}}}},
		{"correction of both", model.Writes{Corrections: []model.CorrectionWrite{{Event: r.cause.ID, Decision: r.decision}}}},
		{"issue texts of another kind", model.Writes{Corrections: []model.CorrectionWrite{texts(r.cause, "i1")}}},
		{"unknown issue", model.Writes{Corrections: []model.CorrectionWrite{texts(r.returned, "i9")}}},
	}
	for _, c := range cases {
		b, _ := applyBook()
		if got, err := Apply(b, c.w); got != nil || err == nil || errors.Is(err, ErrIncomplete) {
			t.Errorf("%s: Apply = %t, %v; want an error other than ErrIncomplete", c.name, got != nil, err)
		}
	}
}

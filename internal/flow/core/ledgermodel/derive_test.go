package ledgermodel

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func tm(minute int) time.Time { return t0.Add(time.Duration(minute) * time.Minute) }

func ptr[T any](v T) *T { return &v }

// book builds a ledger's records by hand, each at the book's clock.
type book struct {
	l   *Ledger
	now time.Time
}

func newBook() *book { return &book{l: New(), now: t0} }

func (b *book) at(minute int) *book {
	b.now = tm(minute)
	return b
}

// add registers rec, in project p unless it names one, with its created event.
func (b *book) add(rec item) {
	if rec.Project == "" {
		rec.Project = "p"
	}
	b.l.items[rec.ID] = rec
	b.event(rec.ID, event{Kind: port.EventCreated})
}

func (b *book) task(id ids.ItemID)       { b.add(item{ID: id, Kind: port.ItemKindTask}) }
func (b *book) unit(id, task ids.ItemID) { b.add(item{ID: id, Kind: port.ItemKindUnit, Parent: task}) }

func (b *book) work(id, unit ids.ItemID) {
	b.add(item{ID: id, Kind: port.ItemKindWorkItem, Parent: unit})
}
func (b *book) decide(d decision)           { b.l.decisions = append(b.l.decisions, d) }
func (b *book) hold(h port.Hold)            { b.l.holds = append(b.l.holds, h) }
func (b *book) pending(p port.PendingValue) { b.l.pendings = append(b.l.pendings, p) }

func (b *book) event(id ids.ItemID, e event) ids.EventID {
	e.Seq, e.At = b.l.next(), b.now
	e.ID = ids.EventID(fmt.Sprintf("e%d", e.Seq))
	if e.Payload != nil {
		e.Kind = e.Payload.Kind()
	}
	b.l.events[id] = append(b.l.events[id], e)
	return e.ID
}

// ev records the payloads in order and returns the last event's id.
func (b *book) ev(id ids.ItemID, payloads ...port.EventPayload) ids.EventID {
	var last ids.EventID
	for _, p := range payloads {
		last = b.event(id, event{Payload: p})
	}
	return last
}

func (b *book) del(id ids.ItemID, e ids.EventID) {
	for i := range b.l.events[id] {
		if b.l.events[id][i].ID == e {
			b.l.events[id][i].Deleted = true
		}
	}
}

func (b *book) plan(id ids.ItemID, version int) ids.EventID {
	b.l.versions[id] = append(b.l.versions[id], port.PlanVersion{
		Version: version, Digest: fmt.Sprintf("d%d", version), RegisteredAt: b.now,
	})
	return b.event(id, event{Kind: port.EventPlanRegistered, Version: version})
}

func (b *book) activate(id ids.ItemID, version int) { b.ev(id, port.PlanActivated{Version: version}) }

func (b *book) submit(unit ids.ItemID, s ids.SubmissionID) ids.EventID {
	b.l.submissions[s] = port.Submission{ID: s, PlanVersion: 1, RegisteredAt: b.now}
	return b.event(unit, event{Kind: port.EventSubmitted, Submission: s})
}

func (b *book) approve(unit ids.ItemID, s ids.SubmissionID) ids.EventID {
	return b.event(unit, event{Payload: port.Approved{Submission: s}, Approval: ids.ApprovalID("a-" + s)})
}

func (b *book) ret(unit ids.ItemID, s ids.SubmissionID, kind port.ReturnKind, issues ...string) ids.EventID {
	return b.ev(unit, port.Returned{Submission: s, ReturnKind: kind, Issues: reviewIssues(issues...)})
}

// happen records events of the given kinds on id; a submitted, returned or
// approved event names submission s.
func (b *book) happen(id ids.ItemID, kinds ...port.EventKind) ids.EventID {
	var last ids.EventID
	for _, k := range kinds {
		switch k {
		case port.EventSubmitted:
			last = b.submit(id, "s")
		case port.EventReturned:
			last = b.ret(id, "s", port.ReturnKindReview, "i")
		case port.EventApproved:
			last = b.approve(id, "s")
		default:
			last = b.ev(id, port.PayloadFor(k))
		}
	}
	return last
}

func (b *book) constrain(d port.Dependency) {
	b.l.constraints = append(b.l.constraints, constraint{Dependency: d, Reason: "r", RegisteredAt: b.now})
}

func (b *book) remove(d port.Dependency) {
	for i, c := range b.l.constraints {
		if c.Dependency == d && c.RemovedSeq == 0 {
			b.l.constraints[i].RemovedSeq, b.l.constraints[i].RemovedAt = b.l.next(), b.now
		}
	}
}

func (b *book) unitValues(t *testing.T, id ids.ItemID) port.UnitValues {
	t.Helper()
	v, err := b.l.unitValues(id)
	if err != nil {
		t.Fatalf("unitValues(%s): %v", id, err)
	}
	return v
}

func (b *book) taskValues(t *testing.T, id ids.ItemID) port.TaskValues {
	t.Helper()
	v, err := b.l.taskValues(id)
	if err != nil {
		t.Fatalf("taskValues(%s): %v", id, err)
	}
	return v
}

func dep(waiting, on ids.ItemID, until port.Until, blocks port.Blocks) port.Dependency {
	return port.Dependency{
		Kind: port.ConstraintKindDependency, Waiting: waiting, Counterpart: on, Until: until, Blocks: blocks,
	}
}

func wait(waiting, on ids.ItemID) port.Dependency {
	return port.Dependency{Kind: port.ConstraintKindWait, Waiting: waiting, Counterpart: on}
}

func reviewIssues(issues ...string) []port.ReviewIssue {
	var out []port.ReviewIssue
	for _, id := range issues {
		out = append(out, port.ReviewIssue{ID: id, Owner: port.IssueOwnerImplementation, Text: "text " + id})
	}
	return out
}

func issueIDs(issues []port.ReviewIssue) []string {
	var out []string
	for _, i := range issues {
		out = append(out, i.ID)
	}
	return out
}

// TestUnitStatusAndAttributes checks that a unit's status and issue come from
// its latest live events and its attributes from its record.
func TestUnitStatusAndAttributes(t *testing.T) {
	b := newBook()
	b.task("t")
	introduced := &port.IntroducedBy{Unknown: "not traced"}
	b.add(item{
		ID: "u", Kind: port.ItemKindUnit, Project: "q", Parent: "t", Title: "U",
		Priority: port.PriorityHigh, Urgent: true, Theme: true, Fix: true, IntroducedBy: introduced,
	})
	b.at(1).ev("u", port.IssueLinked{Issue: port.IssueRef{Ref: "#1"}})
	b.at(2).ev("u", port.Started{})
	b.at(3).ev("u", port.IssueLinked{Issue: port.IssueRef{Ref: "#2", URL: "https://x/2"}})
	b.del("u", b.at(4).ev("u", port.Cancelled{}))

	want := port.UnitValues{
		ID: "u", Project: "q", Task: "t", Title: "U", Priority: port.PriorityHigh,
		Urgent: true, Theme: true, Fix: true, IntroducedBy: introduced,
		Status: port.StatusStarted, StatusSince: tm(2), Issue: &port.IssueRef{Ref: "#2", URL: "https://x/2"},
	}
	if got := b.unitValues(t, "u"); !reflect.DeepEqual(got, want) {
		t.Fatalf("unitValues = %+v, want %+v", got, want)
	}
}

// TestPlanVersionStates checks the state of each plan version and the current
// version against the plan events.
func TestPlanVersionStates(t *testing.T) {
	const (
		pending     = port.PlanVersionStatePending
		current     = port.PlanVersionStateCurrent
		failed      = port.PlanVersionStateFailed
		invalidated = port.PlanVersionStateInvalidated
	)
	cases := []struct {
		name    string
		build   func(b *book)
		states  []port.PlanVersionState
		current int
	}{
		{"registered", func(b *book) { b.plan("u", 1) }, []port.PlanVersionState{pending}, 0},
		{"activated", func(b *book) { b.plan("u", 1); b.activate("u", 1) }, []port.PlanVersionState{current}, 1},
		{"newer pending", func(b *book) {
			b.plan("u", 1)
			b.activate("u", 1)
			b.plan("u", 2)
		}, []port.PlanVersionState{current, pending}, 1},
		{"newer failed", func(b *book) {
			b.plan("u", 1)
			b.activate("u", 1)
			b.plan("u", 2)
			b.ev("u", port.PlanFailed{Version: 2, Failure: port.PlanFailureValidation})
		}, []port.PlanVersionState{current, failed}, 1},
		{"newer activated", func(b *book) {
			b.plan("u", 1)
			b.activate("u", 1)
			b.plan("u", 2)
			b.activate("u", 2)
		}, []port.PlanVersionState{invalidated, current}, 2},
		{"current invalidated", func(b *book) {
			b.plan("u", 1)
			b.activate("u", 1)
			b.ev("u", port.PlanInvalidated{Version: 1, Invalidation: port.PlanInvalidationWithdrawn})
		}, []port.PlanVersionState{invalidated}, 0},
		{"failed then activated", func(b *book) {
			b.plan("u", 1)
			b.ev("u", port.PlanFailed{Version: 1, Failure: port.PlanFailureComparison})
			b.activate("u", 1)
		}, []port.PlanVersionState{current}, 1},
		{"older superseded", func(b *book) { b.plan("u", 1); b.plan("u", 2) }, []port.PlanVersionState{invalidated, pending}, 0},
		{"registration deleted", func(b *book) { b.plan("u", 1); b.del("u", b.plan("u", 2)) }, []port.PlanVersionState{pending}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := newBook()
			b.task("t")
			b.unit("u", "t")
			c.build(b)
			v := b.unitValues(t, "u")
			var states []port.PlanVersionState
			for i, pv := range v.Versions {
				states = append(states, pv.State)
				if pv.Version != i+1 || pv.Digest != fmt.Sprintf("d%d", i+1) {
					t.Errorf("Versions[%d] = %+v, want version %d with its record", i, pv, i+1)
				}
			}
			if !reflect.DeepEqual(states, c.states) || v.Current != c.current {
				t.Fatalf("states %v current %d, want %v current %d", states, v.Current, c.states, c.current)
			}
		})
	}
}

// TestReviewValues checks the valid submission, the valid approval, the open
// review issues and whether the unit is on the train against its events.
func TestReviewValues(t *testing.T) {
	review, reReview := port.ReturnKindReview, port.ReturnKindReReview
	cases := []struct {
		name     string
		build    func(b *book)
		valid    ids.SubmissionID
		approved ids.SubmissionID
		open     []string
		onTrain  bool
	}{
		{"submitted", func(b *book) { b.submit("u", "s1") }, "s1", "", nil, false},
		{"returned", func(b *book) { b.submit("u", "s1"); b.ret("u", "s1", review, "i1", "i2") }, "", "", []string{"i1", "i2"}, false},
		{"issue rejected", func(b *book) {
			b.submit("u", "s1")
			b.ret("u", "s1", review, "i1", "i2")
			b.decide(decision{Item: "u", RejectedIssues: []string{"i1"}})
			b.decide(decision{Item: "v", RejectedIssues: []string{"i2"}})
		}, "", "", []string{"i2"}, false},
		{"approved after return", func(b *book) {
			b.submit("u", "s1")
			b.ret("u", "s1", review, "i1")
			b.approve("u", "s1")
		}, "s1", "s1", nil, false},
		{"re-review return", func(b *book) {
			b.submit("u", "s1")
			b.approve("u", "s1")
			b.ret("u", "s1", reReview, "i3")
		}, "s1", "s1", []string{"i3"}, false},
		{"reworked after re-review", func(b *book) {
			b.submit("u", "s1")
			b.approve("u", "s1")
			b.ret("u", "s1", reReview, "i3")
			b.ev("u", port.Reworked{})
		}, "", "", []string{"i3"}, false},
		{"resubmitted", func(b *book) {
			b.submit("u", "s1")
			b.ret("u", "s1", review, "i1")
			b.submit("u", "s2")
		}, "s2", "", nil, false},
		{"boarded", func(b *book) {
			b.submit("u", "s1")
			b.approve("u", "s1")
			b.ev("u", port.Boarded{Segment: "g"})
		}, "s1", "s1", nil, true},
		{"voided", func(b *book) {
			b.submit("u", "s1")
			b.approve("u", "s1")
			b.ev("u", port.Boarded{Segment: "g"}, port.Voided{Segment: "g"})
		}, "s1", "s1", nil, false},
		{"landed", func(b *book) {
			b.submit("u", "s1")
			b.approve("u", "s1")
			b.ev("u", port.Boarded{Segment: "g"}, port.Landed{})
		}, "s1", "s1", nil, false},
		{"cancelled", func(b *book) {
			b.submit("u", "s1")
			b.approve("u", "s1")
			b.ev("u", port.Cancelled{})
		}, "", "", nil, false},
		{"approval deleted", func(b *book) {
			b.submit("u", "s1")
			b.ret("u", "s1", review, "i1")
			b.del("u", b.approve("u", "s1"))
		}, "", "", []string{"i1"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := newBook()
			b.task("t")
			b.unit("u", "t")
			b.at(1)
			c.build(b)
			v := b.unitValues(t, "u")
			var approved ids.SubmissionID
			if a := v.ValidApproval; a != nil {
				approved = a.Submission
				if a.ID != ids.ApprovalID("a-"+a.Submission) || !a.At.Equal(tm(1)) {
					t.Errorf("ValidApproval = %+v, want the approved event's approval and time", *a)
				}
			}
			if v.ValidSubmission != c.valid || approved != c.approved ||
				!reflect.DeepEqual(issueIDs(v.OpenIssues), c.open) || v.OnTrain != c.onTrain {
				t.Fatalf("valid %q approved %q open %v onTrain %v, want %q %q %v %v",
					v.ValidSubmission, approved, issueIDs(v.OpenIssues), v.OnTrain, c.valid, c.approved, c.open, c.onTrain)
			}
		})
	}
}

// TestSubmissionsAndReturns checks that every submission is listed with its
// approvals, a deleted one marked, and that only returns of submissions not
// deleted are listed.
func TestSubmissionsAndReturns(t *testing.T) {
	b := newBook()
	b.task("t")
	b.unit("u", "t")
	s1 := b.at(1).submit("u", "s1")
	b.at(2).ret("u", "s1", port.ReturnKindReview, "i1")
	b.del("u", s1)
	b.at(3).submit("u", "s2")
	r2 := b.at(4).ret("u", "s2", port.ReturnKindReview, "i2")
	b.at(5).approve("u", "s2")

	v := b.unitValues(t, "u")
	subs := []port.Submission{
		{ID: "s1", PlanVersion: 1, RegisteredAt: tm(1), Deleted: true},
		{ID: "s2", PlanVersion: 1, RegisteredAt: tm(3), Approvals: []port.Approval{{ID: "a-s2", Submission: "s2", At: tm(5)}}},
	}
	if !reflect.DeepEqual(v.Submissions, subs) {
		t.Errorf("Submissions = %+v, want %+v", v.Submissions, subs)
	}
	returns := []port.Return{{Event: r2, Submission: "s2", At: tm(4), Kind: port.ReturnKindReview, Issues: reviewIssues("i2")}}
	if !reflect.DeepEqual(v.Returns, returns) {
		t.Errorf("Returns = %+v, want %+v", v.Returns, returns)
	}
}

// TestConstraintValue checks the value of a dependency or wait, and the time
// it was met, against its counterpart's events for every step it can wait
// for.
func TestConstraintValue(t *testing.T) {
	const (
		met      = port.ConstraintValueMet
		notMet   = port.ConstraintValueNotMet
		neverMet = port.ConstraintValueNeverMet
		unit     = port.ItemKindUnit
		work     = port.ItemKindWorkItem
		task     = port.ItemKindTask
	)
	type E = []port.EventKind
	var (
		started, submitted, returned = port.EventStarted, port.EventSubmitted, port.EventReturned
		approved, reworked, boarded  = port.EventApproved, port.EventReworked, port.EventBoarded
		voided, unboarded, landed    = port.EventVoided, port.EventUnboarded, port.EventLanded
		completed, cancelled         = port.EventCompleted, port.EventCancelled
		reopened                     = port.EventReopened
	)
	cases := []struct {
		kind       port.ItemKind
		until      port.Until
		unitEvents E
		events     E
		want       port.ConstraintValue
		// metAt is the minute of the event that meets the constraint.
		metAt int
	}{
		{unit, port.UntilStarted, nil, nil, notMet, 0},
		{unit, port.UntilStarted, nil, E{started}, met, 1},
		{unit, port.UntilStarted, nil, E{started, cancelled}, neverMet, 0},
		{unit, port.UntilSubmitted, nil, E{submitted}, met, 1},
		{unit, port.UntilSubmitted, nil, E{submitted, approved}, met, 2},
		{unit, port.UntilSubmitted, nil, E{submitted, returned}, notMet, 0},
		{unit, port.UntilSubmitted, nil, E{submitted, returned, approved}, met, 3},
		{unit, port.UntilSubmitted, nil, E{submitted, reworked}, notMet, 0},
		{unit, port.UntilSubmitted, nil, E{submitted, cancelled}, neverMet, 0},
		{unit, port.UntilApproved, nil, E{submitted}, notMet, 0},
		{unit, port.UntilApproved, nil, E{submitted, approved}, met, 2},
		{unit, port.UntilApproved, nil, E{approved, returned}, notMet, 0},
		{unit, port.UntilApproved, nil, E{approved, reworked}, notMet, 0},
		{unit, port.UntilApproved, nil, E{approved, cancelled}, neverMet, 0},
		{unit, port.UntilBoarded, nil, E{boarded}, met, 1},
		{unit, port.UntilBoarded, nil, E{boarded, voided}, notMet, 0},
		{unit, port.UntilBoarded, nil, E{boarded, unboarded}, notMet, 0},
		{unit, port.UntilBoarded, nil, E{boarded, returned}, notMet, 0},
		{unit, port.UntilBoarded, nil, E{boarded, voided, boarded}, met, 3},
		{unit, port.UntilBoarded, nil, E{boarded, landed}, met, 2},
		{unit, port.UntilBoarded, nil, E{landed}, met, 1},
		{unit, port.UntilLanded, nil, E{boarded}, notMet, 0},
		{unit, port.UntilLanded, nil, E{landed}, met, 1},
		{unit, port.UntilLanded, nil, E{completed}, neverMet, 0},
		{unit, port.UntilCompleted, nil, E{completed}, met, 1},
		{unit, port.UntilCompleted, nil, E{landed}, neverMet, 0},
		{work, port.UntilStarted, nil, E{started}, met, 1},
		{work, port.UntilStarted, nil, E{started, cancelled}, neverMet, 0},
		{work, port.UntilStarted, E{cancelled}, nil, neverMet, 0},
		{work, port.UntilCompleted, nil, E{completed}, met, 1},
		{work, port.UntilCompleted, nil, E{completed, started}, notMet, 0},
		{work, port.UntilCompleted, E{landed}, nil, neverMet, 0},
		{work, port.UntilCompleted, E{landed}, E{completed}, met, 2},
		{task, port.UntilCompleted, nil, E{completed}, met, 1},
		{task, port.UntilCompleted, nil, E{completed, reopened}, notMet, 0},
		{task, port.UntilCompleted, nil, E{cancelled}, neverMet, 0},
		{unit, "", nil, E{started}, notMet, 0},
		{unit, "", nil, E{landed}, met, 1},
		{unit, "", nil, E{started, completed}, met, 2},
		{unit, "", nil, E{cancelled}, neverMet, 0},
		{task, "", nil, E{completed, reopened}, notMet, 0},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s %s %v %v", c.kind, c.until, c.unitEvents, c.events), func(t *testing.T) {
			b := newBook()
			b.task("t")
			b.unit("u", "t")
			switch c.kind {
			case unit:
				b.unit("c", "t")
			case work:
				b.unit("cu", "t")
				b.work("c", "cu")
			case task:
				b.task("c")
			}
			minute := 0
			for _, k := range c.unitEvents {
				minute++
				b.at(minute).happen("cu", k)
			}
			for _, k := range c.events {
				minute++
				b.at(minute).happen("c", k)
			}
			d := wait("u", "c")
			if c.until != "" {
				d = dep("u", "c", c.until, port.BlocksStart)
			}
			got, at, err := b.l.value(d, math.MaxInt64)
			if err != nil {
				t.Fatalf("value: %v", err)
			}
			wantAt := time.Time{}
			if c.want == met {
				wantAt = tm(c.metAt)
			}
			if got != c.want || !at.Equal(wantAt) {
				t.Fatalf("value = %s at %v, want %s at %v", got, at, c.want, wantAt)
			}
		})
	}
}

// TestStartableAt checks when a unit can start against its plan versions,
// its start-limiting dependencies and waits, removed ones included, and its
// holds.
func TestStartableAt(t *testing.T) {
	ready := func(b *book) {
		b.at(1).plan("u", 1)
		b.activate("u", 1)
	}
	start := dep("u", "v", port.UntilApproved, port.BlocksStart)
	cases := []struct {
		name  string
		build func(b *book)
		// want is the minute the unit can start from, -1 when it cannot.
		want int
	}{
		{"no plan", func(*book) {}, -1},
		{"plan pending", func(b *book) { b.at(1).plan("u", 1) }, -1},
		{"current plan", ready, 1},
		{"newer version pending", func(b *book) { ready(b); b.at(2).plan("u", 2) }, -1},
		{"newer version failed", func(b *book) {
			ready(b)
			b.at(2).plan("u", 2)
			b.at(3).ev("u", port.PlanFailed{Version: 2, Failure: port.PlanFailureValidation})
		}, 3},
		{"newer version invalidated", func(b *book) {
			ready(b)
			b.at(2).plan("u", 2)
			b.at(4).ev("u", port.PlanInvalidated{Version: 2, Invalidation: port.PlanInvalidationWithdrawn})
		}, 4},
		{"start dependency not met", func(b *book) { ready(b); b.constrain(start) }, -1},
		{"start dependency met", func(b *book) {
			ready(b)
			b.constrain(start)
			b.at(5).happen("v", port.EventSubmitted, port.EventApproved)
		}, 5},
		{"meeting event deleted", func(b *book) {
			ready(b)
			b.constrain(start)
			b.del("v", b.at(5).happen("v", port.EventSubmitted, port.EventApproved))
		}, -1},
		{"board dependency not met", func(b *book) {
			ready(b)
			b.constrain(dep("u", "v", port.UntilApproved, port.BlocksBoard))
		}, 1},
		{"wait met", func(b *book) { ready(b); b.constrain(wait("u", "v")); b.at(4).happen("v", port.EventLanded) }, 4},
		{"wait not met", func(b *book) { ready(b); b.constrain(wait("u", "v")); b.at(4).happen("v", port.EventStarted) }, -1},
		{"hold placed", func(b *book) { ready(b); b.hold(port.Hold{ID: "h", Item: "u", PlacedAt: tm(2)}) }, -1},
		{"hold released", func(b *book) {
			ready(b)
			b.hold(port.Hold{ID: "h", Item: "u", PlacedAt: tm(2), ReleasedAt: ptr(tm(6))})
		}, 6},
		{"hold on another item", func(b *book) { ready(b); b.hold(port.Hold{ID: "h", Item: "v", PlacedAt: tm(2)}) }, 1},
		{"dependency removed unmet", func(b *book) { ready(b); b.constrain(start); b.at(7).remove(start) }, 7},
		{"dependency removed met", func(b *book) {
			ready(b)
			b.constrain(start)
			b.at(5).happen("v", port.EventSubmitted, port.EventApproved)
			b.at(7).remove(start)
			b.at(8).happen("v", port.EventReworked)
		}, 1},
		{"removed before the meeting event at the same instant", func(b *book) {
			ready(b)
			b.constrain(start)
			b.at(7).remove(start)
			b.happen("v", port.EventSubmitted, port.EventApproved)
		}, 7},
		{"wait cancelled unmet", func(b *book) { ready(b); b.constrain(wait("u", "v")); b.at(8).remove(wait("u", "v")) }, 8},
		{"latest of all", func(b *book) {
			ready(b)
			b.constrain(start)
			b.constrain(wait("u", "w"))
			b.at(4).happen("w", port.EventCompleted)
			b.at(5).happen("v", port.EventSubmitted, port.EventApproved)
			b.hold(port.Hold{ID: "h", Item: "u", PlacedAt: tm(2), ReleasedAt: ptr(tm(3))})
		}, 5},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := newBook()
			b.task("t")
			b.unit("u", "t")
			b.unit("v", "t")
			b.unit("w", "t")
			c.build(b)
			got := b.unitValues(t, "u").StartableAt
			switch {
			case c.want < 0 && got != nil:
				t.Fatalf("StartableAt = %v, want none", *got)
			case c.want >= 0 && (got == nil || !got.Equal(tm(c.want))):
				t.Fatalf("StartableAt = %v, want %v", got, tm(c.want))
			}
		})
	}
}

// TestTaskValues checks a task's values: its record, status, units, interface
// list versions, declaration and verification conclusions.
func TestTaskValues(t *testing.T) {
	b := newBook()
	b.add(item{
		ID: "t", Kind: port.ItemKindTask, Title: "T", Origin: port.Origin{Report: "r"},
		Scope: "scope", DoneCriteria: "done", TargetBranch: "main", Interfaces: "api",
	})
	b.at(1).unit("u2", "t")
	b.unit("u1", "t")
	b.unit("x", "other")
	b.at(2).ev("u1", port.Started{}, port.Landed{})
	b.at(3).ev("t", port.NoMoreUnits{})
	failed := b.ev("t", port.VerificationFailed{Grounds: "g1"})
	b.at(4).ev("u2", port.Cancelled{})
	passed := b.at(5).ev("t", port.VerificationPassed{Grounds: "g2"})
	b.plan("t", 1)
	b.activate("t", 1)
	b.hold(port.Hold{ID: "h", Item: "t"})
	b.pending(port.PendingValue{ID: "p", Subject: port.PendingSubject{Project: "p", Item: "t"}})

	info := func(id ids.ItemID, s port.Status) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: "p", Parent: "t", Task: "t", Unit: id, Status: s}
	}
	passedInForce := true
	want := port.TaskValues{
		ID: "t", Project: "p", Title: "T", Status: port.StatusRegistered, StatusSince: t0,
		Origin: port.Origin{Report: "r"}, Scope: "scope", DoneCriteria: "done", TargetBranch: "main", Interfaces: "api",
		Units:    []port.ItemInfo{info("u1", port.StatusLanded), info("u2", port.StatusCancelled)},
		Versions: []port.PlanVersion{{Version: 1, Digest: "d1", State: port.PlanVersionStateCurrent, RegisteredAt: tm(5)}},
		Current:  1, NoMoreUnits: true,
		Verifications: []port.Verification{
			{Event: failed, At: tm(3), Passed: false, Grounds: "g1"},
			{Event: passed, At: tm(5), Passed: true, Grounds: "g2"},
		},
		Verification: &passedInForce,
		UnitsEnded:   true,
		Holds:        []port.Hold{{ID: "h", Item: "t"}},
		Pendings:     []port.PendingValue{{ID: "p", Subject: port.PendingSubject{Project: "p", Item: "t"}}},
	}
	if got := b.taskValues(t, "t"); !reflect.DeepEqual(got, want) {
		t.Fatalf("taskValues = %+v, want %+v", got, want)
	}

	b.at(6).unit("u3", "t")
	if got := b.taskValues(t, "t"); got.UnitsEnded || got.NoMoreUnits || got.Verification != nil {
		t.Fatalf("after a new unit UnitsEnded %v NoMoreUnits %v Verification %v, want false, false and none",
			got.UnitsEnded, got.NoMoreUnits, verdictText(got.Verification))
	}
}

// TestNoMoreUnits checks when a task's no-more-units declaration is in force.
func TestNoMoreUnits(t *testing.T) {
	cases := []struct {
		name  string
		build func(b *book)
		want  bool
	}{
		{"declared", func(b *book) { b.at(1).ev("t", port.NoMoreUnits{}) }, true},
		{"unit registered after", func(b *book) { b.at(1).ev("t", port.NoMoreUnits{}); b.unit("u2", "t") }, false},
		{"unit registered before at the same instant", func(b *book) { b.at(1).unit("u2", "t"); b.ev("t", port.NoMoreUnits{}) }, true},
		{"reopened", func(b *book) { b.at(1).ev("t", port.NoMoreUnits{}, port.Reopened{}) }, false},
		{"declared again", func(b *book) { b.at(1).ev("t", port.NoMoreUnits{}, port.Reopened{}, port.NoMoreUnits{}) }, true},
		{"declaration deleted", func(b *book) { b.del("t", b.at(1).ev("t", port.NoMoreUnits{})) }, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := newBook()
			b.task("t")
			b.unit("u1", "t")
			c.build(b)
			if got := b.taskValues(t, "t").NoMoreUnits; got != c.want {
				t.Fatalf("NoMoreUnits = %v, want %v", got, c.want)
			}
		})
	}
	b := newBook()
	b.task("t")
	b.at(2).ev("t", port.Completed{}, port.Reopened{})
	if got := b.taskValues(t, "t"); !got.Reopened || got.Status != port.StatusRegistered || !got.StatusSince.Equal(tm(2)) {
		t.Fatalf("reopened task: Reopened %v Status %s since %v", got.Reopened, got.Status, got.StatusSince)
	}
}

// TestVerificationInForce checks the verification conclusion in force: the
// latest since the task was last reopened, a pass losing its force to a unit
// registered after it, a failure keeping it.
func TestVerificationInForce(t *testing.T) {
	yes, no := true, false
	cases := []struct {
		name  string
		build func(b *book)
		want  *bool
	}{
		{"none", func(*book) {}, nil},
		{"passed", func(b *book) { b.at(1).ev("t", port.VerificationPassed{Grounds: "g"}) }, &yes},
		{"failed", func(b *book) { b.at(1).ev("t", port.VerificationFailed{Grounds: "g"}) }, &no},
		{"failed, then passed", func(b *book) {
			b.at(1).ev("t", port.VerificationFailed{Grounds: "g1"}, port.VerificationPassed{Grounds: "g2"})
		}, &yes},
		{"passed, then failed", func(b *book) {
			b.at(1).ev("t", port.VerificationPassed{Grounds: "g1"}, port.VerificationFailed{Grounds: "g2"})
		}, &no},
		{"unit registered after a pass", func(b *book) { b.at(1).ev("t", port.VerificationPassed{Grounds: "g"}); b.unit("u2", "t") }, nil},
		{"unit registered after a failure", func(b *book) { b.at(1).ev("t", port.VerificationFailed{Grounds: "g"}); b.unit("u2", "t") }, &no},
		{"unit registered before at the same instant", func(b *book) { b.at(1).unit("u2", "t"); b.ev("t", port.VerificationPassed{Grounds: "g"}) }, &yes},
		{"reopened", func(b *book) {
			b.at(1).ev("t", port.VerificationPassed{Grounds: "g"}, port.Completed{}, port.Reopened{})
		}, nil},
		{"verification deleted", func(b *book) { b.del("t", b.at(1).ev("t", port.VerificationPassed{Grounds: "g"})) }, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := newBook()
			b.task("t")
			b.unit("u1", "t")
			c.build(b)
			if got := b.taskValues(t, "t").Verification; !reflect.DeepEqual(got, c.want) {
				t.Fatalf("Verification = %s, want %s", verdictText(got), verdictText(c.want))
			}
		})
	}
}

func verdictText(v *bool) string {
	if v == nil {
		return "none"
	}
	return fmt.Sprint(*v)
}

// TestUnitRecords checks a unit's holds, pending items, open work items,
// dependencies and waits: only its own, and only live constraints.
func TestUnitRecords(t *testing.T) {
	b := newBook()
	b.task("t")
	b.unit("u", "t")
	b.unit("v", "t")
	b.add(item{ID: "x", Kind: port.ItemKindUnit, Project: "q", Parent: "tq"})
	b.work("w2", "u")
	b.work("w1", "u")
	b.work("w3", "u")
	b.work("wv", "v")
	b.at(1).ev("w3", port.Started{}, port.Completed{})

	h1 := port.Hold{ID: "h1", Item: "u", Reason: "r1", PlacedAt: tm(1), ReleasedAt: ptr(tm(2))}
	h3 := port.Hold{ID: "h3", Item: "u", Reason: "r3", Counterpart: "v", PlacedAt: tm(2)}
	b.hold(h1)
	b.hold(port.Hold{ID: "h2", Item: "v"})
	b.hold(h3)
	p1 := port.PendingValue{ID: "p1", Subject: port.PendingSubject{Project: "p", Item: "u"}, Kind: port.PendingKindDecision}
	p3 := port.PendingValue{ID: "p3", Subject: port.PendingSubject{Project: "p", Item: "u"}, Answered: true}
	b.pending(p1)
	b.pending(port.PendingValue{ID: "p2", Subject: port.PendingSubject{Project: "p"}})
	b.pending(p3)

	d1 := dep("u", "v", port.UntilApproved, port.BlocksStart)
	d2 := dep("u", "x", port.UntilLanded, port.BlocksBoard)
	gone := dep("u", "v", port.UntilStarted, port.BlocksPlan)
	w := wait("u", "x")
	cancelled := wait("u", "v")
	b.at(3)
	for _, d := range []port.Dependency{d1, d2, gone, w, cancelled, dep("v", "u", port.UntilLanded, port.BlocksBoard)} {
		b.constrain(d)
	}
	b.at(4).remove(gone)
	b.remove(cancelled)
	b.at(5).ev("u", port.DependencyArranged{Dependency: d2})
	b.at(6).ev("u", port.DependencyArranged{Dependency: d2})
	b.del("u", b.ev("u", port.DependencyArranged{Dependency: d1}))
	b.at(7).ev("x", port.Landed{})

	v := b.unitValues(t, "u")
	if want := []port.Hold{h1, h3}; !reflect.DeepEqual(v.Holds, want) {
		t.Errorf("Holds = %+v, want %+v", v.Holds, want)
	}
	if want := []port.PendingValue{p1, p3}; !reflect.DeepEqual(v.Pendings, want) {
		t.Errorf("Pendings = %+v, want %+v", v.Pendings, want)
	}
	if want := []ids.ItemID{"w1", "w2"}; !reflect.DeepEqual(v.OpenWorkItems, want) {
		t.Errorf("OpenWorkItems = %v, want %v", v.OpenWorkItems, want)
	}
	value := func(d port.Dependency, val port.ConstraintValue, project ids.ProjectID, arranged *time.Time) port.DependencyValue {
		return port.DependencyValue{
			Dependency: d, Reason: "r", Value: val, CounterpartKind: port.ItemKindUnit,
			CounterpartProject: project, RegisteredAt: tm(3), ArrangedAt: arranged,
		}
	}
	deps := []port.DependencyValue{
		value(d1, port.ConstraintValueNotMet, "p", nil),
		value(d2, port.ConstraintValueMet, "q", ptr(tm(6))),
	}
	if !reflect.DeepEqual(v.Dependencies, deps) {
		t.Errorf("Dependencies = %+v, want %+v", v.Dependencies, deps)
	}
	if want := []port.DependencyValue{value(w, port.ConstraintValueMet, "q", nil)}; !reflect.DeepEqual(v.Waits, want) {
		t.Errorf("Waits = %+v, want %+v", v.Waits, want)
	}
}

// TestWorkItemDependencies checks that a unit shows the dependencies of its
// open work items, with the work item as the waiting side, and not those of
// an ended work item, of a removed dependency or of another unit's work item.
func TestWorkItemDependencies(t *testing.T) {
	b := newBook()
	b.task("t")
	b.unit("u", "t")
	b.unit("v", "t")
	b.unit("o", "t")
	b.work("w1", "u")
	b.work("w2", "u")
	b.work("ow", "o")
	kept := dep("w1", "v", port.UntilSubmitted, port.BlocksStart)
	ended := dep("w2", "v", port.UntilSubmitted, port.BlocksStart)
	removed := dep("w1", "o", port.UntilLanded, port.BlocksBoard)
	b.at(1)
	for _, d := range []port.Dependency{kept, ended, removed, dep("ow", "v", port.UntilLanded, port.BlocksBoard), wait("w1", "v")} {
		b.constrain(d)
	}
	b.remove(removed)
	b.at(2).ev("w2", port.PayloadFor(port.EventCompleted))

	got := b.unitValues(t, "u").WorkItemDependencies
	want := []port.DependencyValue{{
		Dependency: kept, Reason: "r", Value: port.ConstraintValueNotMet, CounterpartKind: port.ItemKindUnit,
		CounterpartProject: "p", RegisteredAt: tm(1),
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("WorkItemDependencies = %+v, want %+v", got, want)
	}
}

// TestDeriveErrors checks that a derivation fails when a record it needs is
// missing or an item is not of the kind asked for.
func TestDeriveErrors(t *testing.T) {
	b := newBook()
	b.task("t")
	b.unit("u", "t")
	b.work("w", "u")
	b.unit("noplan", "t")
	b.event("noplan", event{Kind: port.EventPlanRegistered, Version: 1})
	b.unit("nosub", "t")
	b.event("nosub", event{Kind: port.EventSubmitted, Submission: "s9"})
	b.unit("nocp", "t")
	b.constrain(dep("nocp", "gone", port.UntilStarted, port.BlocksStart))

	notFound := func(kind port.RecordKind, id string) func(error) bool {
		return func(err error) bool {
			var nf *port.NotFoundError
			return errors.As(err, &nf) && nf.Kind == kind && nf.ID == id
		}
	}
	anyErr := func(err error) bool { return err != nil }
	unitErr := func(id ids.ItemID) error { _, err := b.l.unitValues(id); return err }
	taskErr := func(id ids.ItemID) error { _, err := b.l.taskValues(id); return err }
	_, _, badUntil := b.l.value(dep("u", "w", port.UntilApproved, port.BlocksStart), math.MaxInt64)
	cases := []struct {
		name string
		err  error
		ok   func(error) bool
	}{
		{"unknown unit", unitErr("missing"), notFound(port.RecordKindItem, "missing")},
		{"unknown task", taskErr("missing"), notFound(port.RecordKindItem, "missing")},
		{"task as unit", unitErr("t"), anyErr},
		{"unit as task", taskErr("u"), anyErr},
		{"plan version record missing", unitErr("noplan"), notFound(port.RecordKindPlanVersion, "noplan/1")},
		{"submission record missing", unitErr("nosub"), notFound(port.RecordKindSubmission, "s9")},
		{"counterpart missing", unitErr("nocp"), notFound(port.RecordKindItem, "gone")},
		{"step the counterpart does not reach", badUntil, anyErr},
	}
	for _, c := range cases {
		if !c.ok(c.err) {
			t.Errorf("%s: err = %v", c.name, c.err)
		}
	}
}

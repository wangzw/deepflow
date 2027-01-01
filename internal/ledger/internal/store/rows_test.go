package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

var timeType = reflect.TypeFor[time.Time]()

// equalDeep reports whether a and b are equal as reflect.DeepEqual decides, nil
// and empty lists and maps told apart, except that times are compared with
// Equal.
func equalDeep(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	if a.Type() == timeType {
		return a.Interface().(time.Time).Equal(b.Interface().(time.Time))
	}
	switch a.Kind() {
	case reflect.Pointer, reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return equalDeep(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			if !equalDeep(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !equalDeep(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for _, k := range a.MapKeys() {
			if v := b.MapIndex(k); !v.IsValid() || !equalDeep(a.MapIndex(k), v) {
				return false
			}
		}
		return true
	default:
		return a.Equal(b)
	}
}

// checkEqual reports got and want, as JSON, when they differ.
func checkEqual[T any](t *testing.T, name string, got, want T) {
	t.Helper()
	if !equalDeep(reflect.ValueOf(got), reflect.ValueOf(want)) {
		g, _ := json.Marshal(got)
		w, _ := json.Marshal(want)
		t.Errorf("%s:\n got %s\nwant %s", name, g, w)
	}
}

// descendingIDs gives identifiers whose text order is the reverse of the order
// they are given in.
type descendingIDs struct{ n int }

func nextID[T ids.ID](d *descendingIDs) T {
	d.n++
	return T(fmt.Sprintf("00000000-0000-7000-8000-%012d", 1_000_000-d.n))
}

// fetch reads the rows of R that match where, in order.
func fetch[R any](t *testing.T, handle *gorm.DB, order, where string, args ...any) []R {
	t.Helper()
	var rows []R
	if err := handle.Where(where, args...).Order(order).Find(&rows).Error; err != nil {
		t.Fatalf("read %T: %v", rows, err)
	}
	return rows
}

// take reads the one row of R that matches where.
func take[R any](t *testing.T, handle *gorm.DB, where string, args ...any) R {
	t.Helper()
	var row R
	if err := handle.Where(where, args...).Take(&row).Error; err != nil {
		t.Fatalf("read %T: %v", row, err)
	}
	return row
}

func countWhere[R any](t *testing.T, handle *gorm.DB, where string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := handle.Model(new(R)).Where(where, args...).Count(&n).Error; err != nil {
		t.Fatalf("count %T: %v", *new(R), err)
	}
	return n
}

// roundTrip is a record written and the record expected back; want nil means
// the record itself.
type roundTrip[T any] struct {
	name string
	in   T
	want *T
}

func (c roundTrip[T]) expected() T {
	if c.want != nil {
		return *c.want
	}
	return c.in
}

func checkInvalid(t *testing.T, name string, err error) {
	t.Helper()
	if !errors.Is(err, ErrInvalid) {
		t.Errorf("%s: error %v, want ErrInvalid", name, err)
	}
}

// TestRowsRoundTrip checks that every record type comes back from its rows as
// written, with nil and empty values as the package states, and that a record
// the rows cannot hold is refused with ErrInvalid.
func TestRowsRoundTrip(t *testing.T) {
	handle := openTenants(t).first
	zone := time.FixedZone("UTC+8", 8*60*60)
	at := func(minute int) time.Time { return time.Date(2027, 1, 1, 8, minute, 0, 123456789, zone) }
	var next descendingIDs
	project := nextID[ids.ProjectID](&next)
	engine := ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	run := ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: nextID[ids.RunID](&next)}
	control := ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-7"}
	task, unit, other := nextID[ids.ItemID](&next), nextID[ids.ItemID](&next), nextID[ids.ItemID](&next)
	for _, r := range []ledger.ItemRecord{
		{
			ID: task, Kind: ledger.ItemTask, Project: project, Title: "task", CreatedAt: at(0), CreatedBy: engine,
			Task: &ledger.TaskFields{Origin: ledger.Origin{Requirement: nextID[ids.RequirementID](&next)}},
		},
		{ID: unit, Kind: ledger.ItemUnit, Project: project, Parent: task, Title: "unit", CreatedAt: at(1), CreatedBy: engine, Unit: &ledger.UnitFields{}},
		{ID: other, Kind: ledger.ItemUnit, Project: project, Parent: task, Title: "other", CreatedAt: at(1), CreatedBy: engine, Unit: &ledger.UnitFields{}},
	} {
		row, _, err := newItemRows(r)
		if err != nil {
			t.Fatalf("item row: %v", err)
		}
		insert(t, handle, &row)
	}

	t.Run("items", func(t *testing.T) {
		first, second := nextID[ids.ItemID](&next), nextID[ids.ItemID](&next)
		item := func(id ids.ItemID, kind ledger.ItemKind, parent ids.ItemID) ledger.ItemRecord {
			return ledger.ItemRecord{
				ID: id, Kind: kind, Project: project, Parent: parent, Title: "title of " + string(kind),
				CreatedAt: at(2), CreatedBy: control,
			}
		}
		withTask := func(r ledger.ItemRecord, f ledger.TaskFields) ledger.ItemRecord { r.Task = &f; return r }
		withUnit := func(r ledger.ItemRecord, f ledger.UnitFields) ledger.ItemRecord { r.Unit = &f; return r }
		emptyOrigins := withUnit(item(nextID[ids.ItemID](&next), ledger.ItemUnit, task), ledger.UnitFields{
			Fix: true, IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{}},
		})
		withoutOrigins := emptyOrigins
		withoutOrigins.Unit = &ledger.UnitFields{Fix: true}
		cases := []roundTrip[ledger.ItemRecord]{
			{name: "task from a requirement", in: withTask(item(nextID[ids.ItemID](&next), ledger.ItemTask, ""), ledger.TaskFields{
				Origin: ledger.Origin{Requirement: nextID[ids.RequirementID](&next)}, Scope: "the scope",
				DoneCriteria: "the criteria", TargetBranch: "main", Interfaces: "the interfaces",
			})},
			{name: "task from a report", in: withTask(item(nextID[ids.ItemID](&next), ledger.ItemTask, ""), ledger.TaskFields{
				Origin: ledger.Origin{Report: nextID[ids.ReportID](&next)}, TargetBranch: "release",
			})},
			{name: "unit", in: withUnit(item(first, ledger.ItemUnit, task), ledger.UnitFields{
				Priority: ledger.PriorityHigh, Urgent: true, Theme: true,
			})},
			{name: "unit without priority", in: withUnit(item(second, ledger.ItemUnit, task), ledger.UnitFields{})},
			{name: "fix unit introduced by units", in: withUnit(item(nextID[ids.ItemID](&next), ledger.ItemUnit, task), ledger.UnitFields{
				Priority: ledger.PriorityNormal, Fix: true, IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{first, unit, second}},
			})},
			{name: "fix unit introduced by an unknown reason", in: withUnit(item(nextID[ids.ItemID](&next), ledger.ItemUnit, task), ledger.UnitFields{
				Fix: true, IntroducedBy: &ledger.IntroducedBy{Unknown: "not found in the history"},
			})},
			{name: "fix unit with an empty origin list", in: emptyOrigins, want: &withoutOrigins},
			{name: "work item", in: func() ledger.ItemRecord {
				r := item(nextID[ids.ItemID](&next), ledger.ItemWorkItem, unit)
				r.WorkItem = &ledger.WorkItemFields{Number: "W2"}
				return r
			}()},
		}
		for _, c := range cases {
			row, origins, err := newItemRows(c.in)
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			insert(t, handle, &row)
			for i := range origins {
				insert(t, handle, &origins[i])
			}
			got, err := take[itemRow](t, handle, "id = ?", c.in.ID).record(
				fetch[unitOriginRow](t, handle, "position", "unit_id = ?", c.in.ID))
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			checkEqual(t, c.name, got, c.expected())
		}

		both := withUnit(item(nextID[ids.ItemID](&next), ledger.ItemUnit, task), ledger.UnitFields{
			IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{first}, Unknown: "not found"},
		})
		taskWithUnit := withUnit(cases[0].in, ledger.UnitFields{})
		unitWithoutPart := item(nextID[ids.ItemID](&next), ledger.ItemUnit, task)
		unknownKind := withTask(item(nextID[ids.ItemID](&next), "project", ""), ledger.TaskFields{})
		for name, r := range map[string]ledger.ItemRecord{
			"a unit introduced by units and an unknown reason": both,
			"a task with a unit part":                          taskWithUnit,
			"a unit without its part":                          unitWithoutPart,
			"an item of an unknown kind":                       unknownKind,
		} {
			_, _, err := newItemRows(r)
			checkInvalid(t, name, err)
		}
		_, err := itemRow{ID: first, Kind: "project"}.record(nil)
		checkInvalid(t, "a row of an unknown kind", err)
	})

	t.Run("events", func(t *testing.T) {
		submission, decision := nextID[ids.SubmissionID](&next), nextID[ids.DecisionID](&next)
		size := &ledger.ChangeSize{
			Files: 3, CodeAdded: 40, CodeDeleted: 4, TestAdded: 30, TestDeleted: 3, DocAdded: 2, DocDeleted: 1,
			GeneratedAdded: 7, GeneratedDeleted: 6,
		}
		issues := []ledger.ReviewIssue{
			{ID: "issue-2", Owner: ledger.IssueOwnerPlan, Text: "the plan misses a case"},
			{ID: "issue-1", Owner: ledger.IssueOwnerOtherUnits, Text: "another unit owns this"},
		}
		filled := map[ledger.EventKind]ledger.Payload{
			ledger.EventCreated:        ledger.Created{},
			ledger.EventIssueLinked:    ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "issue-12", Link: "https://example.com/issues/12"}},
			ledger.EventPlanRegistered: ledger.PlanRegistered{Version: 2},
			ledger.EventPlanActivated:  ledger.PlanActivated{Version: 2},
			ledger.EventPlanFailed:     ledger.PlanFailed{Version: 3, Failure: ledger.PlanFailureComparison, Reason: "the list moved"},
			ledger.EventPlanInvalidated: ledger.PlanInvalidated{
				Version: 3, Invalidation: ledger.PlanInvalidationContinueAsPlanned,
			},
			ledger.EventDependencyArranged: ledger.DependencyArranged{Dependency: ledger.ConstraintKey{
				Kind: ledger.ConstraintDependency, Waiting: unit, Counterpart: other, Until: ledger.UntilApproved, Blocks: ledger.BlocksStart,
			}},
			ledger.EventStarted:            ledger.Started{},
			ledger.EventSubmitted:          ledger.Submitted{Submission: submission},
			ledger.EventReturned:           ledger.Returned{Submission: submission, ReturnKind: ledger.ReturnKindReReview, Issues: issues},
			ledger.EventApproved:           ledger.Approved{Submission: submission, Approval: nextID[ids.ApprovalID](&next)},
			ledger.EventReworked:           ledger.Reworked{Report: 7},
			ledger.EventBoarded:            ledger.Boarded{TargetBranch: "main", Segment: "segment-3", Base: "a1b2", Tip: "c3d4"},
			ledger.EventVoided:             ledger.Voided{Segment: "segment-3", Reason: "rebuilt"},
			ledger.EventUnboarded:          ledger.Unboarded{Reason: ledger.UnboardReasonWait},
			ledger.EventLanded:             ledger.Landed{Base: "a1b2", Tip: "c3d4", ByOtherCommits: true, Size: size},
			ledger.EventCompleted:          ledger.Completed{},
			ledger.EventCancelled:          ledger.Cancelled{},
			ledger.EventReopened:           ledger.Reopened{},
			ledger.EventNoMoreUnits:        ledger.NoMoreUnits{},
			ledger.EventVerificationPassed: ledger.VerificationPassed{Grounds: "all criteria hold"},
			ledger.EventVerificationFailed: ledger.VerificationFailed{Grounds: "one criterion fails"},
		}
		kinds := ledger.EventKind("").Values()
		if len(filled) != len(kinds) {
			t.Fatalf("the test fills %d payloads, want all %d", len(filled), len(kinds))
		}
		seq := 0
		event := func(kind ledger.EventKind, p ledger.Payload, by ledger.By) ledger.EventRecord {
			seq++
			return ledger.EventRecord{
				ID: nextID[ids.EventID](&next), Item: unit, Seq: seq, Kind: kind, Payload: p, By: by, At: at(10 + seq),
			}
		}
		var cases []roundTrip[ledger.EventRecord]
		for _, k := range kinds {
			if reflect.TypeOf(filled[k]) != reflect.TypeOf(ledger.PayloadFor(k)) {
				t.Fatalf("payload of %s is %T, want %T", k, filled[k], ledger.PayloadFor(k))
			}
			cases = append(cases, roundTrip[ledger.EventRecord]{
				name: string(k), in: event(k, filled[k], ledger.By{Registrant: run, Reason: "reason of " + string(k)}),
			})
		}
		cases = append(cases, roundTrip[ledger.EventRecord]{
			name: "landed without a size", in: event(ledger.EventLanded, ledger.Landed{Base: "a1b2", Tip: "e5f6"}, ledger.By{Registrant: engine}),
		})
		for _, cause := range []ledger.Cause{
			{Kind: ledger.CauseKindEvent, Event: nextID[ids.EventID](&next)},
			{Kind: ledger.CauseKindDecision, Decision: decision},
			{Kind: ledger.CauseKindPending, Pending: nextID[ids.PendingID](&next)},
			{Kind: ledger.CauseKindRun, Run: run.Run},
			{Kind: ledger.CauseKindTrainReport, Report: 12},
			{Kind: ledger.CauseKindControl, Control: "control-9"},
		} {
			cases = append(cases, roundTrip[ledger.EventRecord]{
				name: "caused by a " + string(cause.Kind),
				in:   event(ledger.EventStarted, ledger.Started{}, ledger.By{Registrant: engine, Cause: cause, Reason: "caused"}),
			})
		}
		deleted := event(ledger.EventVoided, ledger.Voided{Segment: "segment-4"}, ledger.By{Registrant: engine})
		deleted.Deleted = &ledger.Deletion{At: at(50), By: control, Reason: "registered by mistake"}
		emptyIssues := event(ledger.EventReturned, ledger.Returned{Submission: submission, ReturnKind: ledger.ReturnKindReview, Issues: []ledger.ReviewIssue{}}, ledger.By{Registrant: run})
		nilIssues := emptyIssues
		nilIssues.Payload = ledger.Returned{Submission: submission, ReturnKind: ledger.ReturnKindReview}
		corrected := event(ledger.EventReturned, ledger.Returned{Submission: submission, ReturnKind: ledger.ReturnKindReview, Issues: issues}, ledger.By{Registrant: run, Reason: "now"})
		oldReason, oldText := "before", "the old text"
		corrected.Corrections = []ledger.CorrectionRecord{
			{At: at(51), By: control, Reason: "wrong cause", Event: &ledger.EventFix{
				Reason: &oldReason, Cause: &ledger.Cause{Kind: ledger.CauseKindRun, Run: run.Run},
			}},
			{At: at(52), By: engine, Reason: "wrong text", Event: &ledger.EventFix{IssueTexts: map[string]string{"issue-2": oldText}}},
			{At: at(53), By: control, Reason: "emptied", Event: &ledger.EventFix{IssueTexts: map[string]string{}, Cause: &ledger.Cause{}}},
			{At: at(54), By: control, Reason: "nothing replaced", Event: &ledger.EventFix{}},
		}
		cases = append(cases,
			roundTrip[ledger.EventRecord]{name: "deleted", in: deleted},
			roundTrip[ledger.EventRecord]{name: "returned with an empty issue list", in: emptyIssues, want: &nilIssues},
			roundTrip[ledger.EventRecord]{name: "corrected", in: corrected},
		)
		for _, c := range cases {
			row, err := newEventRow(c.in)
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			insert(t, handle, &row)
			for i, correction := range c.in.Corrections {
				insert(t, handle, ptr(newCorrectionRow(targetEvent, string(c.in.ID), i+1, c.in.Item, correction)))
			}
			stored := take[eventRow](t, handle, "id = ?", c.in.ID)
			got, err := stored.record(fetch[correctionRow](t, handle, "position", "target_kind = ? AND target_id = ?", targetEvent, c.in.ID))
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			checkEqual(t, c.name, got, c.expected())
			if c.in.Kind == ledger.EventLanded && strings.Contains(stored.Payload, `"Size":{`) {
				t.Errorf("%s: the stored payload holds the size: %s", c.name, stored.Payload)
			}
		}
		if n := countWhere[eventRow](t, handle, "size IS NOT NULL"); n != 1 {
			t.Errorf("%d events have a size column, want the one landed with a size", n)
		}
		if n := countWhere[eventRow](t, handle, "deleted_at IS NOT NULL AND deleted_by IS NOT NULL"); n != 1 {
			t.Errorf("%d events are deleted, want 1", n)
		}

		wrongKind := event(ledger.EventCreated, ledger.Started{}, ledger.By{Registrant: engine})
		noPayload := event(ledger.EventCreated, nil, ledger.By{Registrant: engine})
		for name, e := range map[string]ledger.EventRecord{"a payload of another kind": wrongKind, "no payload": noPayload} {
			_, err := newEventRow(e)
			checkInvalid(t, name, err)
		}
		_, err := eventRow{ID: wrongKind.ID, Kind: "merged", Payload: "{}"}.record(nil)
		checkInvalid(t, "a row of an unknown kind", err)
		if _, err := (eventRow{ID: wrongKind.ID, Kind: ledger.EventVoided, Payload: `{"Segment":"s","Cause":"x"}`}).record(nil); err == nil {
			t.Error("a payload with a field its type does not have was decoded")
		}
	})

	t.Run("constraints", func(t *testing.T) {
		cases := []struct {
			roundTrip[ledger.ConstraintRecord]
			seq int64
		}{
			{roundTrip[ledger.ConstraintRecord]{name: "live dependency", in: ledger.ConstraintRecord{
				Key: ledger.ConstraintKey{
					Kind: ledger.ConstraintDependency, Waiting: unit, Counterpart: other, Until: ledger.UntilApproved, Blocks: ledger.BlocksStart,
				},
				Reason: "needs the interface", RegisteredAt: at(20), RegisteredBy: run,
			}}, 3},
			{roundTrip[ledger.ConstraintRecord]{name: "removed dependency", in: ledger.ConstraintRecord{
				Key: ledger.ConstraintKey{
					Kind: ledger.ConstraintDependency, Waiting: unit, Counterpart: task, Until: ledger.UntilCompleted, Blocks: ledger.BlocksBoard,
				},
				RegisteredAt: at(21), RegisteredBy: engine,
				Removed: &ledger.Removal{At: at(22), By: control, Reason: "not needed"},
			}}, 1},
			{roundTrip[ledger.ConstraintRecord]{name: "wait", in: ledger.ConstraintRecord{
				Key:    ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: unit, Counterpart: other},
				Reason: "the scheduler said so", RegisteredAt: at(23), RegisteredBy: engine,
			}}, 2},
		}
		for _, c := range cases {
			insert(t, handle, ptr(newConstraintRow(c.in, c.seq, project)))
			stored := take[constraintRow](t, handle, "seq = ?", c.seq)
			checkEqual(t, c.name, stored.record(), c.expected())
			if stored.ProjectID != project {
				t.Errorf("%s: project %q, want %q", c.name, stored.ProjectID, project)
			}
		}
	})

	t.Run("holds", func(t *testing.T) {
		zeroRelease := ledger.HoldRecord{
			ID: nextID[ids.HoldID](&next), Item: task, Reason: "awaiting-change", Awaiting: ledger.HoldAwaiting{Change: "the new base"},
			PlacedAt: at(32), PlacedBy: engine, Released: &ledger.Removal{},
		}
		unreleased := zeroRelease
		unreleased.Released = nil
		cases := []roundTrip[ledger.HoldRecord]{
			{name: "without counterpart", in: ledger.HoldRecord{
				ID: nextID[ids.HoldID](&next), Item: unit, Reason: "paused", PlacedAt: at(30), PlacedBy: control,
			}},
			{name: "released, with counterpart", in: ledger.HoldRecord{
				ID: nextID[ids.HoldID](&next), Item: unit, Reason: "awaiting-answer", Detail: "asked the user",
				Counterpart: other, Awaiting: ledger.HoldAwaiting{Pending: nextID[ids.PendingID](&next)},
				PlacedAt: at(31), PlacedBy: engine, Released: &ledger.Removal{At: at(35), By: control, Reason: "answered"},
			}},
			{name: "release without a time", in: zeroRelease, want: &unreleased},
		}
		for _, c := range cases {
			insert(t, handle, ptr(newHoldRow(c.in, project)))
			checkEqual(t, c.name, take[holdRow](t, handle, "id = ?", c.in.ID).record(), c.expected())
		}
		if n := countWhere[holdRow](t, handle, "released_at IS NULL AND released_by IS NULL"); n != 2 {
			t.Errorf("%d holds have no release columns, want 2", n)
		}
	})

	t.Run("plan versions", func(t *testing.T) {
		version := func(item ids.ItemID, v int, credentials []string) ledger.PlanVersionRecord {
			return ledger.PlanVersionRecord{
				Item: item, Version: v, CopyPath: fmt.Sprintf("plans/%d.md", v), Digest: fmt.Sprintf("digest-%d", v),
				Credentials: credentials, RegisteredAt: at(40 + v), RegisteredBy: run,
			}
		}
		full := version(unit, 1, []string{"service-b", "service-a"})
		full.NeedsWorktree, full.ChangesCode = true, true
		empty := version(unit, 2, []string{})
		cases := []roundTrip[ledger.PlanVersionRecord]{
			{name: "with credential names", in: full},
			{name: "with an empty name list", in: empty, want: ptr(version(unit, 2, nil))},
			{name: "without names", in: version(task, 1, nil)},
		}
		for _, c := range cases {
			insert(t, handle, ptr(newPlanVersionRow(c.in)))
			got := take[planVersionRow](t, handle, "item_id = ? AND version = ?", c.in.Item, c.in.Version).record()
			checkEqual(t, c.name, got, c.expected())
		}
		if n := countWhere[planVersionRow](t, handle, "credentials IS NULL"); n != 2 {
			t.Errorf("%d plan versions have a NULL name list, want 2", n)
		}
	})

	t.Run("submissions", func(t *testing.T) {
		cases := []roundTrip[ledger.SubmissionRecord]{
			{name: "without commits", in: ledger.SubmissionRecord{
				ID: nextID[ids.SubmissionID](&next), Unit: unit, PlanVersion: 1, RegisteredAt: at(45), RegisteredBy: run,
			}},
			{name: "with commits and every artifact", in: ledger.SubmissionRecord{
				ID: nextID[ids.SubmissionID](&next), Unit: unit, PlanVersion: 2,
				Commits:      &ledger.CommitRange{Base: "a1b2", Tip: "c3d4"},
				Evidence:     &ledger.Artifact{Path: "evidence.md", Digest: "d1"},
				Report:       &ledger.Artifact{Path: "report.md", Digest: "d2"},
				Export:       &ledger.Artifact{Path: "export.patch", Digest: "d3"},
				Size:         &ledger.ChangeSize{Files: 2, CodeAdded: 10, TestAdded: 20},
				RegisteredAt: at(46), RegisteredBy: run,
			}},
		}
		for _, c := range cases {
			insert(t, handle, ptr(newSubmissionRow(c.in)))
			checkEqual(t, c.name, take[submissionRow](t, handle, "id = ?", c.in.ID).record(), c.expected())
		}
		if n := countWhere[submissionRow](t, handle, "evidence IS NULL AND report IS NULL AND export IS NULL AND size IS NULL"); n != 1 {
			t.Errorf("%d submissions have NULL artifacts and size, want 1", n)
		}
	})

	t.Run("decisions", func(t *testing.T) {
		question, choice := "the old question", "the old choice"
		session := ledger.DecisionRecord{
			ID: nextID[ids.DecisionID](&next), Project: project, Item: unit, Source: ledger.DecisionSourceSession,
			Question: "which way", Options: []string{"left", "right"}, Choice: "left", Rationale: "shorter",
			Undo: "revert the commit", Basis: &ledger.Basis{Grant: "grant-3"}, RejectedIssues: []string{"issue-2", "issue-1"},
			RegisteredAt: at(60), By: ledger.By{
				Registrant: run, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: run.Run}, Reason: "decided in review",
			},
			Corrections: []ledger.CorrectionRecord{
				{At: at(61), By: control, Reason: "emptied the options", Decision: &ledger.DecisionFix{
					Question: &question, Options: []string{}, Basis: &ledger.Basis{Pending: nextID[ids.PendingID](&next)},
				}},
				{At: at(62), By: engine, Reason: "changed the choice", Decision: &ledger.DecisionFix{Choice: &choice}},
			},
		}
		emptyLists := ledger.DecisionRecord{
			ID: nextID[ids.DecisionID](&next), Project: project, Source: ledger.DecisionSourceUser, Choice: "go on",
			Options: []string{}, Basis: &ledger.Basis{Pending: nextID[ids.PendingID](&next)}, RejectedIssues: []string{},
			RegisteredAt: at(63), By: ledger.By{Registrant: control},
		}
		emptyOptions := emptyLists
		emptyOptions.RejectedIssues = nil
		cases := []roundTrip[ledger.DecisionRecord]{
			{name: "session decision with corrections", in: session},
			{name: "user decision with empty lists", in: emptyLists, want: &emptyOptions},
			{name: "decision without basis", in: ledger.DecisionRecord{
				ID: nextID[ids.DecisionID](&next), Project: project, Item: other, Source: ledger.DecisionSourceUser,
				RegisteredAt: at(64), By: ledger.By{Registrant: engine},
			}},
		}
		for _, c := range cases {
			insert(t, handle, ptr(newDecisionRow(c.in)))
			for i, correction := range c.in.Corrections {
				insert(t, handle, ptr(newCorrectionRow(targetDecision, string(c.in.ID), i+1, "", correction)))
			}
			stored := take[decisionRow](t, handle, "id = ?", c.in.ID)
			got := stored.record(fetch[correctionRow](t, handle, "position", "target_kind = ? AND target_id = ?", targetDecision, c.in.ID))
			checkEqual(t, c.name, got, c.expected())
			if stored.RegisteredRun != c.in.By.Registrant.Run {
				t.Errorf("%s: registered run %q, want %q", c.name, stored.RegisteredRun, c.in.By.Registrant.Run)
			}
		}
		if n := countWhere[correctionRow](t, handle, "item_id = '' AND event_fix IS NULL AND decision_fix IS NOT NULL"); n != 2 {
			t.Errorf("%d decision corrections, want 2", n)
		}
	})

	t.Run("pendings", func(t *testing.T) {
		by := ledger.By{Registrant: engine, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: run.Run}, Reason: "blocked"}
		pending := func(subject ledger.PendingSubject, minute int) ledger.PendingRecord {
			return ledger.PendingRecord{
				ID: nextID[ids.PendingID](&next), Subject: subject, Kind: ledger.PendingKindBlocker,
				Stops: ledger.PendingStopsAction, Question: "what now", RaisedAt: at(minute), By: by,
			}
		}
		onItem := pending(ledger.PendingSubject{Project: project, Item: unit}, 70)
		onItem.Kind, onItem.Stops, onItem.Raiser = ledger.PendingKindDecision, ledger.PendingStopsItem, run.Run
		onItem.Background, onItem.Options, onItem.Recommendation = "the background", []string{"wait", "go"}, "wait"
		onItem.Notes = []ledger.PendingNote{{At: at(72), Text: "asked again"}, {At: at(71), Text: "asked first"}}
		onItem.Answer = &ledger.PendingAnswer{At: at(73), Text: "go", By: control}
		onBranch := pending(ledger.PendingSubject{Project: project, TargetBranch: "release"}, 74)
		onBranch.Withdrawn = &ledger.Removal{At: at(75), By: engine, Reason: "resolved itself"}
		onCredential := pending(ledger.PendingSubject{Project: project, Credential: "service-a"}, 76)
		onCredential.Options = []string{}
		noOptions := onCredential
		noOptions.Options = nil
		onProject := pending(ledger.PendingSubject{Project: project}, 78)
		onProject.Answer = &ledger.PendingAnswer{}
		unanswered := onProject
		unanswered.Answer = nil
		cases := []roundTrip[ledger.PendingRecord]{
			{name: "on an item, with notes and an answer", in: onItem},
			{name: "on a target branch, withdrawn", in: onBranch},
			{name: "on a credential, with an empty option list", in: onCredential, want: &noOptions},
			{name: "on a report", in: pending(ledger.PendingSubject{Project: project, Report: nextID[ids.ReportID](&next)}, 77)},
			{name: "on the project, with an answer without a time", in: onProject, want: &unanswered},
		}
		for _, c := range cases {
			insert(t, handle, ptr(newPendingRow(c.in)))
			for i, note := range c.in.Notes {
				insert(t, handle, ptr(newPendingNoteRow(c.in.ID, i+1, note)))
			}
			got := take[pendingRow](t, handle, "id = ?", c.in.ID).record(
				fetch[pendingNoteRow](t, handle, "position", "pending_id = ?", c.in.ID))
			checkEqual(t, c.name, got, c.expected())
		}
		if n := countWhere[pendingRow](t, handle, "answered_at IS NULL AND answer_by IS NULL AND withdrawn_at IS NULL"); n != 3 {
			t.Errorf("%d pending items are open, want 3", n)
		}
	})
}

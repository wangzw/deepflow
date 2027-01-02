package store

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// equalValues reports whether a and b, values of one type, are equal,
// comparing times with Equal wherever they are nested.
func equalValues(a, b reflect.Value) bool {
	if a.Type() == reflect.TypeFor[time.Time]() {
		return a.Interface().(time.Time).Equal(b.Interface().(time.Time))
	}
	switch a.Kind() {
	case reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return equalValues(a.Elem(), b.Elem())
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !equalValues(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Struct:
		for i := range a.NumField() {
			if !equalValues(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	default:
		return a.Equal(b)
	}
}

// nilLists returns rec with its empty list and JSON fields set to nil, as the
// store reads them back.
func nilLists[Rec any](rec Rec) Rec {
	v := reflect.ValueOf(&rec).Elem()
	for i := range v.NumField() {
		if f := v.Field(i); f.Kind() == reflect.Slice && f.Len() == 0 {
			f.SetZero()
		}
	}
	return rec
}

// checkRoundTrip writes each record through its row, reads R's table back in
// insertion order and compares each record with the one written.
func checkRoundTrip[Rec, R any](t *testing.T, handle *gorm.DB, toRow func(Rec) R, toRecord func(R) Rec, recs ...Rec) {
	t.Helper()
	for _, rec := range recs {
		row := toRow(rec)
		if err := handle.Create(&row).Error; err != nil {
			t.Fatalf("insert %T: %v", row, err)
		}
	}
	var rows []R
	if err := handle.Order("rowid").Find(&rows).Error; err != nil {
		t.Fatalf("read %T: %v", rows, err)
	}
	if len(rows) != len(recs) {
		t.Fatalf("read %d rows of %T, want %d", len(rows), rows, len(recs))
	}
	for i, row := range rows {
		if got, want := toRecord(row), nilLists(recs[i]); !equalValues(reflect.ValueOf(got), reflect.ValueOf(want)) {
			t.Errorf("%T %d:\n got %+v\nwant %+v", got, i, got, want)
		}
	}
}

// checkEmbedded is checkRoundTrip for a row that embeds its record.
func checkEmbedded[Rec, R any](t *testing.T, handle *gorm.DB, recs ...Rec) {
	t.Helper()
	name := reflect.TypeFor[Rec]().Name()
	toRow := func(rec Rec) R {
		var row R
		reflect.ValueOf(&row).Elem().FieldByName(name).Set(reflect.ValueOf(rec))
		return row
	}
	toRecord := func(row R) Rec { return reflect.ValueOf(row).FieldByName(name).Interface().(Rec) }
	checkRoundTrip(t, handle, toRow, toRecord, recs...)
}

// TestRowsRoundTrip checks that each record comes back from its table as it was
// written: nil, empty and filled lists and JSON, nil and set pointers, object
// and reply columns, zero and non-zero values, and times at the same instant.
// Empty lists and JSON read back nil.
func TestRowsRoundTrip(t *testing.T) {
	tn := openTenants(t)
	h := tn.db.WithContext(tn.first)
	zone := time.FixedZone("UTC+8", 8*60*60)
	tm := func(minute int) time.Time { return time.Date(2027, 1, 1, 8, minute, 0, 123456789, zone) }
	tp := func(minute int) *time.Time { return ptr(tm(minute)) }
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }
	doc := raw(`{"b": [1, 2], "a": "x"}`)
	object := Object{Kind: "unit", ID: string(unit)}
	ref := &InputRef{Source: "ledger", Project: project, Position: 42, Identity: "event-42"}
	items := []ids.ItemID{ids.New[ids.ItemID](), unit}

	checkEmbedded[Requirement, requirementRow](t, h,
		Requirement{ID: ids.New[ids.RequirementID]()},
		Requirement{
			ID: ids.New[ids.RequirementID](), Project: project, Words: "words", Statement: "statement",
			DesignDoc: "docs/design/x.md", TargetBranch: "main", Completion: "tests pass",
			Conversation: ids.New[ids.ConversationID](), Control: "control", SubmittedAt: tm(1),
			WithdrawnAt: tp(2), WithdrawControl: "withdraw",
		})
	checkEmbedded[Grant, grantRow](t, h,
		Grant{Project: project, No: 1},
		Grant{Project: project, No: 2, Credentials: []string{}},
		Grant{
			ID: "grant", Project: project, No: 3, Words: "words", Scope: "push", ExpiresAt: tp(3), Credentials: []string{"github", "npm"},
			Source: "pending", Pending: ids.New[ids.PendingID](), Control: "grant", GrantedAt: tm(1), RevokedAt: tp(4),
			RevokeControl: "revoke",
		})
	checkEmbedded[Directive, directiveRow](t, h,
		Directive{Project: project, No: 1},
		Directive{ID: "directive", Project: project, No: 2, Words: "words", Control: "add", AddedAt: tm(1), DeletedAt: tp(2), DeleteControl: "delete"})
	checkEmbedded[Report, reportRow](t, h,
		Report{ID: ids.New[ids.ReportID]()},
		Report{
			ID: ids.New[ids.ReportID](), KnownItems: raw(""), Basis: []ids.DecisionID{}, Conclusion: raw(""), UserAnswer: raw(""),
		},
		Report{
			ID: ids.New[ids.ReportID](), Project: project, FromProject: ids.New[ids.ProjectID](), FromTask: unit,
			Follows: ids.New[ids.ReportID](), Content: "content", KnownItems: raw(`["a"]`),
			Basis:    []ids.DecisionID{ids.New[ids.DecisionID](), ids.New[ids.DecisionID]()},
			Progress: "accepting", Conclusion: doc, UserAnswer: raw(`"yes"`), Completions: 2, ReceivedAt: tm(1),
			UpdatedAt: tm(2), WithdrawnAt: tp(3),
		})
	checkEmbedded[Policy, policyRow](t, h,
		Policy{Project: ids.New[ids.ProjectID]()},
		Policy{Project: project, Document: doc, Control: "policy", UpdatedAt: tm(1)})
	checkEmbedded[Pause, pauseRow](t, h,
		Pause{Project: project, No: 1},
		Pause{Project: project, No: 2, StartedAt: tm(1), EndedAt: tp(2), PauseControl: "pause", ResumeControl: "resume"})
	checkEmbedded[DispatchStop, dispatchStopRow](t, h,
		DispatchStop{Project: project, No: 1, Reason: "credential"},
		DispatchStop{
			Project: project, No: 2, Reason: "rate-limit", StartedAt: tm(1), EndedAt: tp(4), NextTryAt: tp(2),
			ResetAt: tp(3), Detail: "429",
		})
	checkEmbedded[Position, positionRow](t, h,
		Position{Source: "assistant"},
		Position{Project: project, Source: "ledger", Position: 17, UpdatedAt: tm(1)})
	checkEmbedded[Input, inputRow](t, h,
		Input{Project: project, Seq: 1, Kind: "control", Identity: "a"},
		Input{Project: project, Seq: 2, Kind: "control", Identity: "b", Payload: raw("")},
		Input{Project: project, Seq: 3, Kind: "timer", Identity: "c", Payload: doc, At: tm(1)})
	checkEmbedded[Stall, stallRow](t, h,
		Stall{Project: project, No: 1, Key: "a", Kind: "deferred"},
		Stall{Project: project, No: 2, Key: "b", Kind: "deferred", Affected: []ids.ItemID{}},
		Stall{
			Project: project, No: 3, Key: "c", Kind: "deferred", Object: object, Run: ids.New[ids.RunID](),
			Situation: "input waits", Deferred: ref, Affected: items, StopsDispatch: true, DispatchReason: "stall",
			Detail: "detail", RecordedAt: tm(1), ClearedAt: tp(2),
		})
	checkEmbedded[ControlResult, controlResultRow](t, h,
		ControlResult{ID: "result-b", Kind: "pause", Position: 2},
		ControlResult{ID: "result-a", Kind: "pause", Request: raw(""), Result: raw(""), Position: 3},
		ControlResult{
			ID: "result-c", Project: project, Conversation: ids.New[ids.ConversationID](), Words: "pause it",
			Kind: "pause", Request: doc, Step: "done", Outcome: "applied", Reason: "none", Result: raw(`{"ok":true}`),
			Final: true, CreatedAt: tm(1), UpdatedAt: tm(2), Position: 1,
		})
	checkEmbedded[ControlRecord, controlRecordRow](t, h,
		ControlRecord{Position: 2, Control: "result-b", ControlKind: "pause", Kind: "recorded", Target: "t", Outcome: "pending"},
		ControlRecord{Position: 3, Control: "result-a", ControlKind: "pause", Kind: "resulted", Target: "t", Outcome: "applied", Result: raw("")},
		ControlRecord{
			Position: 1, Control: "result-c", Project: project, Conversation: ids.New[ids.ConversationID](), ControlKind: "pause",
			Kind: "resulted", Target: "project", Outcome: "applied", Reason: "none", Result: raw(`{"ok":true}`), At: tm(1),
		})
	checkEmbedded[Action, actionRow](t, h,
		Action{Key: "action-b", Seq: 1, Kind: "notify", Object: Object{Kind: "service"}, Status: "pending"},
		Action{Key: "action-a", Seq: 2, Kind: "notify", Object: Object{Kind: "service"}, Status: "pending", Payload: raw(""), Result: raw("")},
		Action{
			Key: "action-c", Seq: 3, Project: project, Kind: "start-engineer", Object: object, Advancing: true,
			Purpose: "start", Payload: doc, Status: "done", Tries: 3, Failures: 2, StartedFailures: 1, Counted: 2, Attempts: 4, RecordedAt: tm(1),
			StartedAt: tp(2), NextTryAt: tp(3), FirstFailureAt: tp(4), FinishedAt: tp(5), LastError: "busy", Cause: "exec",
			Result: raw(`{"run":"r"}`),
		})
	checkEmbedded[Timer, timerRow](t, h,
		Timer{Project: project, Key: "b"},
		Timer{Project: project, Key: "a", Payload: raw("")},
		Timer{Project: project, Key: "c", Kind: "look", Object: object, DueAt: tm(2), Payload: doc, CreatedAt: tm(1)})
	checkEmbedded[QueueItem, queueItemRow](t, h,
		QueueItem{Project: project, No: 1, Owner: Object{Kind: "task"}, Box: "queue", Kind: "k"},
		QueueItem{
			Project: project, No: 2, Owner: Object{Kind: "task"}, Box: "queue", Kind: "k", Units: []ids.ItemID{},
			AwaitQuestions: []string{}, AwaitPendings: []ids.PendingID{}, Payload: raw(""),
		},
		QueueItem{
			Project: project, No: 3, Owner: object, Box: "handover", Category: "retake", Kind: "k", Origin: ref,
			Units: items, AwaitQuestions: []string{"q-2", "q-1"}, AwaitPendings: []ids.PendingID{ids.New[ids.PendingID]()},
			HeldReason: "held", Dependency: &DependencyRef{
				Kind: "dependency", Waiting: unit, Counterpart: items[0], Until: "landed", Blocks: "board",
			},
			Payload: doc, CreatedAt: tm(1), TakenRun: ids.New[ids.RunID](), TakenAt: tp(2), SettledAt: tp(3),
			Settled: "delivered",
		})
	checkRoundTrip(t, h, newDeliveryRow, deliveryRow.record,
		Delivery{Project: project, Kind: "question", Ref: "b"},
		Delivery{Project: project, Kind: "question", Ref: "a", HeldFor: raw("")},
		Delivery{
			Project: project, Kind: "words", Ref: "c", Session: ids.New[ids.SessionID](), Item: unit, Status: "delivered",
			HeldFor: doc, ReleasedAt: tp(1), DeliveredRun: ids.New[ids.RunID](), DeliveredAt: tp(2),
			Reply:     &Reply{Text: "done", By: "engine", Run: ids.New[ids.RunID](), At: tm(3), Position: 9},
			CreatedAt: tm(0), UpdatedAt: tm(3),
		})
	checkEmbedded[PlanBatch, planBatchRow](t, h,
		PlanBatch{Project: project, No: 1},
		PlanBatch{Project: project, No: 2, Reasons: raw("")},
		PlanBatch{
			Project: project, No: 3, Task: ids.New[ids.ItemID](), Run: ids.New[ids.RunID](), Step: "compare",
			Reasons: doc, CreatedAt: tm(1), SettledAt: tp(2),
		})
	checkRoundTrip(t, h,
		func(m BatchMember) batchMemberRow {
			return batchMemberRow{ProjectID: project, BatchNo: 3, BatchMember: m}
		},
		func(r batchMemberRow) BatchMember { return r.BatchMember },
		BatchMember{Unit: items[0]},
		BatchMember{Unit: ids.New[ids.ItemID](), Detail: raw("")},
		BatchMember{Unit: unit, Version: 4, Conclusion: "rejected", Detail: doc})
	checkEmbedded[DispatchEntry, dispatchEntryRow](t, h,
		DispatchEntry{Project: project, No: 1},
		DispatchEntry{Project: project, No: 2, Batches: []int64{}},
		DispatchEntry{
			Project: project, No: 3, Kind: "compare", TargetBranch: "main", Batches: []int64{3, 1},
			Session: ids.New[ids.SessionID](), CreatedAt: tm(1), StartedAt: tp(2), SettledAt: tp(3), Outcome: "done",
		})
	checkEmbedded[DispatcherRun, dispatcherRunRow](t, h,
		DispatcherRun{Project: ids.New[ids.ProjectID](), Run: ids.New[ids.RunID]()},
		DispatcherRun{Project: project, Run: ids.New[ids.RunID](), Processed: ids.New[ids.RunID](), RecordedAt: tm(1)})
	checkEmbedded[BranchFault, branchFaultRow](t, h,
		BranchFault{Project: project, TargetBranch: "b"},
		BranchFault{Project: project, TargetBranch: "a", Evidence: raw(""), Cause: raw(""), RepairUnits: []ids.ItemID{}},
		BranchFault{
			Project: project, TargetBranch: "main", Step: "repairing", Evidence: doc, Cause: raw(`{"unit":"u"}`),
			CauseAt: tp(2), Task: ids.New[ids.ItemID](), RepairUnits: items, Pending: ids.New[ids.PendingID](),
			OpenedAt: tm(1), UpdatedAt: tm(3),
		})
	checkEmbedded[TrainUnit, trainUnitRow](t, h,
		TrainUnit{Unit: ids.New[ids.ItemID]()},
		TrainUnit{Unit: ids.New[ids.ItemID](), HandedDependencies: []DependencyRef{}, UnboardBy: []string{}},
		TrainUnit{
			Project: project, Unit: unit, Approval: ids.New[ids.ApprovalID](), HandedAt: tm(1), HandedPriority: "high",
			HandedUrgent: true, HandedDependencies: []DependencyRef{
				{Kind: "dependency", Waiting: unit, Counterpart: items[0], Until: "landed", Blocks: "board"},
			},
			Hold: "asked", Unboard: "yielded", UnboardFor: "cancel", UnboardBy: []string{"user", "architect"}, Rework: true,
			ReworkReport: 4, WorktreeOwner: "train", UpdatedAt: tm(2),
		})
	checkEmbedded[TrainReport, trainReportRow](t, h,
		TrainReport{Project: project, Unit: unit, No: 1},
		TrainReport{Project: project, Unit: unit, No: 2, Payload: raw(""), Answer: raw(""), Inapplicable: []InapplicableAnswer{}},
		TrainReport{
			Project: project, Unit: unit, No: 3, Kind: "conflict", Reason: "rebase-conflict", Segment: "seg-1",
			Step: "answered", Related: true, Payload: doc,
			Answer: raw(`{"retry":true}`), AnsweredAt: tp(2), Inapplicable: []InapplicableAnswer{
				{At: tm(1), Reason: "stale"}, {At: tm(2), Reason: "late", Answer: raw(`{"retry":false}`)},
			},
			Counted: true, ReceivedAt: tm(1),
		})
	checkEmbedded[Worktree, worktreeRow](t, h,
		Worktree{Unit: ids.New[ids.ItemID]()},
		Worktree{
			Project: project, Unit: unit, Needed: true, ChangesCode: true, RequestedBy: "plan", Ready: true, Rebuild: true,
			Path: "/work/u", Branch: "task/u", StartCommit: "0123abcd", StartSource: "unit", StartUnit: items[0],
			PreparedAt: tp(1), UpdatedAt: tm(2),
		})
	checkEmbedded[UnitRecord, unitRecordRow](t, h,
		UnitRecord{Unit: ids.New[ids.ItemID]()},
		UnitRecord{Unit: ids.New[ids.ItemID](), CheckFailures: []CheckFailure{}},
		UnitRecord{
			Project: project, Unit: unit, HandedPlanVersion: 3,
			PendingReturn: &PendingReturn{Kind: "review", Run: ids.New[ids.RunID](), At: tm(1)},
			EngineCheck:   &EngineCheck{Submission: ids.New[ids.SubmissionID](), At: tm(2)},
			CheckFailures: []CheckFailure{{At: tm(3), Reason: "lint"}, {At: tm(4), Reason: "test"}},
			UrgentBranch:  "release",
			UpdatedAt:     tm(5),
		})
	checkEmbedded[TaskRecord, taskRecordRow](t, h,
		TaskRecord{Task: ids.New[ids.ItemID]()},
		TaskRecord{Project: project, Task: unit, ArchitectReturned: true, UpdatedAt: tm(6)},
		TaskRecord{Project: project, Task: ids.New[ids.ItemID](), ArchitectReturned: false, UpdatedAt: tm(7)})
	checkEmbedded[HoldMark, holdMarkRow](t, h,
		HoldMark{Hold: "hold-b"},
		HoldMark{Project: project, Unit: unit, Hold: "hold-a", Report: 3, ReReview: true, Loop: "review"})
}

package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

// answer returns a ledger write that gives r.
func answer[I, R any](r R) func(context.Context, *gorm.DB, I) (R, error) {
	return func(context.Context, *gorm.DB, I) (R, error) { return r, nil }
}

// refuse returns a ledger write that fails with err.
func refuse[I, R any](err error) func(context.Context, *gorm.DB, I) (R, error) {
	return func(context.Context, *gorm.DB, I) (R, error) {
		var zero R
		return zero, err
	}
}

// refusingFake returns a fake whose every write method flow uses fails with
// err.
func refusingFake(err error) *ledgertest.Fake {
	return &ledgertest.Fake{
		CreateItemsFunc:         refuse[ledger.CreateInput, ledger.CreateResult](err),
		RecordEventFunc:         refuse[ledger.EventInput, ledger.EventResult](err),
		UpdateItemFunc:          refuse[ledger.UpdateInput, ledger.Outcome](err),
		StartWaitFunc:           refuse[ledger.WaitInput, ledger.Outcome](err),
		CancelWaitFunc:          refuse[ledger.WaitInput, ledger.Outcome](err),
		PlaceHoldFunc:           refuse[ledger.HoldInput, ledger.HoldResult](err),
		UpdateHoldFunc:          refuse[ledger.HoldUpdateInput, ledger.Outcome](err),
		ReleaseHoldFunc:         refuse[ledger.HoldReleaseInput, ledger.Outcome](err),
		RegisterPlanVersionFunc: refuse[ledger.PlanVersionInput, ledger.PlanVersionResult](err),
		RegisterSubmissionFunc:  refuse[ledger.SubmissionInput, ledger.SubmissionResult](err),
		RepointSubmissionFunc:   refuse[ledger.RepointInput, ledger.Outcome](err),
		RecordSizeFunc:          refuse[ledger.SizeInput, ledger.Outcome](err),
		RecordDecisionFunc:      refuse[ledger.DecisionInput, ledger.DecisionResult](err),
		RaisePendingFunc:        refuse[ledger.PendingInput, ledger.PendingResult](err),
		NotePendingFunc:         refuse[ledger.PendingNoteInput, ledger.Outcome](err),
		AnswerPendingFunc:       refuse[ledger.PendingAnswerInput, ledger.Outcome](err),
		WithdrawPendingFunc:     refuse[ledger.PendingWithdrawInput, ledger.Outcome](err),
		CorrectFunc:             refuse[ledger.CorrectionInput, ledger.Outcome](err),
		DeleteEventFunc:         refuse[ledger.DeleteInput, ledger.Outcome](err),
	}
}

// byPair is a port By and the ledger By it becomes.
type byPair struct {
	port   port.By
	ledger ledger.By
}

// The By values of the cases: together they set every registrant kind, every
// cause kind and every field of Registrant and Cause.
var (
	byEvent = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Cause: port.Cause{Kind: port.CauseKindEvent, Event: "ev-9"}, Reason: "after the event"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: ledger.Cause{Kind: ledger.CauseKindEvent, Event: "ev-9"}, Reason: "after the event"},
	}
	byDecision = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Cause: port.Cause{Kind: port.CauseKindDecision, Decision: "dec-9"}, Reason: "as decided"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "dec-9"}, Reason: "as decided"},
	}
	byPending = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Cause: port.Cause{Kind: port.CauseKindPending, Pending: "pend-9"}, Reason: "as answered"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pend-9"}, Reason: "as answered"},
	}
	byRunCause = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Cause: port.Cause{Kind: port.CauseKindRun, Run: "run-9"}, Reason: "as the run found"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-9"}, Reason: "as the run found"},
	}
	byReport = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Cause: port.Cause{Kind: port.CauseKindTrainReport, Report: 17}, Reason: "as the train reported"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: ledger.Cause{Kind: ledger.CauseKindTrainReport, Report: 17}, Reason: "as the train reported"},
	}
	byControl = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindControl, Control: "ctl-1"}, Cause: port.Cause{Kind: port.CauseKindControl, Control: "ctl-1"}, Reason: "the user asked"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "ctl-1"}, Cause: ledger.Cause{Kind: ledger.CauseKindControl, Control: "ctl-1"}, Reason: "the user asked"},
	}
	byRun = byPair{
		port.By{Registrant: port.Registrant{Kind: port.RegistrantKindRun, Run: "run-1"}, Reason: "the session reported"},
		ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-1"}, Reason: "the session reported"},
	}
)

// writeCase is one port write, the ledger call it must become and the port
// result the scripted ledger result must become.
type writeCase struct {
	name   string
	write  port.LedgerWrite
	script func(f *ledgertest.Fake)
	method string
	input  any
	want   port.WriteResult
}

func ptr[T any](v T) *T { return &v }

var sizeFields = port.ChangeSize{
	Files: 3, CodeAdded: 40, CodeDeleted: 4, TestAdded: 50, TestDeleted: 5,
	DocAdded: 6, DocDeleted: 1, GeneratedAdded: 7, GeneratedDeleted: 2,
}

// writeCases returns at least one case per write operation, each setting
// every field of the operation's input.
func writeCases() []writeCase {
	changed := []ids.ItemID{"task-1", "unit-1"}
	return []writeCase{
		{
			name: "create items",
			write: port.CreateItems{
				Project: "proj-a",
				Tasks: []port.NewTask{{
					Ref: "t", Title: "Task", Origin: port.Origin{Requirement: "req-1", Report: "rep-1"}, Scope: "scope",
					DoneCriteria: "done when", TargetBranch: "main", Interfaces: "interfaces",
				}},
				Units: []port.NewUnit{
					{
						Ref: "u", Task: port.ItemRef{Ref: "t"}, Title: "Unit", Priority: port.PriorityHigh, Urgent: true, Theme: true, Fix: true,
						IntroducedBy: &port.IntroducedBy{Units: []ids.ItemID{"unit-0"}, Unknown: "also unknown"},
					},
					{Ref: "u2", Task: port.ItemRef{ID: "task-0"}, Title: "Unit without a priority"},
				},
				WorkItems: []port.NewWorkItem{{Ref: "w", Unit: port.ItemRef{Ref: "u"}, Number: "W1", Title: "Work item"}},
				Dependencies: []port.NewDependency{{
					Waiting: port.ItemRef{Ref: "u2"}, On: port.ItemRef{ID: "unit-0"}, Until: port.UntilApproved, Blocks: port.BlocksBoard, Reason: "needs it",
				}},
				By: byEvent.port,
			},
			script: func(f *ledgertest.Fake) {
				f.CreateItemsFunc = answer[ledger.CreateInput](ledger.CreateResult{
					Items: map[string]ids.ItemID{"t": "task-1", "u": "unit-1", "u2": "unit-2", "w": "wi-1"}, Changed: changed,
				})
			},
			method: "CreateItems",
			input: ledger.CreateInput{
				Project: "proj-a",
				Tasks: []ledger.NewTask{{
					Ref: "t", Title: "Task", Origin: ledger.Origin{Requirement: "req-1", Report: "rep-1"}, Scope: "scope",
					DoneCriteria: "done when", TargetBranch: "main", Interfaces: "interfaces",
				}},
				Units: []ledger.NewUnit{
					{
						Ref: "u", Task: ledger.ItemRef{Ref: "t"}, Title: "Unit", Priority: ledger.PriorityHigh, Urgent: true, Theme: true, Fix: true,
						IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"unit-0"}, Unknown: "also unknown"},
					},
					{Ref: "u2", Task: ledger.ItemRef{ID: "task-0"}, Title: "Unit without a priority"},
				},
				WorkItems: []ledger.NewWorkItem{{Ref: "w", Unit: ledger.ItemRef{Ref: "u"}, Number: "W1", Title: "Work item"}},
				Dependencies: []ledger.NewDependency{{
					Waiting: ledger.ItemRef{Ref: "u2"}, On: ledger.ItemRef{ID: "unit-0"}, Until: ledger.UntilApproved, Blocks: ledger.BlocksBoard, Reason: "needs it",
				}},
				By: byEvent.ledger,
			},
			want: port.WriteResult{
				Changed: changed, Applied: true, Items: map[string]ids.ItemID{"t": "task-1", "u": "unit-1", "u2": "unit-2", "w": "wi-1"},
			},
		},
		{
			name:  "record event",
			write: port.RecordEvent{Item: "unit-1", Payload: port.Approved{Submission: "sub-1"}, By: byDecision.port},
			script: func(f *ledgertest.Fake) {
				f.RecordEventFunc = answer[ledger.EventInput](ledger.EventResult{Event: "ev-1", Approval: "ap-1", Changed: changed})
			},
			method: "RecordEvent",
			input:  ledger.EventInput{Item: "unit-1", Payload: ledger.Approved{Submission: "sub-1"}, By: byDecision.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true, Event: "ev-1", Approval: "ap-1"},
		},
		{
			name:  "record event repeated",
			write: port.RecordEvent{Item: "wi-1", Payload: port.Completed{}, By: byRun.port},
			script: func(f *ledgertest.Fake) {
				f.RecordEventFunc = answer[ledger.EventInput](ledger.EventResult{Event: "ev-0", Duplicate: true})
			},
			method: "RecordEvent",
			input:  ledger.EventInput{Item: "wi-1", Payload: ledger.Completed{}, By: byRun.ledger},
			want:   port.WriteResult{Duplicate: true, Event: "ev-0"},
		},
		{
			name: "update item",
			write: port.UpdateItem{
				Item: "unit-1", Title: ptr("New title"), Scope: ptr("New scope"), DoneCriteria: ptr("New criteria"),
				Priority: ptr(port.PriorityNormal), Urgent: ptr(false), Theme: ptr(true), IntroducedBy: &port.IntroducedBy{Unknown: "not found"},
				AddDependencies:    []port.DependencySpec{{On: "unit-3", Until: port.UntilLanded, Blocks: port.BlocksStart, Reason: "add"}},
				RemoveDependencies: []port.DependencySpec{{On: "unit-4", Until: port.UntilStarted, Blocks: port.BlocksPlan, Reason: "remove"}},
				By:                 byControl.port,
			},
			script: func(f *ledgertest.Fake) {
				f.UpdateItemFunc = answer[ledger.UpdateInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "UpdateItem",
			input: ledger.UpdateInput{
				Item: "unit-1", Title: ptr("New title"), Scope: ptr("New scope"), DoneCriteria: ptr("New criteria"),
				Priority: ptr(ledger.PriorityNormal), Urgent: ptr(false), Theme: ptr(true), IntroducedBy: &ledger.IntroducedBy{Unknown: "not found"},
				AddDependencies:    []ledger.DependencySpec{{On: "unit-3", Until: ledger.UntilLanded, Blocks: ledger.BlocksStart, Reason: "add"}},
				RemoveDependencies: []ledger.DependencySpec{{On: "unit-4", Until: ledger.UntilStarted, Blocks: ledger.BlocksPlan, Reason: "remove"}},
				By:                 byControl.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name:   "update item changing nothing",
			write:  port.UpdateItem{Item: "unit-1", By: byEvent.port},
			script: func(f *ledgertest.Fake) { f.UpdateItemFunc = answer[ledger.UpdateInput](ledger.Outcome{}) },
			method: "UpdateItem",
			input:  ledger.UpdateInput{Item: "unit-1", By: byEvent.ledger},
			want:   port.WriteResult{},
		},
		{
			name:  "start wait",
			write: port.StartWait{Unit: "unit-1", On: "unit-2", By: byPending.port},
			script: func(f *ledgertest.Fake) {
				f.StartWaitFunc = answer[ledger.WaitInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "StartWait",
			input:  ledger.WaitInput{Unit: "unit-1", On: "unit-2", By: byPending.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name:   "cancel wait already cancelled",
			write:  port.CancelWait{Unit: "unit-1", On: "unit-2", By: byRunCause.port},
			script: func(f *ledgertest.Fake) { f.CancelWaitFunc = answer[ledger.WaitInput](ledger.Outcome{}) },
			method: "CancelWait",
			input:  ledger.WaitInput{Unit: "unit-1", On: "unit-2", By: byRunCause.ledger},
			want:   port.WriteResult{},
		},
		{
			name: "place hold",
			write: port.PlaceHold{
				Item: "unit-1", Reason: "waits-for-answer", Detail: "which target branch", Counterpart: "unit-2",
				Awaiting: port.HoldAwaiting{Pending: "pend-1", Change: "plan lands"}, By: byReport.port,
			},
			script: func(f *ledgertest.Fake) {
				f.PlaceHoldFunc = answer[ledger.HoldInput](ledger.HoldResult{Hold: "hold-1", Changed: changed})
			},
			method: "PlaceHold",
			input: ledger.HoldInput{
				Item: "unit-1", Reason: "waits-for-answer", Detail: "which target branch", Counterpart: "unit-2",
				Awaiting: ledger.HoldAwaiting{Pending: "pend-1", Change: "plan lands"}, By: byReport.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true, Hold: "hold-1"},
		},
		{
			name:  "update hold",
			write: port.UpdateHold{Hold: "hold-1", Awaiting: port.HoldAwaiting{Change: "the plan lands"}, By: byEvent.port},
			script: func(f *ledgertest.Fake) {
				f.UpdateHoldFunc = answer[ledger.HoldUpdateInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "UpdateHold",
			input:  ledger.HoldUpdateInput{Hold: "hold-1", Awaiting: ledger.HoldAwaiting{Change: "the plan lands"}, By: byEvent.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name:  "release hold",
			write: port.ReleaseHold{Hold: "hold-1", By: byDecision.port},
			script: func(f *ledgertest.Fake) {
				f.ReleaseHoldFunc = answer[ledger.HoldReleaseInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "ReleaseHold",
			input:  ledger.HoldReleaseInput{Hold: "hold-1", By: byDecision.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name: "register plan version",
			write: port.RegisterPlanVersion{
				Item: "unit-1", CopyPath: "plans/unit-1.md", Digest: "sha256:aa", NeedsWorktree: true, ChangesCode: true,
				Credentials: []string{"REGISTRY_USER"}, By: byRun.port,
			},
			script: func(f *ledgertest.Fake) {
				f.RegisterPlanVersionFunc = answer[ledger.PlanVersionInput](ledger.PlanVersionResult{Version: 3, Event: "ev-3", Changed: changed})
			},
			method: "RegisterPlanVersion",
			input: ledger.PlanVersionInput{
				Item: "unit-1", CopyPath: "plans/unit-1.md", Digest: "sha256:aa", NeedsWorktree: true, ChangesCode: true,
				Credentials: []string{"REGISTRY_USER"}, By: byRun.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true, Event: "ev-3", Version: 3},
		},
		{
			name: "register submission",
			write: port.RegisterSubmission{
				Unit: "unit-1", PlanVersion: 3, Commits: &port.CommitRange{Base: "c0", Tip: "c9"},
				Evidence: &port.Artifact{Path: "evidence.md", Digest: "d1"}, Report: &port.Artifact{Path: "report.md", Digest: "d2"},
				Export: &port.Artifact{Path: "export.tar", Digest: "d3"}, Size: ptr(sizeFields), By: byPending.port,
			},
			script: func(f *ledgertest.Fake) {
				f.RegisterSubmissionFunc = answer[ledger.SubmissionInput](ledger.SubmissionResult{Submission: "sub-1", Event: "ev-4", Changed: changed})
			},
			method: "RegisterSubmission",
			input: ledger.SubmissionInput{
				Unit: "unit-1", PlanVersion: 3, Commits: &ledger.CommitRange{Base: "c0", Tip: "c9"},
				Evidence: &ledger.Artifact{Path: "evidence.md", Digest: "d1"}, Report: &ledger.Artifact{Path: "report.md", Digest: "d2"},
				Export: &ledger.Artifact{Path: "export.tar", Digest: "d3"}, Size: ptr(ledger.ChangeSize(sizeFields)), By: byPending.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true, Event: "ev-4", Submission: "sub-1"},
		},
		{
			name:  "register submission without commits",
			write: port.RegisterSubmission{Unit: "unit-1", PlanVersion: 1, By: byEvent.port},
			script: func(f *ledgertest.Fake) {
				f.RegisterSubmissionFunc = answer[ledger.SubmissionInput](ledger.SubmissionResult{Submission: "sub-2", Event: "ev-5"})
			},
			method: "RegisterSubmission",
			input:  ledger.SubmissionInput{Unit: "unit-1", PlanVersion: 1, By: byEvent.ledger},
			want:   port.WriteResult{Applied: true, Event: "ev-5", Submission: "sub-2"},
		},
		{
			name:  "repoint submission",
			write: port.RepointSubmission{Submission: "sub-1", PlanVersion: 4, By: byControl.port},
			script: func(f *ledgertest.Fake) {
				f.RepointSubmissionFunc = answer[ledger.RepointInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "RepointSubmission",
			input:  ledger.RepointInput{Submission: "sub-1", PlanVersion: 4, By: byControl.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name:  "record size",
			write: port.RecordSize{Event: "ev-6", Size: sizeFields, By: byReport.port},
			script: func(f *ledgertest.Fake) {
				f.RecordSizeFunc = answer[ledger.SizeInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "RecordSize",
			input:  ledger.SizeInput{Event: "ev-6", Size: ledger.ChangeSize(sizeFields), By: byReport.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name: "record decision",
			write: port.RecordDecision{
				Project: "proj-a", Item: "unit-1", Source: port.DecisionSourceSession, Question: "Which one?", Options: []string{"a", "b"},
				Choice: "a", Rationale: "simpler", Undo: "switch to b", Basis: &port.Basis{Grant: "grant-1", Pending: "pend-1"},
				RejectedIssues: []string{"i-1"}, By: byRun.port,
			},
			script: func(f *ledgertest.Fake) {
				f.RecordDecisionFunc = answer[ledger.DecisionInput](ledger.DecisionResult{Decision: "dec-1", Changed: changed})
			},
			method: "RecordDecision",
			input: ledger.DecisionInput{
				Project: "proj-a", Item: "unit-1", Source: ledger.DecisionSourceSession, Question: "Which one?", Options: []string{"a", "b"},
				Choice: "a", Rationale: "simpler", Undo: "switch to b", Basis: &ledger.Basis{Grant: "grant-1", Pending: "pend-1"},
				RejectedIssues: []string{"i-1"}, By: byRun.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true, Decision: "dec-1"},
		},
		{
			name:  "record decision repeated",
			write: port.RecordDecision{Project: "proj-a", Source: port.DecisionSourceUser, Question: "Go on?", Choice: "yes", By: byRun.port},
			script: func(f *ledgertest.Fake) {
				f.RecordDecisionFunc = answer[ledger.DecisionInput](ledger.DecisionResult{Decision: "dec-0", Duplicate: true})
			},
			method: "RecordDecision",
			input:  ledger.DecisionInput{Project: "proj-a", Source: ledger.DecisionSourceUser, Question: "Go on?", Choice: "yes", By: byRun.ledger},
			want:   port.WriteResult{Duplicate: true, Decision: "dec-0"},
		},
		{
			name: "raise pending",
			write: port.RaisePending{
				Subject: port.PendingSubject{Project: "proj-a", Item: "unit-1", TargetBranch: "main", Credential: "REGISTRY_USER", Report: "rep-1"},
				Kind:    port.PendingKindBlocker, Raiser: "run-2", Stops: port.PendingStopsItem, Question: "Which branch?",
				Background: "two candidates", Options: []string{"main", "next"}, Recommendation: "main", By: byRunCause.port,
			},
			script: func(f *ledgertest.Fake) {
				f.RaisePendingFunc = answer[ledger.PendingInput](ledger.PendingResult{Pending: "pend-2", Changed: changed})
			},
			method: "RaisePending",
			input: ledger.PendingInput{
				Subject: ledger.PendingSubject{Project: "proj-a", Item: "unit-1", TargetBranch: "main", Credential: "REGISTRY_USER", Report: "rep-1"},
				Kind:    ledger.PendingKindBlocker, Raiser: "run-2", Stops: ledger.PendingStopsItem, Question: "Which branch?",
				Background: "two candidates", Options: []string{"main", "next"}, Recommendation: "main", By: byRunCause.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true, Pending: "pend-2"},
		},
		{
			name:  "note pending",
			write: port.NotePending{Pending: "pend-2", Text: "still open", By: byEvent.port},
			script: func(f *ledgertest.Fake) {
				f.NotePendingFunc = answer[ledger.PendingNoteInput](ledger.Outcome{Applied: true})
			},
			method: "NotePending",
			input:  ledger.PendingNoteInput{Pending: "pend-2", Text: "still open", By: byEvent.ledger},
			want:   port.WriteResult{Applied: true},
		},
		{
			name:  "answer pending",
			write: port.AnswerPending{Pending: "pend-2", Text: "use main", By: byControl.port},
			script: func(f *ledgertest.Fake) {
				f.AnswerPendingFunc = answer[ledger.PendingAnswerInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "AnswerPending",
			input:  ledger.PendingAnswerInput{Pending: "pend-2", Text: "use main", By: byControl.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name:  "withdraw pending",
			write: port.WithdrawPending{Pending: "pend-2", By: byDecision.port},
			script: func(f *ledgertest.Fake) {
				f.WithdrawPendingFunc = answer[ledger.PendingWithdrawInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "WithdrawPending",
			input:  ledger.PendingWithdrawInput{Pending: "pend-2", By: byDecision.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name: "correct an event",
			write: port.Correct{
				Event: "ev-7",
				EventFix: &port.EventFix{
					Reason: ptr("the right reason"), Cause: &port.Cause{Kind: port.CauseKindDecision, Decision: "dec-1"},
					IssueTexts: map[string]string{"i-1": "clearer text"},
				},
				By: byControl.port,
			},
			script: func(f *ledgertest.Fake) {
				f.CorrectFunc = answer[ledger.CorrectionInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "Correct",
			input: ledger.CorrectionInput{
				Event: "ev-7",
				EventFix: &ledger.EventFix{
					Reason: ptr("the right reason"), Cause: &ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "dec-1"},
					IssueTexts: map[string]string{"i-1": "clearer text"},
				},
				By: byControl.ledger,
			},
			want: port.WriteResult{Changed: changed, Applied: true},
		},
		{
			name:  "correct an event clearing its cause",
			write: port.Correct{Event: "ev-7", EventFix: &port.EventFix{Cause: &port.Cause{}}, By: byControl.port},
			script: func(f *ledgertest.Fake) {
				f.CorrectFunc = answer[ledger.CorrectionInput](ledger.Outcome{Applied: true})
			},
			method: "Correct",
			input:  ledger.CorrectionInput{Event: "ev-7", EventFix: &ledger.EventFix{Cause: &ledger.Cause{}}, By: byControl.ledger},
			want:   port.WriteResult{Applied: true},
		},
		{
			name: "correct a decision",
			write: port.Correct{
				Decision: "dec-1",
				DecisionFix: &port.DecisionFix{
					Question: ptr("Which one, really?"), Options: []string{}, Choice: ptr("b"), Rationale: ptr("safer"),
					Undo: ptr("switch back"), Basis: &port.Basis{Pending: "pend-1"},
				},
				By: byControl.port,
			},
			script: func(f *ledgertest.Fake) {
				f.CorrectFunc = answer[ledger.CorrectionInput](ledger.Outcome{Applied: true})
			},
			method: "Correct",
			input: ledger.CorrectionInput{
				Decision: "dec-1",
				DecisionFix: &ledger.DecisionFix{
					Question: ptr("Which one, really?"), Options: []string{}, Choice: ptr("b"), Rationale: ptr("safer"),
					Undo: ptr("switch back"), Basis: &ledger.Basis{Pending: "pend-1"},
				},
				By: byControl.ledger,
			},
			want: port.WriteResult{Applied: true},
		},
		{
			name:  "delete event",
			write: port.DeleteEvent{Event: "ev-8", By: byControl.port},
			script: func(f *ledgertest.Fake) {
				f.DeleteEventFunc = answer[ledger.DeleteInput](ledger.Outcome{Applied: true, Changed: changed})
			},
			method: "DeleteEvent",
			input:  ledger.DeleteInput{Event: "ev-8", By: byControl.ledger},
			want:   port.WriteResult{Changed: changed, Applied: true},
		},
	}
}

// TestLedgerWriteOps checks that each write operation calls the ledger's
// method of the same operation once, in the caller's transaction, with every
// input field converted, and that the result comes back mapped.
func TestLedgerWriteOps(t *testing.T) {
	t.Parallel()
	var covered []port.WriteOp
	for _, c := range writeCases() {
		covered = append(covered, c.write.Op())
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := &ledgertest.Fake{}
			c.script(f)
			tx := &gorm.DB{}
			got, err := NewLedger(nil, f).Write(tenantCtx(t), tx, c.write)
			if err != nil {
				t.Fatalf("Write: %v", err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("result %+v, want %+v", got, c.want)
			}
			want := []ledgertest.Call{{Method: c.method, Tx: tx, Args: []any{c.input}}}
			if calls := f.Calls(); !sameCalls(calls, want) {
				t.Errorf("ledger calls %+v, want %+v", calls, want)
			}
		})
	}
	for _, op := range port.WriteOp("").Values() {
		if !slices.Contains(covered, op) {
			t.Errorf("no case performs %s", op)
		}
	}
}

// TestLedgerWriteErrors checks that the ledger's refusals of a write come back
// as the port's errors, without the ledger's texts, and that a request the
// port's types do not allow is refused before the ledger is called.
func TestLedgerWriteErrors(t *testing.T) {
	t.Parallel()
	update := port.UpdateItem{
		Item: "unit-1", AddDependencies: []port.DependencySpec{{On: "unit-2", Until: port.UntilLanded, Blocks: port.BlocksStart, Reason: "r"}},
		By: byRun.port,
	}
	write := func(t *testing.T, ledgerErr error, w port.LedgerWrite) error {
		t.Helper()
		f := refusingFake(ledgerErr)
		_, err := NewLedger(nil, f).Write(tenantCtx(t), &gorm.DB{}, w)
		if err == nil {
			t.Fatalf("Write(%s) succeeded, want an error", w.Op())
		}
		if n := len(f.Calls()); n != 1 {
			t.Errorf("Write(%s) made %d ledger calls, want 1", w.Op(), n)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("error %q carries the ledger's text", err)
		}
		return err
	}
	t.Run("text", func(t *testing.T) {
		t.Parallel()
		err := write(t, &ledger.TextError{
			Field: "UpdateInput.AddDependencies[0].Reason", Line: 1, Problem: ledger.TextProblemNotOneLine,
			Escaped: "secret words", Message: "UpdateInput.AddDependencies[0].Reason: secret words",
		}, update)
		text := asPort[*port.TextError](t, err)
		if text.Field != "UpdateInput.AddDependencies[0].Reason" || text.Line != 1 || text.Problem != port.TextProblemNotOneLine {
			t.Errorf("text error %#v, want the ledger's field path, line and problem", text)
		}
	})
	t.Run("cycle", func(t *testing.T) {
		t.Parallel()
		err := write(t, &ledger.CycleError{Items: []ids.ItemID{"unit-1", "unit-2", "unit-1"}}, update)
		if cycle := asPort[*port.CycleError](t, err); !reflect.DeepEqual(cycle.Items, []ids.ItemID{"unit-1", "unit-2", "unit-1"}) {
			t.Errorf("cycle items %v, want the ledger's", cycle.Items)
		}
	})
	t.Run("ended item", func(t *testing.T) {
		t.Parallel()
		err := write(t, fmt.Errorf("%w: unit-1 secret", ledger.ErrEnded), port.StartWait{Unit: "unit-1", On: "unit-2", By: byRun.port})
		if !errors.Is(err, port.ErrEnded) || !strings.Contains(err.Error(), string(port.WriteOpStartWait)) {
			t.Errorf("error %v, want port.ErrEnded naming the operation", err)
		}
	})
	t.Run("form rule", func(t *testing.T) {
		t.Parallel()
		err := write(t, fmt.Errorf("%w: HoldInput.Reason: secret", ledger.ErrForm), port.PlaceHold{Item: "unit-1", By: byRun.port})
		if !errors.Is(err, port.ErrForm) || !strings.Contains(err.Error(), string(port.WriteOpPlaceHold)) {
			t.Errorf("error %v, want port.ErrForm naming the operation", err)
		}
	})
	t.Run("duplicate registration", func(t *testing.T) {
		t.Parallel()
		err := write(t, &ledger.AnsweredError{Existing: ledger.PendingAnswer{Text: "use main"}}, port.AnswerPending{Pending: "pend-1", Text: "use next", By: byControl.port})
		if answered := asPort[*port.AnsweredError](t, err); answered.Existing != "use main" {
			t.Errorf("answered error %#v, want the existing answer", answered)
		}
	})
	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		err := write(t, &ledger.NotFoundError{Kind: ledger.RecordKindHold, ID: "hold-1"}, port.ReleaseHold{Hold: "hold-1", By: byRun.port})
		if nf := asPort[*port.NotFoundError](t, err); *nf != (port.NotFoundError{Kind: port.RecordKindHold, ID: "hold-1"}) {
			t.Errorf("not found %#v, want the hold", nf)
		}
	})
	t.Run("target not found", func(t *testing.T) {
		t.Parallel()
		err := write(t, &ledger.TargetNotFoundError{Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: "unit-2"}, update)
		want := port.TargetNotFoundError{Role: port.TargetRoleCounterpart, Kind: port.RecordKindItem, ID: "unit-2"}
		if target := asPort[*port.TargetNotFoundError](t, err); *target != want {
			t.Errorf("target not found %#v, want %#v", target, want)
		}
	})
	t.Run("delete refused", func(t *testing.T) {
		t.Parallel()
		err := write(t, &ledger.DeleteRefusedError{Refusal: ledger.DeleteRefusalUnitStart}, port.DeleteEvent{Event: "ev-1", By: byControl.port})
		if refused := asPort[*port.DeleteRefusedError](t, err); refused.Refusal != port.DeleteRefusalUnitStart {
			t.Errorf("delete refused %#v, want the unit's start", refused)
		}
	})
	t.Run("request outside the port's types", func(t *testing.T) {
		t.Parallel()
		for _, c := range []struct {
			name  string
			write port.LedgerWrite
		}{
			{"nil write", nil},
			{"pointer to an operation", &port.DeleteEvent{Event: "ev-1", By: byControl.port}},
			{"event without a payload", port.RecordEvent{Item: "unit-1", By: byRun.port}},
			{"payload enum", port.RecordEvent{Item: "unit-1", Payload: port.Unboarded{Reason: "nonsense"}, By: byRun.port}},
			{"registrant kind", port.StartWait{Unit: "unit-1", On: "unit-2", By: port.By{Registrant: port.Registrant{Kind: "nonsense"}}}},
			{"cause kind", port.StartWait{Unit: "unit-1", On: "unit-2", By: port.By{Cause: port.Cause{Kind: "nonsense"}}}},
			{"priority", port.UpdateItem{Item: "unit-1", Priority: ptr(port.Priority("nonsense")), By: byRun.port}},
			{"dependency step", port.CreateItems{Project: "proj-a", Dependencies: []port.NewDependency{{Until: "nonsense"}}, By: byRun.port}},
			{"decision source", port.RecordDecision{Project: "proj-a", Source: "nonsense", By: byRun.port}},
			{"pending kind", port.RaisePending{Kind: "nonsense", Stops: port.PendingStopsItem, By: byRun.port}},
			{"corrected cause", port.Correct{Event: "ev-1", EventFix: &port.EventFix{Cause: &port.Cause{Kind: "nonsense"}}, By: byRun.port}},
		} {
			f := &ledgertest.Fake{}
			_, err := NewLedger(nil, f).Write(tenantCtx(t), &gorm.DB{}, c.write)
			if !errors.Is(err, port.ErrInvalid) || strings.Contains(fmt.Sprint(err), "nonsense") {
				t.Errorf("%s: error %v, want port.ErrInvalid without the value", c.name, err)
			}
			if calls := f.Calls(); len(calls) != 0 {
				t.Errorf("%s: ledger calls %+v, want none", c.name, calls)
			}
		}
	})
}

// TestLedgerWriteRecoverable checks, for every write operation, that
// port.IsRecoverable holds exactly for the ledger's refusals that write
// nothing, and that an error the port has no class for keeps its cause.
func TestLedgerWriteRecoverable(t *testing.T) {
	t.Parallel()
	storage := errors.New("database is locked at /srv/ledger.db")
	for _, c := range []struct {
		name        string
		err         error
		recoverable bool
		keepsCause  bool
	}{
		{"target not found", &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "ev-1"}, true, false},
		{"cycle", &ledger.CycleError{Items: []ids.ItemID{"unit-1", "unit-1"}}, true, false},
		{"text", &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemTooLong, Got: 201, Limit: 200}, true, false},
		{"answered", &ledger.AnsweredError{Existing: ledger.PendingAnswer{Text: "yes"}}, true, false},
		{"delete refused", &ledger.DeleteRefusedError{Refusal: ledger.DeleteRefusalCreation}, true, false},
		{"not found", &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-1"}, false, false},
		{"ended", ledger.ErrEnded, false, false},
		{"form", fmt.Errorf("%w: By.Registrant", ledger.ErrForm), false, false},
		{"storage failure", storage, false, true},
		{"not a transaction", fmt.Errorf("pipeline: run: %w", dbtx.ErrNotTransaction), false, true},
		{"cancelled", context.Canceled, false, true},
		{"text problem without a port value", &ledger.TextError{Field: "By.Reason", Problem: "no-such-problem"}, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			for _, w := range writeCases() {
				f := refusingFake(c.err)
				_, err := NewLedger(nil, f).Write(tenantCtx(t), &gorm.DB{}, w.write)
				if err == nil {
					t.Errorf("%s: no error", w.name)
					continue
				}
				if got := port.IsRecoverable(err); got != c.recoverable {
					t.Errorf("%s: IsRecoverable(%v) = %v, want %v", w.name, err, got, c.recoverable)
				}
				if c.keepsCause && !errors.Is(err, c.err) {
					t.Errorf("%s: error %v does not keep its cause", w.name, err)
				}
				if strings.Contains(err.Error(), "/srv/") {
					t.Errorf("%s: error %q carries the ledger's text", w.name, err)
				}
				if n := len(f.Calls()); n != 1 {
					t.Errorf("%s: %d ledger calls, want 1", w.name, n)
				}
			}
		})
	}
}

// TestLedgerWriteNeedsTx checks that every write operation with a nil tx is
// refused with port.ErrInvalid before the ledger is called.
func TestLedgerWriteNeedsTx(t *testing.T) {
	t.Parallel()
	for _, c := range writeCases() {
		f := &ledgertest.Fake{}
		c.script(f)
		_, err := NewLedger(nil, f).Write(tenantCtx(t), nil, c.write)
		if !errors.Is(err, port.ErrInvalid) {
			t.Errorf("%s with a nil tx: error %v, want port.ErrInvalid", c.name, err)
		}
		if calls := f.Calls(); len(calls) != 0 {
			t.Errorf("%s with a nil tx: ledger calls %+v, want none", c.name, calls)
		}
	}
}

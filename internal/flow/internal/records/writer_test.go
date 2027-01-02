package records_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

const project ids.ProjectID = "project-a"

func at(n int) time.Time { return time.Unix(1_700_000_000+int64(n)*60, 0).UTC() }

func ptr[T any](v T) *T { return &v }

type rig struct {
	t   *testing.T
	s   *store.Store
	w   *records.Writer
	ctx context.Context
}

func open(t *testing.T) rig {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return rig{t: t, s: s, w: records.NewWriter(s), ctx: tenanttest.Enter(t, t.Context(), "tenant-one")}
}

func (r rig) tx(fn func(ctx context.Context, tx *gorm.DB) error) error {
	return r.s.Transact(r.ctx, fn)
}

func (r rig) write(w core.FlowWrite, at time.Time) error {
	return r.tx(func(ctx context.Context, tx *gorm.DB) error { return r.w.Write(ctx, tx, project, w, at) })
}

func (r rig) apply(at time.Time, ws ...core.FlowWrite) {
	r.t.Helper()
	for _, w := range ws {
		if err := r.write(w, at); err != nil {
			r.t.Fatalf("Write %T: %v", w, err)
		}
	}
}

// same fails t unless err is nil and got and want encode to the same JSON,
// which compares times by instant.
func same[T any](t *testing.T, what string, got []T, err error, want ...T) {
	t.Helper()
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if err != nil || (len(got)+len(want) > 0 && string(g) != string(w)) {
		t.Errorf("%s: %s, %v\nwant %s", what, g, err, w)
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return raw
}

// TestWriteDemandRecords checks that requirements, grants, instructions, the
// policy and pauses are registered and then withdrawn, revoked, deleted or
// ended at the write's instant.
func TestWriteDemandRecords(t *testing.T) {
	r := open(t)
	spec := &flow.SubmitRequirement{
		Project: project, Statement: "a report page", DesignDocument: "docs/page.md",
		TargetBranch: "main", CompletionCriteria: "the page renders",
	}
	policy := flow.Policy{Engineers: 3, Retention: time.Hour}
	r.apply(at(1),
		core.RequirementWrite{Requirement: "req-a", Spec: spec, Words: "add a page", Control: "conv-a:submit", Conversation: "conv-a"},
		core.GrantWrite{
			Grant: "grant-a", Words: "may push",
			Terms:   &flow.GrantTerms{Scope: "push", Until: ptr(at(90)), Credentials: []string{"deploy"}},
			Control: "conv-a:grant",
		},
		core.GrantWrite{
			Grant: "grant-b", Words: "may comment", Pending: "pending-a",
			Terms: &flow.GrantTerms{Scope: "comment", UntilRevoked: true}, Control: "conv-a:answer",
		},
		core.InstructionWrite{Instruction: "instruction-a", Words: "prefer small units", Control: "conv-a:add"},
		core.PolicyWrite{Policy: policy, Control: "conv-a:policy"},
		core.PauseWrite{At: at(2), Control: "conv-a:pause"},
	)
	r.apply(at(3),
		core.RequirementWrite{Requirement: "req-a", Withdrawn: true},
		core.GrantWrite{Grant: "grant-a", Revoked: true, Control: "conv-a:revoke"},
		core.InstructionWrite{Instruction: "instruction-a", Deleted: true, Control: "conv-a:delete"},
		core.PauseWrite{At: at(4), Resumed: true, Control: "conv-a:resume"},
	)
	reqs, err := r.s.Requirements(r.ctx, nil, store.RequirementFilter{})
	same(t, "requirements", reqs, err, store.Requirement{
		ID: "req-a", Project: project, Words: "add a page", Statement: "a report page", DesignDoc: "docs/page.md",
		TargetBranch: "main", Completion: "the page renders", Conversation: "conv-a", Control: "conv-a:submit",
		SubmittedAt: at(1), WithdrawnAt: ptr(at(3)),
	})
	grants, err := r.s.Grants(r.ctx, nil, store.GrantFilter{})
	same(t, "grants", grants, err,
		store.Grant{
			ID: "grant-a", Project: project, No: 1, Words: "may push", Scope: "push", ExpiresAt: ptr(at(90)),
			Credentials: []string{"deploy"}, Source: records.GrantByUser, GrantedAt: at(1), RevokedAt: ptr(at(3)),
			Control: "conv-a:grant", RevokeControl: "conv-a:revoke",
		},
		store.Grant{
			ID: "grant-b", Project: project, No: 2, Words: "may comment", Scope: "comment",
			Source: records.GrantByPending, Pending: "pending-a", GrantedAt: at(1), Control: "conv-a:answer",
		})
	directives, err := r.s.Directives(r.ctx, nil, store.DirectiveFilter{IncludeDeleted: true})
	same(t, "directives", directives, err, store.Directive{
		ID: "instruction-a", Project: project, No: 1, Words: "prefer small units", AddedAt: at(1), DeletedAt: ptr(at(3)),
		Control: "conv-a:add", DeleteControl: "conv-a:delete",
	})
	policies, err := r.s.Policies(r.ctx, nil, []ids.ProjectID{project})
	same(t, "policies", policies, err, store.Policy{Project: project, Document: mustJSON(t, policy), Control: "conv-a:policy", UpdatedAt: at(1)})
	pauses, err := r.s.Pauses(r.ctx, nil, store.PeriodFilter{})
	same(t, "pauses", pauses, err, store.Pause{
		Project: project, No: 1, StartedAt: at(2), EndedAt: ptr(at(4)), PauseControl: "conv-a:pause", ResumeControl: "conv-a:resume",
	})

	again := core.RequirementWrite{Requirement: "req-b", Spec: spec, Words: "add a page", Control: "conv-a:submit"}
	if err := r.write(again, at(5)); !errors.Is(err, store.ErrConflict) {
		t.Errorf("registering another requirement under a used control: %v, want ErrConflict", err)
	}
}

// TestWriteDispatchStops checks that a stop starts, moves its retry time and
// ends, and that ending a stop not in force is ErrNotFound.
func TestWriteDispatchStops(t *testing.T) {
	r := open(t)
	reason := flow.DispatchStopUsageLimit
	steps := []struct {
		w    core.DispatchStopWrite
		want store.DispatchStop
	}{
		{
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: reason, Since: at(1), RetryAt: ptr(at(5))}},
			store.DispatchStop{Project: project, No: 1, Reason: string(reason), StartedAt: at(1), NextTryAt: ptr(at(5))},
		},
		{
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: reason, Since: at(1), RetryAt: ptr(at(9))}},
			store.DispatchStop{Project: project, No: 1, Reason: string(reason), StartedAt: at(1), NextTryAt: ptr(at(9))},
		},
		{
			core.DispatchStopWrite{Stop: core.DispatchStop{Reason: reason, Since: at(1)}, End: ptr(at(3))},
			store.DispatchStop{Project: project, No: 1, Reason: string(reason), StartedAt: at(1), EndedAt: ptr(at(3))},
		},
	}
	for i, s := range steps {
		r.apply(at(i+1), s.w)
		stops, err := r.s.DispatchStops(r.ctx, nil, store.PeriodFilter{})
		same(t, "dispatch stops", stops, err, s.want)
	}
	if err := r.write(steps[2].w, at(4)); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("ending a stop not in force: %v, want ErrNotFound", err)
	}
}

// TestWriteControlResult checks that a control's result updates the record
// created when the control was called, with its detail stored as
// DecodeControlDetail reads it, that the step becomes resulted with the first
// outcome that is not pending, that each change is logged as a control
// record, that a control without a record is ErrNotFound and that a reply the control cannot give is refused.
func TestWriteControlResult(t *testing.T) {
	r := open(t)
	applied := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: "req-a"}}
	if err := r.write(core.ControlResultWrite{Control: "conv-a:submit", Reply: applied}, at(2)); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("result of a control without a record: %v, want ErrNotFound", err)
	}
	request, err := flow.EncodeControl(flow.SubmitRequirement{Project: project, Statement: "add a page"})
	if err != nil {
		t.Fatalf("EncodeControl: %v", err)
	}
	created := store.ControlResult{
		ID: "conv-a:submit", Project: project, Conversation: "conv-a", Words: "add a page",
		Kind: string(flow.ControlSubmitRequirement), Request: request, Step: records.StepRecorded,
		Outcome: string(flow.OutcomePending), CreatedAt: at(1), UpdatedAt: at(1),
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := r.s.AddControlResult(ctx, tx, created)
		return err
	}); err != nil {
		t.Fatalf("AddControlResult: %v", err)
	}
	for i, reply := range []flow.ControlReply{{Outcome: flow.OutcomePending}, applied} {
		r.apply(at(i+2), core.ControlResultWrite{Control: created.ID, Reply: reply})
		got, err := r.s.ControlResult(r.ctx, nil, created.ID)
		want := created
		want.Outcome, want.Final, want.UpdatedAt, want.Position = string(reply.Outcome), i == 1, at(i+2), got.Position
		if i == 1 {
			want.Step = records.StepResulted
		}
		if reply.Detail != nil {
			want.Result = mustJSON(t, reply.Detail)
		}
		same(t, "control result", []store.ControlResult{got}, err, want)
		if detail, err := records.DecodeControlDetail(flow.ControlKind(got.Kind), got.Result); err != nil ||
			!reflect.DeepEqual(detail, reply.Detail) {
			t.Errorf("stored detail reads back as %#v, %v; want %#v", detail, err, reply.Detail)
		}
	}
	if logged := r.log(); len(logged) != 2 || logged[0].Kind != string(flow.ControlRecordRecorded) ||
		logged[1].Kind != string(flow.ControlRecordResulted) || logged[1].Outcome != string(flow.OutcomeApplied) {
		t.Errorf("control records = %+v, want a recorded one for the pending write and a resulted one for the applied write", logged)
	}
	other := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.CancelDetail{}}
	if err := r.write(core.ControlResultWrite{Control: created.ID, Reply: other}, at(4)); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("a reply with another control's detail: %v, want ErrInvalid", err)
	}
}

// TestWriteReport checks that a report keeps the instant it was first
// written as received, takes the write's instant as updated and, once
// withdrawn, as withdrawn.
func TestWriteReport(t *testing.T) {
	r := open(t)
	view := core.ReportView{
		ID: "report-a", FromProject: "project-b", FromTask: "task-b", Content: "fix the API",
		Known: []ids.ItemID{"unit-a"}, Basis: []ids.DecisionID{"decision-a"}, Progress: flow.ReportTriaging,
	}
	r.apply(at(1), core.ReportWrite{Record: view})
	view.Progress, view.Completions = flow.ReportWithdrawn, 1
	view.Conclusion = &kinds.TriagerDecline{Envelope: kinds.Envelope{Kind: kinds.KindTriagerDecline}, Reason: "out of scope"}
	view.UserAnswer = &flow.AnswerPending{Pending: "pending-a", Choice: "decline"}
	r.apply(at(2), core.ReportWrite{Record: view})
	reports, err := r.s.Reports(r.ctx, nil, store.ReportFilter{})
	same(t, "reports", reports, err, store.Report{
		ID: "report-a", Project: project, FromProject: "project-b", FromTask: "task-b", Content: "fix the API",
		KnownItems: json.RawMessage(`["unit-a"]`), Basis: []ids.DecisionID{"decision-a"}, Progress: string(flow.ReportWithdrawn),
		Conclusion: mustJSON(t, view.Conclusion), UserAnswer: mustJSON(t, view.UserAnswer), Completions: 1,
		ReceivedAt: at(1), UpdatedAt: at(2), WithdrawnAt: ptr(at(2)),
	})
}

// TestWriteRefusesOtherKinds checks that the writes the line applies itself
// or through the executor are refused.
func TestWriteRefusesOtherKinds(t *testing.T) {
	r := open(t)
	for _, w := range []core.FlowWrite{core.StallWrite{}, core.TimerWrite{}, core.ActionWrite{}} {
		if err := r.write(w, at(1)); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("Write %T: %v, want ErrInvalid", w, err)
		}
	}
}

// TestWriteDispatchStopTrial checks that a dispatch stop is written with its
// reset time and detail, that an update of the open stop replaces its retry
// time, reset time, detail and trial, the project standing for the
// dispatcher queue, and that the loader reads each back.
func TestWriteDispatchStopTrial(t *testing.T) {
	r := open(t)
	started := core.DispatchStop{Reason: flow.DispatchStopUsageLimit, Since: at(1), RetryAt: ptr(at(5)), ResetAt: ptr(at(5)), Detail: "rate limited"}
	tried := started
	tried.RetryAt, tried.ResetAt, tried.Detail = ptr(at(9)), nil, ""
	tried.Trial, tried.TrialAt = &core.ObjectRef{Kind: core.ObjectUnit, ID: "unit-a"}, ptr(at(5))
	queue := tried
	queue.Trial, queue.TrialAt = &core.ObjectRef{Kind: core.ObjectProject}, ptr(at(9))
	for i, stop := range []core.DispatchStop{started, tried, queue} {
		r.apply(at(i+1), core.DispatchStopWrite{Stop: stop})
		s := r.loadIn(project, ledgerItems{}.port(), agentRuns(), branches(), core.Scope{})
		sameJSON(t, "dispatch stops", s.ProjectView.DispatchStops, []core.DispatchStop{stop})
	}
}

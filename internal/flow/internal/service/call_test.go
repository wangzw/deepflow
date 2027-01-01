package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/service"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	projectB     ids.ProjectID      = "00000000-0000-0000-0000-0000000000a2"
	unregistered ids.ProjectID      = "00000000-0000-0000-0000-0000000000a9"
	unit         ids.ItemID         = "00000000-0000-0000-0000-0000000000c1"
	task         ids.ItemID         = "00000000-0000-0000-0000-0000000000c2"
	otherUnit    ids.ItemID         = "00000000-0000-0000-0000-0000000000c3"
	pendingA     ids.PendingID      = "00000000-0000-0000-0000-0000000000d1"
	eventA       ids.EventID        = "00000000-0000-0000-0000-0000000000e1"
	decisionA    ids.DecisionID     = "00000000-0000-0000-0000-0000000000e2"
	requirementA ids.RequirementID  = "00000000-0000-0000-0000-0000000000f1"
	grantA       flow.GrantID       = "00000000-0000-0000-0000-0000000000f2"
	grantB       flow.GrantID       = "00000000-0000-0000-0000-0000000000f3"
	instructionA flow.InstructionID = "00000000-0000-0000-0000-0000000000f4"
	instructionB flow.InstructionID = "00000000-0000-0000-0000-0000000000f5"
	runEng       ids.RunID          = "00000000-0000-0000-0000-000000000091"
	runAss       ids.RunID          = "00000000-0000-0000-0000-000000000092"
	actionA      ids.IdempotencyKey = "act:unit-step"
	unknown                         = "00000000-0000-0000-0000-0000000000ff"
)

// world stores two registered projects with a requirement, grants,
// instructions and an action, and scripts the ledger's items, pending item,
// event and decision and agent's sessions and runs.
func world(r rig) {
	r.t.Helper()
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		for _, p := range []ids.ProjectID{registered, projectB} {
			if err := r.s.PutPolicy(ctx, tx, store.Policy{Project: p, Document: json.RawMessage(`{}`), UpdatedAt: at(0)}); err != nil {
				return err
			}
		}
		req := store.Requirement{ID: requirementA, Project: registered, Words: "w", Control: "conv:req", SubmittedAt: at(0)}
		if _, _, err := r.s.AddRequirement(ctx, tx, req); err != nil {
			return err
		}
		for _, g := range []store.Grant{{ID: string(grantA), Project: registered}, {ID: string(grantB), Project: projectB}} {
			g.Words, g.Source, g.GrantedAt = "w", records.GrantByUser, at(0)
			if _, _, err := r.s.AddGrant(ctx, tx, g); err != nil {
				return err
			}
		}
		for _, d := range []store.Directive{{ID: string(instructionA), Project: registered}, {ID: string(instructionB), Project: projectB}} {
			d.Words, d.AddedAt = "w", at(0)
			if _, _, err := r.s.AddDirective(ctx, tx, d); err != nil {
				return err
			}
		}
		_, _, err := r.s.AddAction(ctx, tx, store.Action{
			Key: actionA, Project: registered, Kind: "start-session", Object: store.Object{Kind: "unit", ID: string(unit)},
			Status: "failed", RecordedAt: at(0),
		})
		return err
	})
	if err != nil {
		r.t.Fatalf("world: %v", err)
	}
	items := map[ids.ItemID]port.ItemInfo{
		unit:      {ID: unit, Kind: port.ItemKindUnit, Project: registered, Task: task, Unit: unit},
		task:      {ID: task, Kind: port.ItemKindTask, Project: registered, Task: task},
		otherUnit: {ID: otherUnit, Kind: port.ItemKindUnit, Project: projectB, Unit: otherUnit},
	}
	r.ledger.ItemsFunc = func(_ context.Context, _ *gorm.DB, want []ids.ItemID) ([]port.ItemInfo, error) {
		var out []port.ItemInfo
		for _, id := range want {
			if i, ok := items[id]; ok {
				out = append(out, i)
			}
		}
		return out, nil
	}
	r.ledger.PendingFunc = func(_ context.Context, _ *gorm.DB, id ids.PendingID) (port.PendingValue, error) {
		if id != pendingA {
			return port.PendingValue{}, &port.NotFoundError{Kind: port.RecordKindPending, ID: string(id)}
		}
		return port.PendingValue{ID: id, Subject: port.PendingSubject{Project: registered, Item: unit}}, nil
	}
	r.ledger.EventItemFunc = func(_ context.Context, _ *gorm.DB, id ids.EventID) (port.ItemInfo, error) {
		if id != eventA {
			return port.ItemInfo{}, &port.NotFoundError{Kind: port.RecordKindEvent, ID: string(id)}
		}
		return items[unit], nil
	}
	r.ledger.DecisionSubjectFunc = func(_ context.Context, _ *gorm.DB, id ids.DecisionID) (ids.ProjectID, ids.ItemID, error) {
		if id != decisionA {
			return "", "", &port.NotFoundError{Kind: port.RecordKindDecision, ID: string(id)}
		}
		return registered, "", nil
	}
	eng := port.Owner{Project: registered, Item: unit}
	ass := port.Owner{Project: registered, Conversation: conversation}
	r.sessions(port.SessionInfo{ID: sessionEng, Kind: port.SessionKindEngineer, Owner: eng},
		port.SessionInfo{ID: sessionAss, Kind: port.SessionKindAssistant, Owner: ass})
	runs := map[ids.RunID]port.RunInfo{
		runEng: {ID: runEng, Session: sessionEng, Kind: port.SessionKindEngineer, Owner: eng},
		runAss: {ID: runAss, Session: sessionAss, Kind: port.SessionKindAssistant, Owner: ass},
	}
	r.agent.RunFunc = func(_ context.Context, _ *gorm.DB, id ids.RunID) (port.RunInfo, error) {
		if info, ok := runs[id]; ok {
			return info, nil
		}
		return port.RunInfo{}, port.ErrUnknownRun
	}
}

func request(id ids.IdempotencyKey, c flow.Control) flow.ControlRequest {
	req := flow.ControlRequest{ID: id, Conversation: conversation, Words: "words of " + string(id), Control: c}
	if c.Kind() == flow.ControlDiscardConversation {
		req.Conversation = ""
	}
	return req
}

func (r rig) view(fn func(tx *gorm.DB) error) {
	r.t.Helper()
	if err := dbtx.ReadOnly(r.ctx, r.db, nil, fn); err != nil {
		r.t.Fatalf("read: %v", err)
	}
}

// inputs returns the inputs stored for the lines of both projects and the
// service-level line.
func (r rig) inputs() []store.Input {
	var all []store.Input
	r.view(func(tx *gorm.DB) error {
		for _, p := range []ids.ProjectID{registered, projectB, ""} {
			in, err := r.s.Inputs(r.ctx, tx, p, 0, 100)
			if err != nil {
				return err
			}
			all = append(all, in...)
		}
		return nil
	})
	return all
}

// control returns the stored control result id, and whether there is one.
func (r rig) control(id ids.IdempotencyKey) (store.ControlResult, bool) {
	var c store.ControlResult
	var err error
	r.view(func(tx *gorm.DB) error {
		c, err = r.s.ControlResult(r.ctx, tx, id)
		return nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		r.t.Fatalf("ControlResult %s: %v", id, err)
	}
	return c, err == nil
}

// records returns the control records of id in stream order.
func (r rig) records(id ids.IdempotencyKey) []flow.ControlRecord {
	r.t.Helper()
	page, err := r.svc.ControlRecords(r.ctx, nil, 0, 1000)
	if err != nil {
		r.t.Fatalf("ControlRecords: %v", err)
	}
	var out []flow.ControlRecord
	for _, rec := range page.Records {
		if rec.ID == id {
			out = append(out, rec)
		}
	}
	return out
}

// checkRecorded checks that id is stored as a call records it: with reply,
// final unless pending, at the step recorded, with project, and with one
// recorded record that repeats the reply.
func (r rig) checkRecorded(id ids.IdempotencyKey, project ids.ProjectID, reply flow.ControlReply) {
	r.t.Helper()
	c, ok := r.control(id)
	if !ok || c.Project != project || c.Outcome != string(reply.Outcome) || c.Reason != reply.Reason ||
		c.Step != records.StepRecorded || c.Final != (reply.Outcome != flow.OutcomePending) {
		r.t.Errorf("control %s stored as %+v (found %t); want project %q and reply %+v, step recorded", id, c, ok, project, reply)
	}
	recs := r.records(id)
	if len(recs) != 1 || recs[0].Kind != flow.ControlRecordRecorded || recs[0].Outcome != reply.Outcome ||
		recs[0].Reason != reply.Reason || !reflect.DeepEqual(recs[0].Detail, reply.Detail) || recs[0].Project != project {
		r.t.Errorf("records of %s = %+v; want one recorded record of %+v with project %q", id, recs, reply, project)
	}
}

// checkNothing checks that nothing of id is stored and no line was woken.
func (r rig) checkNothing(id ids.IdempotencyKey) {
	r.t.Helper()
	if _, ok := r.control(id); ok {
		r.t.Errorf("control %s is stored", id)
	}
	if recs := r.records(id); len(recs) != 0 {
		r.t.Errorf("records of %s = %+v, want none", id, recs)
	}
	for _, in := range r.inputs() {
		if in.Identity == string(id) {
			r.t.Errorf("input %+v is stored", in)
		}
	}
	if w := r.wakes.got(); len(w) != 0 {
		r.t.Errorf("lines woken: %q, want none", w)
	}
}

func pendingReply() flow.ControlReply { return flow.ControlReply{Outcome: flow.OutcomePending} }

// recordedCases has a call of every kind that becomes an input of a line,
// with the project of that line.
func recordedCases() []struct {
	name    string
	c       flow.Control
	project ids.ProjectID
} {
	text := "corrected"
	dep := []flow.DependencySpec{{On: otherUnit, Until: "landed", Blocks: "start", Reason: "r"}}
	return []struct {
		name    string
		c       flow.Control
		project ids.ProjectID
	}{
		{"submit-requirement", submit("s"), registered},
		{"withdraw-requirement", flow.WithdrawRequirement{Requirement: requirementA}, registered},
		{"answer-pending", flow.AnswerPending{Pending: pendingA, Choice: "yes"}, registered},
		{"give-grant", flow.GiveGrant{Project: projectB, Terms: flow.GrantTerms{Scope: "push", UntilRevoked: true}}, projectB},
		{"revoke-grant", flow.RevokeGrant{Grant: grantB}, projectB},
		{"add-instruction", flow.AddInstruction{Project: registered, Words: "w"}, registered},
		{"delete-instruction", flow.DeleteInstruction{Instruction: instructionB}, projectB},
		{"hold-item", flow.HoldItem{Item: unit}, registered},
		{"release-hold", flow.ReleaseHold{Item: task}, registered},
		{"pause-project", flow.PauseProject{Project: registered}, registered},
		{"resume-project", flow.ResumeProject{Project: projectB}, projectB},
		{"halt-unit", flow.HaltUnit{Unit: unit}, registered},
		{"alight-unit", flow.AlightUnit{Unit: unit}, registered},
		{"set-priority", flow.SetPriority{Unit: unit, Priority: flow.PriorityHigh}, registered},
		{"change-dependency", flow.ChangeDependency{Unit: unit, Add: dep}, registered},
		{"cancel-unit", flow.CancelUnit{Unit: unit}, registered},
		{"reopen-task", flow.ReopenTask{Task: task}, registered},
		{"retry an action", flow.Retry{Target: flow.RetryTarget{Action: actionA}}, registered},
		{"retry a session", flow.Retry{Target: flow.RetryTarget{Session: sessionEng}}, registered},
		{"retry a dispatch", flow.Retry{Target: flow.RetryTarget{Dispatch: projectB}}, projectB},
		{"discard-session", flow.DiscardSession{Session: sessionEng}, registered},
		{"interrupt-run", flow.InterruptRun{Run: runEng}, registered},
		{"interrupt an assistant run", flow.InterruptRun{Run: runAss}, ""},
		{"terminate-run", flow.TerminateRun{Run: runAss}, ""},
		{"discard-conversation", flow.DiscardConversation{Conversation: conversation, Session: sessionAss}, ""},
		{"set-policy", flow.SetPolicy{Project: registered, Parameters: json.RawMessage(`{}`)}, registered},
		{"correct an event", flow.CorrectLedger{Event: eventA, Reason: "r", EventFix: &flow.EventFix{Reason: &text}}, registered},
		{"correct a decision", flow.CorrectLedger{Decision: decisionA, Reason: "r", DecisionFix: &flow.DecisionFix{Rationale: &text}}, registered},
		{"delete-event", flow.DeleteEvent{Event: eventA, Reason: "r"}, registered},
	}
}

func TestCallValidates(t *testing.T) {
	r := open(t)
	world(r)
	discard := flow.DiscardConversation{Conversation: conversation, Session: sessionAss}
	for name, req := range map[string]flow.ControlRequest{
		"no id":                     {Conversation: conversation, Control: submit("s")},
		"no control":                {ID: "conv:v1", Conversation: conversation},
		"no conversation":           {ID: "conv:v2", Control: submit("s")},
		"conversation on a discard": {ID: "conv:v3", Conversation: conversation, Control: discard},
		"invalid payload":           {ID: "conv:v4", Conversation: conversation, Control: flow.SubmitRequirement{Project: registered}},
	} {
		if _, err := r.svc.Call(r.ctx, req); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: Call = %v, want flow.ErrInvalidRequest", name, err)
		}
		r.checkNothing(req.ID)
	}
	if in := r.inputs(); len(in) != 0 {
		t.Errorf("inputs = %+v, want none", in)
	}
}

// TestCallRecordsInput checks that a call of each kind recorded as an input
// stores its pending result, its recorded record and its input in one
// transaction and wakes the line after the commit, and that a transaction
// rolled back after the input was added wakes no line.
func TestCallRecordsInput(t *testing.T) {
	r := open(t)
	world(r)
	kinds := map[flow.ControlKind]bool{}
	for i, c := range recordedCases() {
		kinds[c.c.Kind()] = true
		id := ids.IdempotencyKey(fmt.Sprintf("conv:%d", i))
		reply, err := r.svc.Call(r.ctx, request(id, c.c))
		if err != nil || !reflect.DeepEqual(reply, pendingReply()) {
			t.Errorf("%s: Call = %+v, %v; want pending", c.name, reply, err)
			continue
		}
		r.checkRecorded(id, c.project, pendingReply())
		var got []store.Input
		for _, in := range r.inputs() {
			if in.Identity == string(id) {
				got = append(got, in)
			}
		}
		if len(got) != 1 || got[0].Project != c.project || got[0].Kind != string(core.ControlInputKind(c.c.Kind())) {
			t.Errorf("%s: inputs %+v; want one %s on the line of %q", c.name, got, core.ControlInputKind(c.c.Kind()), c.project)
		}
		if w := r.wakes.got(); len(w) != i+1 || w[i] != c.project {
			t.Errorf("%s: lines woken %q; want %q last", c.name, w, c.project)
		}
	}
	if len(kinds) != 25 || kinds[flow.ControlRegisterProject] || kinds[flow.ControlTellSession] {
		t.Errorf("the cases cover %d kinds, want the 25 but registration and tell", len(kinds))
	}

	t.Run("rollback", func(t *testing.T) {
		f, svc := openFailing(t)
		f.store.Fail("AddControlRecord", errors.New("injected"), 1)
		if _, err := svc.Call(f.r.ctx, request("conv:rolled", submit("s"))); err == nil {
			t.Fatal("Call succeeded though its record failed")
		}
		f.r.checkNothing("conv:rolled")
	})
}

type failingRig struct {
	r     rig
	store *storefake.Failing
}

// openFailing returns a rig and a service whose store and journal go through
// a storefake.Failing over the rig's store.
func openFailing(t *testing.T) (failingRig, *service.Service) {
	r := open(t)
	world(r)
	f := storefake.NewFailing(r.s)
	return failingRig{r: r, store: f}, r.build(f, r.journalOver(f), nil)
}

func TestCallIdempotent(t *testing.T) {
	t.Run("sequential", func(t *testing.T) {
		r := open(t)
		world(r)
		req := request("conv:again", submit("s"))
		first, err := r.svc.Call(r.ctx, req)
		if err != nil {
			t.Fatalf("Call: %v", err)
		}
		req.Words, req.Control = "other words", submit("another statement")
		if again, err := r.svc.Call(r.ctx, req); err != nil || !reflect.DeepEqual(again, first) {
			t.Errorf("repeat = %+v, %v; want the first reply %+v", again, err, first)
		}
		applied := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: requirementA}}
		r.result(req.ID, applied, 2)
		if again, err := r.svc.Call(r.ctx, req); err != nil || !reflect.DeepEqual(again, applied) {
			t.Errorf("repeat after the result = %+v, %v; want the stored %+v", again, err, applied)
		}
		if in, w := r.inputs(), r.wakes.got(); len(in) != 1 || len(w) != 1 {
			t.Errorf("inputs %+v and wakes %q; want one of each", in, w)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		r := open(t)
		world(r)
		var arrived sync.WaitGroup
		arrived.Add(2)
		svc := r.build(r.s, r.journal, map[flow.ControlKind]service.Precheck{
			flow.ControlSubmitRequirement: func(context.Context, flow.ControlRequest, ids.ProjectID) (string, flow.ControlDetail, error) {
				arrived.Done()
				arrived.Wait()
				return "", nil, nil
			},
		})
		req := request("conv:race", submit("s"))
		var wg sync.WaitGroup
		replies, errs := make([]flow.ControlReply, 2), make([]error, 2)
		for i := range 2 {
			wg.Go(func() { replies[i], errs[i] = svc.Call(r.ctx, req) })
		}
		wg.Wait()
		for i := range 2 {
			if errs[i] != nil || !reflect.DeepEqual(replies[i], pendingReply()) {
				t.Errorf("call %d = %+v, %v; want pending", i, replies[i], errs[i])
			}
		}
		r.checkRecorded(req.ID, registered, pendingReply())
		if in, w := r.inputs(), r.wakes.got(); len(in) != 1 || len(w) != 1 {
			t.Errorf("inputs %+v and wakes %q; want one of each", in, w)
		}
	})
}

func TestCallIDConflict(t *testing.T) {
	r := open(t)
	world(r)
	if _, err := r.svc.Call(r.ctx, request("conv:x", flow.HoldItem{Item: unit})); err != nil {
		t.Fatalf("Call: %v", err)
	}
	for name, c := range map[string]flow.Control{
		"another kind":   flow.ReleaseHold{Item: unit},
		"another target": flow.HoldItem{Item: task},
	} {
		if _, err := r.svc.Call(r.ctx, request("conv:x", c)); !errors.Is(err, flow.ErrIDConflict) {
			t.Errorf("%s: Call = %v, want flow.ErrIDConflict", name, err)
		}
	}
	r.checkRecorded("conv:x", registered, pendingReply())
	if in := r.inputs(); len(in) != 1 || in[0].Kind != string(core.InputControlHoldItem) {
		t.Errorf("inputs = %+v, want the first call's only", in)
	}
}

func TestCallPrecheck(t *testing.T) {
	r := open(t)
	world(r)
	var projects []ids.ProjectID
	detail := flow.GiveGrantDetail{MissingCredentials: []string{"npm-token"}}
	failure := errors.New("credential directory /srv/secret unreadable")
	svc := r.build(r.s, r.journal, map[flow.ControlKind]service.Precheck{
		flow.ControlGiveGrant: func(_ context.Context, req flow.ControlRequest, project ids.ProjectID) (string, flow.ControlDetail, error) {
			projects = append(projects, project)
			switch req.ID {
			case "conv:refused":
				return "credential name bad/name is not usable", nil, nil
			case "conv:failed":
				return "", nil, failure
			}
			return "", detail, nil
		},
	})
	give := flow.GiveGrant{Project: projectB, Terms: flow.GrantTerms{Scope: "push", UntilRevoked: true, Credentials: []string{"npm-token"}}}

	refused := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "credential name bad/name is not usable"}
	if reply, err := svc.Call(r.ctx, request("conv:refused", give)); err != nil || !reflect.DeepEqual(reply, refused) {
		t.Errorf("refused: Call = %+v, %v; want %+v", reply, err, refused)
	}
	r.checkRecorded("conv:refused", projectB, refused)

	pending := flow.ControlReply{Outcome: flow.OutcomePending, Detail: detail}
	if reply, err := svc.Call(r.ctx, request("conv:detail", give)); err != nil || !reflect.DeepEqual(reply, pending) {
		t.Errorf("detail: Call = %+v, %v; want %+v", reply, err, pending)
	}
	r.checkRecorded("conv:detail", projectB, pending)

	_, err := svc.Call(r.ctx, request("conv:failed", give))
	if !errors.Is(err, failure) || strings.Contains(err.Error(), "/srv/secret") {
		t.Errorf("failed: Call = %v; want an error wrapping the precheck's without its text", err)
	}
	if _, ok := r.control("conv:failed"); ok {
		t.Error("a failed precheck recorded its control")
	}

	unchecked := give
	unchecked.Project = unregistered
	if reply, err := svc.Call(r.ctx, request("conv:unchecked", unchecked)); err != nil || reply.Outcome != flow.OutcomeNotApplied {
		t.Errorf("unregistered: Call = %+v, %v; want refused", reply, err)
	}
	if !slices.Equal(projects, []ids.ProjectID{projectB, projectB, projectB}) {
		t.Errorf("the precheck saw projects %q; want projectB three times and no refused call", projects)
	}
	if in := r.inputs(); len(in) != 1 || in[0].Identity != "conv:detail" {
		t.Errorf("inputs = %+v, want the pending call's only", in)
	}
}

// TestCallStoreFailure checks that a failure of each write of a call records
// nothing and returns an error that wraps the failure without its text, and
// that the same call then records once.
func TestCallStoreFailure(t *testing.T) {
	for _, c := range []struct {
		method string
		c      flow.Control
		reply  flow.ControlReply
	}{
		{"Transact", submit("s"), pendingReply()},
		{"AddControlResult", submit("s"), pendingReply()},
		{"AddInput", submit("s"), pendingReply()},
		{"AddControlRecord", submit("s"), pendingReply()},
		{"AddControlRecord", flow.HoldItem{Item: unknown}, flow.ControlReply{
			Outcome: flow.OutcomeNotApplied, Reason: "item " + unknown + " does not exist",
		}},
	} {
		t.Run(c.method+" "+string(c.c.Kind()), func(t *testing.T) {
			f, svc := openFailing(t)
			injected := errors.New("injected failure text")
			f.store.Fail(c.method, injected, 1)
			req := request("conv:fail", c.c)
			_, err := svc.Call(f.r.ctx, req)
			if !errors.Is(err, injected) || strings.Contains(err.Error(), injected.Error()) {
				t.Fatalf("Call = %v; want an error wrapping the failure without its text", err)
			}
			f.r.checkNothing(req.ID)
			if reply, err := svc.Call(f.r.ctx, req); err != nil || !reflect.DeepEqual(reply, c.reply) {
				t.Fatalf("retry = %+v, %v; want %+v", reply, err, c.reply)
			}
			project := registered
			if c.reply.Outcome != flow.OutcomePending {
				project = ""
			}
			f.r.checkRecorded(req.ID, project, c.reply)
		})
	}
}

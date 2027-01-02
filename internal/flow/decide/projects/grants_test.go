package projects_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
)

const (
	project      = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	otherProject = ids.ProjectID("0190a0b2-0000-7000-8000-000000000002")
	grantA       = flow.GrantID("0190a0b2-0000-7000-8000-0000000000a1")
	grantB       = flow.GrantID("0190a0b2-0000-7000-8000-0000000000a2")
	grantC       = flow.GrantID("0190a0b2-0000-7000-8000-0000000000a3")
	instructionA = flow.InstructionID("0190a0b2-0000-7000-8000-0000000000b1")
	instructionB = flow.InstructionID("0190a0b2-0000-7000-8000-0000000000b2")
	instructionC = flow.InstructionID("0190a0b2-0000-7000-8000-0000000000b3")
	call         = ids.IdempotencyKey("0190a0b2-0000-7000-8000-0000000000c1:call-1")
	otherCall    = ids.IdempotencyKey("0190a0b2-0000-7000-8000-0000000000c1:call-2")

	nameGiveGrant    = core.TableInput("授予授权")
	nameRevokeGrant  = core.TableInput("收回授权")
	nameInstructions = core.TableInput("增加和删除项目的指示")
	nameSetPolicy    = core.TableInput("设定策略参数")
)

var (
	now       = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	onProject = core.ObjectRef{Kind: core.ObjectProject}
)

// rule returns the rule Register adds for name, after checking that its row is
// the name's item of "输入的清单".
func rule(t *testing.T, name core.TableInput) core.RegisterRule {
	t.Helper()
	var r core.Rules
	if err := projects.Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	e, ok := r.Other.Lookup(name)
	if !ok {
		t.Fatalf("no rule for %s", name)
	}
	if want := rowOf(name); e.Row != want {
		t.Errorf("row of %s = %q, want %q", name, e.Row, want)
	}
	return e.Rule
}

// rowOf returns the design row that holds the handling of name: its item of
// "输入的清单", except for 设定列车参数, whose handling is stated in the
// operations table of "与合并列车交界的判定表".
func rowOf(name core.TableInput) string {
	if name == nameSetTrainParams {
		return "design-flow#与合并列车交界的判定表|" + string(name)
	}
	return "design-flow#输入的清单|" + string(name)
}

// control returns the input of the control c called as id with the user's
// words.
func control(id ids.IdempotencyKey, words string, c flow.Control) core.Input {
	in := coretest.Control(project, now, id, c)
	p := in.Payload.(core.ControlInput)
	p.Request.Words = words
	in.Payload = p
	return in
}

// decide runs the rule of name for in on s and returns its plan, after
// checking that the plan is valid and applies and that every control result
// in it is a valid reply to in's control.
func decide(t *testing.T, s *core.Snapshot, name core.TableInput, in core.Input) core.Plan {
	t.Helper()
	p := run(t, s, name, in)
	kind := in.Payload.(core.ControlInput).Request.Control.Kind()
	for _, w := range p.Flow {
		if r, ok := w.(core.ControlResultWrite); ok {
			if err := r.Reply.Validate(kind); err != nil {
				t.Errorf("reply %+v: %v", r.Reply, err)
			}
		}
	}
	return p
}

// run returns the plan of the rule of name for in on s, after checking that it
// is valid and applies.
func run(t *testing.T, s *core.Snapshot, name core.TableInput, in core.Input) core.Plan {
	t.Helper()
	p := rule(t, name)(s, in, onProject)
	if err := p.Validate(); err != nil {
		t.Fatalf("plan of %s: %v", name, err)
	}
	if p.Verdict != core.VerdictApply {
		t.Fatalf("verdict of %s = %s, want %s", name, p.Verdict, core.VerdictApply)
	}
	return p
}

// result returns the control result of id.
func result(id ids.IdempotencyKey, outcome flow.ControlOutcome, reason string, d flow.ControlDetail) core.ControlResultWrite {
	return core.ControlResultWrite{Control: id, Reply: flow.ControlReply{Outcome: outcome, Reason: reason, Detail: d}}
}

// checkFlow compares the flow writes of p with want and checks that p has no
// ledger write, bound write or action.
func checkFlow(t *testing.T, p core.Plan, want ...core.FlowWrite) {
	t.Helper()
	if !reflect.DeepEqual(p.Flow, want) {
		t.Errorf("flow writes\n got %#v\nwant %#v", p.Flow, want)
	}
	if len(p.Ledger)+len(p.Bound)+len(p.Actions) > 0 {
		t.Errorf("ledger writes %v, bound writes %d, actions %v, want none", p.Ledger, len(p.Bound), p.Actions)
	}
}

// refusal returns the reason of the only flow write of p, a control result
// that did not apply, failing the test otherwise.
func refusal(t *testing.T, p core.Plan, id ids.IdempotencyKey) string {
	t.Helper()
	if len(p.Flow) != 1 || len(p.Ledger)+len(p.Bound)+len(p.Actions) > 0 {
		t.Fatalf("plan %+v, want only the control result", p)
	}
	w, ok := p.Flow[0].(core.ControlResultWrite)
	if !ok || w.Control != id || w.Reply.Outcome != flow.OutcomeNotApplied || w.Reply.Detail != nil {
		t.Fatalf("write %#v, want the control result of %s not applied without detail", p.Flow[0], id)
	}
	return w.Reply.Reason
}

// TestGiveGrant checks which grant ends CheckTerms accepts, that a grant whose
// end is in the future or that lasts until revoked is stored with its id,
// terms, words and control and applied with its id, and that one whose end
// has come is refused with no write.
func TestGiveGrant(t *testing.T) {
	t.Run("check terms", func(t *testing.T) {
		later, earlier := now.Add(time.Nanosecond), now.Add(-time.Hour)
		for _, c := range []struct {
			name  string
			terms flow.GrantTerms
			ok    bool
		}{
			{"end in the future", flow.GrantTerms{Until: &later}, true},
			{"until revoked", flow.GrantTerms{UntilRevoked: true}, true},
			{"end now", flow.GrantTerms{Until: &now}, false},
			{"end in the past", flow.GrantTerms{Until: &earlier}, false},
			{"no end", flow.GrantTerms{}, false},
		} {
			if reason := projects.CheckTerms(c.terms, now); (reason == "") != c.ok {
				t.Errorf("%s: CheckTerms = %q, want accepted %v", c.name, reason, c.ok)
			}
		}
	})
	future, past := now.Add(24*time.Hour), now.Add(-time.Minute)
	for _, c := range []struct {
		name  string
		terms flow.GrantTerms
	}{
		{"end in the future", flow.GrantTerms{Scope: "publish npm releases", Until: &future, Credentials: []string{"NPM_TOKEN"}}},
		{"until revoked", flow.GrantTerms{Scope: "merge dependency updates", UntilRevoked: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := control(call, "你可以发布 npm 版本", flow.GiveGrant{Project: project, Terms: c.terms})
			p := decide(t, coretest.NewSnapshot(project, now), nameGiveGrant, in)
			id := projects.GrantID(call)
			terms := c.terms
			checkFlow(t, p,
				core.GrantWrite{Grant: id, Terms: &terms, Words: "你可以发布 npm 版本", Control: call},
				result(call, flow.OutcomeApplied, "", flow.GiveGrantDetail{Grant: id}))
		})
	}
	for _, c := range []struct {
		name string
		end  time.Time
	}{{"end in the past", past}, {"end now", now}} {
		t.Run(c.name, func(t *testing.T) {
			terms := flow.GrantTerms{Scope: "publish npm releases", Until: &c.end, Credentials: []string{"NPM_TOKEN"}}
			in := control(call, "你可以发布", flow.GiveGrant{Project: project, Terms: terms})
			p := decide(t, coretest.NewSnapshot(project, now), nameGiveGrant, in)
			if got, want := refusal(t, p, call), projects.CheckTerms(terms, now); got != want || got == "" {
				t.Errorf("reason %q, want CheckTerms's %q", got, want)
			}
		})
	}
}

// TestRevokeGrant checks that revoking a grant of the project marks it
// revoked, an expired one included; that revoking one already revoked applies
// with no write; and that a grant the project lacks, such as another
// project's, is refused.
func TestRevokeGrant(t *testing.T) {
	past := now.Add(-time.Hour)
	s := coretest.NewSnapshot(project, now,
		coretest.WithGrant(core.GrantRecord{ID: grantA, Credentials: []string{"NPM_TOKEN"}}),
		coretest.WithGrant(core.GrantRecord{ID: grantB, Revoked: true}),
		coretest.WithGrant(core.GrantRecord{ID: grantC, Until: &past}))
	revoke := func(g flow.GrantID) core.Input {
		return control(call, "收回这条授权", flow.RevokeGrant{Grant: g})
	}

	t.Run("in force", func(t *testing.T) {
		checkFlow(t, decide(t, s, nameRevokeGrant, revoke(grantA)),
			core.GrantWrite{Grant: grantA, Revoked: true, Control: call},
			result(call, flow.OutcomeApplied, "", nil))
	})
	t.Run("expired", func(t *testing.T) {
		checkFlow(t, decide(t, s, nameRevokeGrant, revoke(grantC)),
			core.GrantWrite{Grant: grantC, Revoked: true, Control: call},
			result(call, flow.OutcomeApplied, "", nil))
	})
	t.Run("already revoked", func(t *testing.T) {
		checkFlow(t, decide(t, s, nameRevokeGrant, revoke(grantB)), result(call, flow.OutcomeApplied, "", nil))
	})
	t.Run("another project's grant", func(t *testing.T) {
		other := flow.GrantID("0190a0b2-0000-7000-8000-0000000000a9")
		if reason := refusal(t, decide(t, s, nameRevokeGrant, revoke(other)), call); !strings.Contains(reason, string(other)) {
			t.Errorf("reason %q does not name the grant", reason)
		}
	})
}

// TestStoreGrant checks the grant an answer with grant terms stores: its id
// from the answering control, the pending item, the words and terms, and that
// the write does not share the terms given.
func TestStoreGrant(t *testing.T) {
	until := now.Add(time.Hour)
	terms := flow.GrantTerms{Scope: "this release only", Until: &until, Credentials: []string{"NPM_TOKEN"}}
	pending := ids.PendingID("0190a0b2-0000-7000-8000-0000000000d1")
	in := control(call, "同意，只这一次", flow.AnswerPending{Pending: pending, Choice: "同意", Grant: &terms})
	w := projects.StoreGrant(in, terms, "同意，只这一次", pending)
	want := terms
	if !reflect.DeepEqual(w, core.GrantWrite{
		Grant: projects.GrantID(call), Terms: &want, Words: "同意，只这一次", Pending: pending, Control: call,
	}) {
		t.Errorf("StoreGrant = %#v", w)
	}
	if w.Terms == nil {
		t.Fatal("no terms")
	}
	terms.Credentials[0] = "CHANGED"
	*terms.Until = now
	if w.Terms.Credentials[0] != "NPM_TOKEN" || !w.Terms.Until.Equal(now.Add(time.Hour)) {
		t.Errorf("the write shares the terms given: %+v", *w.Terms)
	}
	if other := projects.StoreGrant(control(otherCall, "", flow.AnswerPending{Pending: pending, Choice: "同意"}), terms, "", pending); other.Grant == w.Grant {
		t.Errorf("two controls store the same grant %s", w.Grant)
	}
}

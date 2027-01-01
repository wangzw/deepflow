package intake

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// controlHarness is a set of control tools over the doubles, with one
// assistant caller.
type controlHarness struct {
	guard     *fakeGuard
	runner    *fakeControlRunner
	flow      *fakeFlowControls
	items     *fakeFlowItemControls
	reconcile *fakeReconcileControls
	caller    Caller
	deps      controlDeps
}

func newControlHarness(project ids.ProjectID) *controlHarness {
	h := &controlHarness{
		guard:     &fakeGuard{},
		runner:    &fakeControlRunner{words: "the user's words", entry: 7},
		flow:      &fakeFlowControls{},
		items:     &fakeFlowItemControls{},
		reconcile: &fakeReconcileControls{},
	}
	h.caller = Caller{
		Run:          ids.New[ids.RunID](),
		Session:      ids.New[ids.SessionID](),
		Kind:         SessionKindAssistant,
		Conversation: ids.New[ids.ConversationID](),
		Project:      project,
	}
	h.guard.caller = h.caller
	h.deps = controlDeps{Guard: h.guard, Runner: h.runner, Flow: h.flow, Items: h.items, Reconcile: h.reconcile}
	return h
}

// call serves the tool with body as its request body.
func (h *controlHarness) call(t *testing.T, tl tool, body string) (int, map[string]any) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	d := tl.Operation.Descriptor()
	r := gin.New()
	r.Handle(d.Method, d.Path, tl.Handler)
	req := httptest.NewRequest(d.Method, d.Path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	out := map[string]any{}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("status %d: body %q is not JSON: %v", rec.Code, rec.Body, err)
	}
	return rec.Code, out
}

func toolByID(t *testing.T, ts []tool, id string) tool {
	t.Helper()
	for _, tl := range ts {
		if tl.ID == id {
			return tl
		}
	}
	t.Fatalf("no tool %q", id)
	return tool{}
}

func jsonString(t *testing.T, v string) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func wantInvalid(t *testing.T, code int, out map[string]any, field string) {
	t.Helper()
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("status %d, want 422; body %v", code, out)
	}
	if detail, _ := out["detail"].(string); !strings.Contains(detail, field) {
		t.Fatalf("detail %q does not name %q", detail, field)
	}
}

func TestRegisterProjectAndPolicyTools(t *testing.T) {
	h := newControlHarness("")
	tools := controlProjectTools(h.deps)
	register := toolByID(t, tools, controlIDRegisterProject)
	policy := toolByID(t, tools, controlIDSetPolicy)
	project := ids.New[ids.ProjectID]()

	t.Run("a directory that is not absolute gives 422", func(t *testing.T) {
		for _, dir := range []string{"", "srv/p", "./p"} {
			code, out := h.call(t, register, `{"key":"k1","directory":`+jsonString(t, dir)+`}`)
			wantInvalid(t, code, out, "directory")
		}
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times for invalid input", n)
		}
	})

	t.Run("project and remote reach the output and the origin reaches flow", func(t *testing.T) {
		h.flow.registered = ProjectRegistration{
			ControlReply: ControlReply{Outcome: ControlApplied},
			Project:      project,
			Remote:       "git@example.test:p.git",
		}
		code, out := h.call(t, register, `{"key":"k1","directory":"/srv/p"}`)
		if code != http.StatusOK {
			t.Fatalf("status %d: %v", code, out)
		}
		if out["key"] != "k1" || out["entry"] != float64(7) || out["outcome"] != "applied" ||
			out["project"] != string(project) || out["remote"] != "git@example.test:p.git" {
			t.Fatalf("output %v", out)
		}
		runs := h.runner.runCalls()
		if len(runs) != 1 {
			t.Fatalf("runner calls %d", len(runs))
		}
		got := runs[0]
		if got.Caller != h.caller || got.Call.Control != controlIDRegisterProject || got.Call.Target != "/srv/p" ||
			got.Call.Key != "k1" || !got.Call.Keyed {
			t.Fatalf("runner received %+v", got)
		}
		calls := h.flow.flowCalls()
		if len(calls) != 1 || calls[0].Method != "RegisterProject" {
			t.Fatalf("flow calls %+v", calls)
		}
		wantOrigin := ControlOrigin{
			Key:          ids.IdempotencyKey(string(h.caller.Conversation) + ":k1"),
			Conversation: h.caller.Conversation,
			Words:        "the user's words",
		}
		if calls[0].Origin != wantOrigin || len(calls[0].Args) != 1 || calls[0].Args[0] != "/srv/p" {
			t.Fatalf("flow received %+v, want origin %+v and the directory", calls[0], wantOrigin)
		}
	})

	t.Run("a not-applied reason reaches the output", func(t *testing.T) {
		h.flow.registered = ProjectRegistration{ControlReply: ControlReply{Outcome: ControlNotApplied, Reason: "already registered"}}
		code, out := h.call(t, register, `{"key":"k2","directory":"/srv/p"}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "already registered" {
			t.Fatalf("status %d output %v", code, out)
		}
		if _, ok := out["project"]; ok {
			t.Fatalf("a refusal carries a project: %v", out)
		}
	})

	t.Run("parameters must be a JSON object", func(t *testing.T) {
		for _, params := range []string{`null`, `[]`, `"x"`, `3`, `true`} {
			code, out := h.call(t, policy, `{"key":"k3","project":"`+string(project)+`","parameters":`+params+`}`)
			wantInvalid(t, code, out, "parameters")
		}
		code, out := h.call(t, policy, `{"key":"k3","project":"`+string(project)+`"}`)
		wantInvalid(t, code, out, "parameters")
		code, out = h.call(t, policy, `{"key":"k3","project":"not-an-id","parameters":{}}`)
		wantInvalid(t, code, out, "project")
	})

	t.Run("parameters reach flow byte for byte and missing credentials the output", func(t *testing.T) {
		h.flow.policy = PolicySet{
			ControlReply:       ControlReply{Outcome: ControlApplied},
			MissingCredentials: []string{"deploy-key"},
		}
		params := `{ "maxRuns":3,  "nested":{"b":1,"a":[1, 2]} }`
		code, out := h.call(t, policy, `{"key":"k4","project":"`+string(project)+`","parameters":`+params+`}`)
		if code != http.StatusOK || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		if creds, _ := out["missingCredentials"].([]any); len(creds) != 1 || creds[0] != "deploy-key" {
			t.Fatalf("missingCredentials %v", out["missingCredentials"])
		}
		calls := h.flow.flowCalls()
		last := calls[len(calls)-1]
		if last.Method != "SetPolicy" || last.Args[0] != project {
			t.Fatalf("flow received %+v", last)
		}
		if got := string(last.Args[1].(json.RawMessage)); got != params {
			t.Fatalf("parameters %q, want %q", got, params)
		}
		runs := h.runner.runCalls()
		if tgt := runs[len(runs)-1].Call.Target; tgt != string(project) {
			t.Fatalf("target %q, want the project", tgt)
		}
	})
}

func TestSubmitRequirementFields(t *testing.T) {
	own := ids.New[ids.ProjectID]()
	other := ids.New[ids.ProjectID]()
	req := ids.New[ids.RequirementID]()

	t.Run("a project assistant's project is the default", func(t *testing.T) {
		h := newControlHarness(own)
		submit := toolByID(t, controlProjectTools(h.deps), controlIDSubmitRequirement)
		h.flow.submitted = RequirementSubmitted{ControlReply: ControlReply{Outcome: ControlApplied}, Requirement: req}
		code, out := h.call(t, submit, `{"key":"k1","statement":"add a login page"}`)
		if code != http.StatusOK || out["requirement"] != string(req) || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		calls := h.flow.flowCalls()
		got := calls[0].Args[0].(RequirementSubmission)
		if got.Project != own || got.Statement != "add a login page" {
			t.Fatalf("flow received %+v", got)
		}
		if tgt := h.runner.runCalls()[0].Call.Target; tgt != string(own) {
			t.Fatalf("target %q", tgt)
		}
	})

	t.Run("the global assistant must name the project", func(t *testing.T) {
		h := newControlHarness("")
		submit := toolByID(t, controlProjectTools(h.deps), controlIDSubmitRequirement)
		code, out := h.call(t, submit, `{"key":"k1","statement":"s"}`)
		wantInvalid(t, code, out, "project")
		code, out = h.call(t, submit, `{"key":"k1","project":"nope","statement":"s"}`)
		wantInvalid(t, code, out, "project")
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times", n)
		}
	})

	t.Run("a blank statement gives 422", func(t *testing.T) {
		h := newControlHarness(own)
		submit := toolByID(t, controlProjectTools(h.deps), controlIDSubmitRequirement)
		for _, s := range []string{"", "  \n\t"} {
			code, out := h.call(t, submit, `{"key":"k1","statement":`+jsonString(t, s)+`}`)
			wantInvalid(t, code, out, "statement")
		}
	})

	t.Run("optional fields pass through and the words come from the origin", func(t *testing.T) {
		h := newControlHarness("")
		submit := toolByID(t, controlProjectTools(h.deps), controlIDSubmitRequirement)
		body := `{"key":"k1","project":"` + string(other) + `","statement":"  s  ","designDocument":"docs/d.md","targetBranch":"main","completionCriteria":"tests pass"}`
		code, out := h.call(t, submit, body)
		if code != http.StatusOK {
			t.Fatalf("status %d output %v", code, out)
		}
		call := h.flow.flowCalls()[0]
		want := RequirementSubmission{Project: other, Statement: "  s  ", DesignDocument: "docs/d.md", TargetBranch: "main", CompletionCriteria: "tests pass"}
		if call.Args[0].(RequirementSubmission) != want {
			t.Fatalf("flow received %+v, want %+v", call.Args[0], want)
		}
		if call.Origin.Words != "the user's words" {
			t.Fatalf("origin words %q", call.Origin.Words)
		}
	})

	t.Run("a pending reply gives outcome pending and no requirement", func(t *testing.T) {
		h := newControlHarness(own)
		submit := toolByID(t, controlProjectTools(h.deps), controlIDSubmitRequirement)
		h.flow.submitted = RequirementSubmitted{ControlReply: ControlReply{Outcome: ControlPending}}
		code, out := h.call(t, submit, `{"key":"k1","statement":"s"}`)
		if code != http.StatusOK || out["outcome"] != "pending" {
			t.Fatalf("status %d output %v", code, out)
		}
		if _, ok := out["requirement"]; ok {
			t.Fatalf("output carries a requirement: %v", out)
		}
	})

	t.Run("withdraw passes the requirement and refuses an invalid identifier", func(t *testing.T) {
		h := newControlHarness(own)
		withdraw := toolByID(t, controlProjectTools(h.deps), controlIDWithdrawRequirement)
		h.flow.withdrawn = ControlReply{Outcome: ControlNotApplied, Reason: "already done"}
		code, out := h.call(t, withdraw, `{"key":"k1","requirement":"`+string(req)+`"}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "already done" {
			t.Fatalf("status %d output %v", code, out)
		}
		call := h.flow.flowCalls()[0]
		if call.Method != "WithdrawRequirement" || call.Args[0] != req {
			t.Fatalf("flow received %+v", call)
		}
		if run := h.runner.runCalls()[0].Call; run.Control != controlIDWithdrawRequirement || run.Target != string(req) {
			t.Fatalf("runner received %+v", run)
		}
		code, out = h.call(t, withdraw, `{"key":"k2","requirement":"r-1"}`)
		wantInvalid(t, code, out, "requirement")
		if n := len(h.flow.flowCalls()); n != 1 {
			t.Fatalf("flow called %d times", n)
		}
	})
}

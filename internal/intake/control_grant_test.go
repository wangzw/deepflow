package intake

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestAnswerPendingAlreadyAnswered(t *testing.T) {
	h := newControlHarness("")
	answer := toolByID(t, controlGrantTools(h.deps), controlIDAnswerPending)
	pending := ids.New[ids.PendingID]()
	p := `"pending":"` + string(pending) + `"`

	t.Run("invalid input gives 422 and reaches nobody", func(t *testing.T) {
		for _, tc := range []struct{ body, field string }{
			{`{"key":"k","pending":"nope","choice":"agree"}`, "pending"},
			{`{"key":"k",` + p + `}`, "choice"},
			{`{"key":"k",` + p + `,"choice":" ","content":"\n"}`, "choice"},
			{`{"key":"k",` + p + `,"choice":"agree","grant":{"scope":"deploy"}}`, "grant.until"},
			{`{"key":"k",` + p + `,"choice":"agree","grant":{"scope":"deploy","until":"2027-02-01T00:00:00Z","untilRevoked":true}}`, "grant.until"},
			{`{"key":"k",` + p + `,"choice":"agree","grant":{"until":"2027-02-01T00:00:00Z"}}`, "grant.scope"},
			{`{"key":"k",` + p + `,"choice":"agree","grant":{"scope":"deploy","until":"0001-01-01T00:00:00Z"}}`, "grant.until"},
		} {
			code, out := h.call(t, answer, tc.body)
			wantInvalid(t, code, out, tc.field)
		}
		if n := len(h.runner.runCalls()) + len(h.flow.flowCalls()); n != 0 {
			t.Fatalf("%d calls for invalid input", n)
		}
	})

	t.Run("a not-applied reply carries the earlier answer", func(t *testing.T) {
		h.flow.answered = pendingAnswered{
			controlReply:  controlReply{Outcome: ControlNotApplied, Reason: "already answered"},
			EarlierAnswer: "agree",
		}
		code, out := h.call(t, answer, `{"key":"k1",`+p+`,"choice":"disagree"}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "already answered" ||
			out["earlierAnswer"] != "agree" {
			t.Fatalf("status %d output %v", code, out)
		}
		if _, ok := out["grant"]; ok {
			t.Fatalf("a refusal carries a grant: %v", out)
		}
		run := h.runner.runCalls()[0].Call
		if run.Control != controlIDAnswerPending || run.Target != string(pending) || !run.Keyed {
			t.Fatalf("runner received %+v", run)
		}
	})

	t.Run("a stored grant and the missing credentials reach the output", func(t *testing.T) {
		h.flow.answered = pendingAnswered{
			controlReply:       controlReply{Outcome: ControlApplied},
			Grant:              "g-1",
			MissingCredentials: []string{"deploy-key"},
		}
		until := time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
		code, out := h.call(t, answer, `{"key":"k2",`+p+`,"content":"yes, go ahead","grant":{"scope":"push","until":"2027-02-01T00:00:00Z","credentials":["deploy-key"]}}`)
		if code != http.StatusOK || out["grant"] != "g-1" {
			t.Fatalf("status %d output %v", code, out)
		}
		if creds, _ := out["missingCredentials"].([]any); len(creds) != 1 || creds[0] != "deploy-key" {
			t.Fatalf("missingCredentials %v", out["missingCredentials"])
		}
		calls := h.flow.flowCalls()
		last := calls[len(calls)-1]
		got := last.Args[0].(pendingAnswer)
		if got.Pending != pending || got.Choice != "" || got.Content != "yes, go ahead" || got.Grant == nil {
			t.Fatalf("flow received %+v", got)
		}
		if got.Grant.Scope != "push" || got.Grant.UntilRevoked || got.Grant.Until == nil || !got.Grant.Until.Equal(until) ||
			!slices.Equal(got.Grant.Credentials, []string{"deploy-key"}) {
			t.Fatalf("grant %+v", got.Grant)
		}
		if last.Origin.Words != "the user's words" {
			t.Fatalf("origin words %q", last.Origin.Words)
		}
	})

	t.Run("a choice without a grant passes a nil grant", func(t *testing.T) {
		code, _ := h.call(t, answer, `{"key":"k3",`+p+`,"choice":"agree"}`)
		if code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
		calls := h.flow.flowCalls()
		if got := calls[len(calls)-1].Args[0].(pendingAnswer); got.Grant != nil || got.Choice != "agree" {
			t.Fatalf("flow received %+v", got)
		}
	})
}

func TestGrantAndInstructionTools(t *testing.T) {
	project := ids.New[ids.ProjectID]()
	proj := `"project":"` + string(project) + `"`

	t.Run("give grant field rules", func(t *testing.T) {
		h := newControlHarness("")
		give := toolByID(t, controlGrantTools(h.deps), controlIDGiveGrant)
		for _, tc := range []struct{ body, field string }{
			{`{"key":"k","project":"x","scope":"s","untilRevoked":true}`, "project"},
			{`{"key":"k",` + proj + `,"scope":" ","untilRevoked":true}`, "scope"},
			{`{"key":"k",` + proj + `,"untilRevoked":true}`, "scope"},
			{`{"key":"k",` + proj + `,"scope":"s"}`, "until"},
			{`{"key":"k",` + proj + `,"scope":"s","until":"2027-02-01T00:00:00Z","untilRevoked":true}`, "until"},
			{`{"key":"k",` + proj + `,"scope":"s","until":"0001-01-01T00:00:00Z"}`, "until"},
		} {
			code, out := h.call(t, give, tc.body)
			wantInvalid(t, code, out, tc.field)
		}
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times", n)
		}
	})

	t.Run("give grant passes the terms to flow", func(t *testing.T) {
		h := newControlHarness("")
		give := toolByID(t, controlGrantTools(h.deps), controlIDGiveGrant)
		h.flow.given = grantGiven{
			controlReply:       controlReply{Outcome: ControlApplied},
			Grant:              "g-7",
			MissingCredentials: []string{"c2"},
		}
		code, out := h.call(t, give, `{"key":"k1",`+proj+`,"scope":"push to main","untilRevoked":true,"credentials":["c1","c2"]}`)
		if code != http.StatusOK || out["grant"] != "g-7" || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		if creds, _ := out["missingCredentials"].([]any); len(creds) != 1 || creds[0] != "c2" {
			t.Fatalf("missingCredentials %v", out["missingCredentials"])
		}
		call := h.flow.flowCalls()[0]
		got := call.Args[0].(grantRequest)
		if call.Method != "giveGrant" || got.Project != project || got.Scope != "push to main" || !got.UntilRevoked ||
			got.Until != nil || !slices.Equal(got.Credentials, []string{"c1", "c2"}) {
			t.Fatalf("flow received %+v", call)
		}
		if call.Origin.Words != "the user's words" {
			t.Fatalf("origin words %q", call.Origin.Words)
		}
		if run := h.runner.runCalls()[0].Call; run.Control != controlIDGiveGrant || run.Target != string(project) {
			t.Fatalf("runner received %+v", run)
		}

		code, out = h.call(t, give, `{"key":"k2",`+proj+`,"scope":"s","until":"2027-03-01T10:00:00+08:00"}`)
		if code != http.StatusOK {
			t.Fatalf("status %d output %v", code, out)
		}
		calls := h.flow.flowCalls()
		got = calls[len(calls)-1].Args[0].(grantRequest)
		if got.Until == nil || !got.Until.Equal(time.Date(2027, 3, 1, 2, 0, 0, 0, time.UTC)) || got.UntilRevoked {
			t.Fatalf("flow received %+v", got)
		}
	})

	t.Run("revoke and delete refuse a blank identifier and target the object", func(t *testing.T) {
		h := newControlHarness("")
		tools := controlGrantTools(h.deps)
		revoke := toolByID(t, tools, controlIDRevokeGrant)
		del := toolByID(t, tools, controlIDDeleteInstruction)
		code, out := h.call(t, revoke, `{"key":"k1","grant":"  "}`)
		wantInvalid(t, code, out, "grant")
		code, out = h.call(t, revoke, `{"key":"k1"}`)
		wantInvalid(t, code, out, "grant")
		code, out = h.call(t, del, `{"key":"k1","instruction":""}`)
		wantInvalid(t, code, out, "instruction")
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times", n)
		}

		h.flow.revoked = controlReply{Outcome: ControlNotApplied, Reason: "already revoked"}
		code, out = h.call(t, revoke, `{"key":"k2","grant":"g-7"}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "already revoked" {
			t.Fatalf("status %d output %v", code, out)
		}
		h.flow.deleted = controlReply{Outcome: ControlApplied}
		code, out = h.call(t, del, `{"key":"k3","instruction":"i-3"}`)
		if code != http.StatusOK || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		runs, calls := h.runner.runCalls(), h.flow.flowCalls()
		if runs[0].Call.Control != controlIDRevokeGrant || runs[0].Call.Target != "g-7" ||
			runs[1].Call.Control != controlIDDeleteInstruction || runs[1].Call.Target != "i-3" {
			t.Fatalf("runner received %+v", runs)
		}
		if calls[0].Method != "revokeGrant" || calls[0].Args[0] != "g-7" ||
			calls[1].Method != "deleteInstruction" || calls[1].Args[0] != "i-3" {
			t.Fatalf("flow received %+v", calls)
		}
	})

	t.Run("add instruction refuses an invalid project and targets the project", func(t *testing.T) {
		h := newControlHarness("")
		add := toolByID(t, controlGrantTools(h.deps), controlIDAddInstruction)
		code, out := h.call(t, add, `{"key":"k1","project":"x"}`)
		wantInvalid(t, code, out, "project")
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times", n)
		}

		code, out = h.call(t, add, `{"key":"k2",`+proj+`}`)
		if code != http.StatusOK {
			t.Fatalf("status %d output %v", code, out)
		}
		if run := h.runner.runCalls()[0].Call; run.Control != controlIDAddInstruction || run.Target != string(project) {
			t.Fatalf("runner received %+v", run)
		}
	})

	t.Run("add instruction hands flow the run's words and no text of the assistant", func(t *testing.T) {
		h := newControlHarness("")
		add := toolByID(t, controlGrantTools(h.deps), controlIDAddInstruction)
		h.flow.added = instructionAdded{controlReply: controlReply{Outcome: ControlApplied}, Instruction: "i-9"}
		code, out := h.call(t, add, `{"key":"k1",`+proj+`}`)
		if code != http.StatusOK || out["instruction"] != "i-9" || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		calls := h.flow.flowCalls()
		if len(calls) != 1 || calls[0].Method != "addInstruction" {
			t.Fatalf("flow received %+v, want one addInstruction", calls)
		}
		if got := calls[0]; len(got.Args) != 1 || got.Args[0] != project {
			t.Fatalf("flow received arguments %v, want only the project", got.Args)
		}
		if got := calls[0].Origin.Words; got != "the user's words" {
			t.Fatalf("flow received words %q, want the run's words", got)
		}
	})
}

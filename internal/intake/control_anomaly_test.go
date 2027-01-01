package intake

import (
	"net/http"
	"strings"
	"testing"
)

func TestMarkAnomalyKnownTool(t *testing.T) {
	h := newControlHarness("")
	tl := toolByID(t, controlAnomalyTools(h.deps), controlIDMarkKnown)
	const anomaly = "stuck-dispatch:p1"

	t.Run("a blank anomaly or reason gives 422 without a call", func(t *testing.T) {
		for _, tc := range []struct{ field, body string }{
			{"anomaly", `{"key":"k1","reason":"why"}`},
			{"anomaly", `{"key":"k1","anomaly":" \t","reason":"why"}`},
			{"reason", `{"key":"k1","anomaly":"` + anomaly + `"}`},
			{"reason", `{"key":"k1","anomaly":"` + anomaly + `","reason":" \n"}`},
		} {
			code, out := h.call(t, tl, tc.body)
			wantInvalid(t, code, out, tc.field)
		}
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times for invalid input", n)
		}
		if n := len(h.reconcile.markKnownCalls()); n != 0 {
			t.Fatalf("reconcile called %d times for invalid input", n)
		}
	})

	t.Run("the runner gets an unkeyed call and the reason reaches the port as given", func(t *testing.T) {
		h.reconcile.reply = ControlReply{Outcome: ControlApplied}
		const reason = "  known, see the note \n"
		code, out := h.call(t, tl, `{"key":"k2","anomaly":"`+anomaly+`","reason":`+jsonString(t, reason)+`}`)
		if code != http.StatusOK || out["outcome"] != "applied" || out["key"] != "k2" || out["entry"] != float64(7) {
			t.Fatalf("status %d output %v", code, out)
		}
		runs := h.runner.runCalls()
		if len(runs) != 1 {
			t.Fatalf("runner calls %d", len(runs))
		}
		got := runs[0]
		if got.Caller != h.caller || got.Call.Control != controlIDMarkKnown || got.Call.Target != anomaly ||
			got.Call.Key != "k2" || got.Call.Keyed {
			t.Fatalf("runner received %+v", got)
		}
		calls := h.reconcile.markKnownCalls()
		if len(calls) != 1 || calls[0].Anomaly != anomaly || calls[0].Reason != reason {
			t.Fatalf("port received %+v", calls)
		}
	})

	t.Run("not applied with its reason reaches the output", func(t *testing.T) {
		h.reconcile.reply = ControlReply{Outcome: ControlNotApplied, Reason: "no such anomaly"}
		code, out := h.call(t, tl, `{"key":"k3","anomaly":"`+anomaly+`","reason":"why"}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "no such anomaly" {
			t.Fatalf("status %d output %v", code, out)
		}
	})

	t.Run("the description says what marking known means", func(t *testing.T) {
		d := tl.Operation.Descriptor().Description
		for _, want := range []string{"stays listed", "needing action", "anomaly queries", "updates the reason"} {
			if !strings.Contains(d, want) {
				t.Fatalf("description %q lacks %q", d, want)
			}
		}
	})
}

func TestControlReplyValidRefusesPendingMarkKnown(t *testing.T) {
	pending := ControlReply{Outcome: ControlPending}
	applied := ControlReply{Outcome: ControlApplied}
	notApplied := ControlReply{Outcome: ControlNotApplied, Reason: "no such anomaly"}

	if err := controlReplyValid(controlIDMarkKnown, pending); err == nil {
		t.Fatal("a pending reply to mark-known was accepted")
	}
	for _, r := range []ControlReply{applied, notApplied} {
		if err := controlReplyValid(controlIDMarkKnown, r); err != nil {
			t.Fatalf("reply %+v to mark-known refused: %v", r, err)
		}
	}
	if err := controlReplyValid(controlIDMarkKnown, ControlReply{Outcome: ControlNotApplied}); err == nil {
		t.Fatal("not applied without a reason was accepted")
	}
	if err := controlReplyValid(controlIDRegisterProject, pending); err == nil {
		t.Fatal("a pending reply to register-project was accepted")
	}
	for _, id := range []string{controlIDHoldItem, controlIDCancelUnit, controlIDSubmitRequirement, controlIDRetry} {
		if err := controlReplyValid(id, pending); err != nil {
			t.Fatalf("pending reply to %s refused: %v", id, err)
		}
	}
}

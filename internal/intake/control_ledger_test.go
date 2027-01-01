package intake

import (
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestLedgerCorrectionTools(t *testing.T) {
	event := ids.New[ids.EventID]()
	cause := ids.New[ids.EventID]()
	decision := ids.New[ids.DecisionID]()
	pending := ids.New[ids.PendingID]()
	run := ids.New[ids.RunID]()
	q := func(s string) string { return `"` + s + `"` }
	ev := `"event":"` + string(event) + `"`
	dec := `"decision":"` + string(decision) + `"`
	const why = `"reason":"typo in the ledger"`

	t.Run("a shape that is refused gives 422 without the given texts", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlLedgerTools(h.deps), controlIDCorrectLedger)
		bad := map[string]struct{ body, field string }{
			"blank reason":              {`{"key":"k","reason":"  ",` + ev + `,"eventFix":{"reason":"x-secret"}}`, "reason"},
			"neither target":            {`{"key":"k",` + why + `}`, "event"},
			"both targets":              {`{"key":"k",` + why + `,` + ev + `,` + dec + `,"eventFix":{"reason":"x-secret"}}`, "event"},
			"invalid event":             {`{"key":"k",` + why + `,"event":"secret-bad","eventFix":{"reason":"x-secret"}}`, "event"},
			"event without fix":         {`{"key":"k",` + why + `,` + ev + `}`, "eventFix"},
			"event with decision fix":   {`{"key":"k",` + why + `,` + ev + `,"decisionFix":{"choice":"x-secret"}}`, "eventFix"},
			"decision without fix":      {`{"key":"k",` + why + `,` + dec + `}`, "decisionFix"},
			"decision with event fix":   {`{"key":"k",` + why + `,` + dec + `,"eventFix":{"reason":"x-secret"}}`, "decisionFix"},
			"event fix changes nothing": {`{"key":"k",` + why + `,` + ev + `,"eventFix":{}}`, "eventFix"},
			"decision fix nothing":      {`{"key":"k",` + why + `,` + dec + `,"decisionFix":{}}`, "decisionFix"},
			"cause without member":      {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"cause":{}}}`, "eventFix.cause"},
			"cause with two members":    {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"cause":{"event":` + q(string(cause)) + `,"run":` + q(string(run)) + `}}}`, "eventFix.cause"},
			"train report zero":         {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"cause":{"trainReport":0}}}`, "trainReport"},
			"train report negative":     {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"cause":{"trainReport":-3}}}`, "trainReport"},
			"invalid cause event":       {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"cause":{"event":"secret-bad"}}}`, "eventFix.cause.event"},
			"invalid cause control":     {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"cause":{"control":"secret bad key"}}}`, "eventFix.cause.control"},
			"blank issue text":          {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"issueTexts":{"i1":" "}}}`, "issueTexts"},
			"blank issue id":            {`{"key":"k",` + why + `,` + ev + `,"eventFix":{"issueTexts":{" ":"x-secret"}}}`, "issueTexts"},
			"basis without member":      {`{"key":"k",` + why + `,` + dec + `,"decisionFix":{"basis":{}}}`, "basis"},
			"basis with both":           {`{"key":"k",` + why + `,` + dec + `,"decisionFix":{"basis":{"grant":"g-secret","pending":` + q(string(pending)) + `}}}`, "basis"},
			"invalid basis pending":     {`{"key":"k",` + why + `,` + dec + `,"decisionFix":{"basis":{"pending":"secret-bad"}}}`, "basis.pending"},
		}
		for name, tc := range bad {
			code, out := h.call(t, tl, tc.body)
			wantInvalid(t, code, out, tc.field)
			detail, _ := out["detail"].(string)
			for _, secret := range []string{"x-secret", "secret-bad", "secret bad key", "g-secret", "typo in the ledger"} {
				if strings.Contains(detail, secret) {
					t.Fatalf("%s: detail %q repeats %q", name, detail, secret)
				}
			}
		}
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times for invalid input", n)
		}
	})

	t.Run("an event fix reaches the port with absent members nil", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlLedgerTools(h.deps), controlIDCorrectLedger)
		h.items.replies = map[string]ControlReply{"CorrectLedger": {Outcome: ControlApplied}}
		code, out := h.call(t, tl, `{"key":"k1",`+why+`,`+ev+`,"eventFix":{"reason":"new reason"}}`)
		if code != http.StatusOK || out["outcome"] != "applied" || out["key"] != "k1" {
			t.Fatalf("status %d output %v", code, out)
		}
		newReason := "new reason"
		want := ControlLedgerCorrection{Reason: "typo in the ledger", Event: event, EventFix: &ControlEventFix{Reason: &newReason}}
		calls := h.items.itemCalls()
		if len(calls) != 1 || calls[0].Method != "CorrectLedger" || calls[0].Origin.Words != "the user's words" ||
			!reflect.DeepEqual(calls[0].Args[0], want) {
			t.Fatalf("port received %+v", calls)
		}
		if r := h.runner.runCalls()[0]; r.Call.Control != controlIDCorrectLedger || r.Call.Target != "event:"+string(event) || !r.Call.Keyed {
			t.Fatalf("runner received %+v", r)
		}

		h.items.replies = map[string]ControlReply{"CorrectLedger": {Outcome: ControlNotApplied, Reason: "no such event"}}
		body := `{"key":"k2",` + why + `,` + ev + `,"eventFix":{"cause":{"trainReport":7},"issueTexts":{"i1":"text"}}}`
		code, out = h.call(t, tl, body)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "no such event" {
			t.Fatalf("status %d output %v", code, out)
		}
		got := h.items.itemCalls()[1].Args[0].(ControlLedgerCorrection)
		if got.EventFix.Reason != nil || got.EventFix.Cause == nil || *got.EventFix.Cause != (ControlEventCause{TrainReport: 7}) ||
			!reflect.DeepEqual(got.EventFix.IssueTexts, map[string]string{"i1": "text"}) {
			t.Fatalf("port received %+v", got.EventFix)
		}
	})

	t.Run("each cause member is passed alone", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlLedgerTools(h.deps), controlIDCorrectLedger)
		h.items.replies = map[string]ControlReply{"CorrectLedger": {Outcome: ControlApplied}}
		members := []struct {
			json string
			want ControlEventCause
		}{
			{`"event":` + q(string(cause)), ControlEventCause{Event: cause}},
			{`"decision":` + q(string(decision)), ControlEventCause{Decision: decision}},
			{`"pending":` + q(string(pending)), ControlEventCause{Pending: pending}},
			{`"run":` + q(string(run)), ControlEventCause{Run: run}},
			{`"control":"conv:key-1"`, ControlEventCause{Control: "conv:key-1"}},
		}
		for i, m := range members {
			code, out := h.call(t, tl, `{"key":"k`+string(rune('a'+i))+`",`+why+`,`+ev+`,"eventFix":{"cause":{`+m.json+`}}}`)
			if code != http.StatusOK {
				t.Fatalf("%s: status %d output %v", m.json, code, out)
			}
			got := h.items.itemCalls()[i].Args[0].(ControlLedgerCorrection)
			if got.EventFix.Cause == nil || *got.EventFix.Cause != m.want {
				t.Fatalf("%s: port received %+v", m.json, got.EventFix.Cause)
			}
		}
	})

	t.Run("a decision fix reaches the port with absent members nil", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlLedgerTools(h.deps), controlIDCorrectLedger)
		h.items.replies = map[string]ControlReply{"CorrectLedger": {Outcome: ControlApplied}}
		body := `{"key":"k1",` + why + `,` + dec + `,"decisionFix":{"choice":"b","options":["a","b"],"basis":{"grant":"g1"}}}`
		code, out := h.call(t, tl, body)
		if code != http.StatusOK || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		choice := "b"
		want := ControlLedgerCorrection{Reason: "typo in the ledger", Decision: decision, DecisionFix: &ControlDecisionFix{
			Choice: &choice, Options: []string{"a", "b"}, Basis: &ControlDecisionBasis{Grant: "g1"},
		}}
		calls := h.items.itemCalls()
		if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args[0], want) {
			t.Fatalf("port received %+v", calls)
		}
		if r := h.runner.runCalls()[0]; r.Call.Target != "decision:"+string(decision) {
			t.Fatalf("runner received %+v", r)
		}

		code, _ = h.call(t, tl, `{"key":"k2",`+why+`,`+dec+`,"decisionFix":{"question":"q?","basis":{"pending":`+q(string(pending))+`}}}`)
		if code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
		got := h.items.itemCalls()[1].Args[0].(ControlLedgerCorrection).DecisionFix
		if got.Choice != nil || got.Options != nil || got.Question == nil || *got.Question != "q?" ||
			got.Basis == nil || *got.Basis != (ControlDecisionBasis{Pending: pending}) {
			t.Fatalf("port received %+v", got)
		}
	})

	t.Run("delete event", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlLedgerTools(h.deps), controlIDDeleteEvent)
		for _, body := range []string{
			`{"key":"k","event":"secret-bad","reason":"dup"}`,
			`{"key":"k","reason":"dup"}`,
		} {
			code, out := h.call(t, tl, body)
			wantInvalid(t, code, out, "event")
			if detail, _ := out["detail"].(string); strings.Contains(detail, "secret-bad") {
				t.Fatalf("detail %q repeats the input", detail)
			}
		}
		code, out := h.call(t, tl, `{"key":"k","event":"`+string(event)+`","reason":"  "}`)
		wantInvalid(t, code, out, "reason")
		if n := len(h.runner.runCalls()); n != 0 {
			t.Fatalf("runner called %d times for invalid input", n)
		}

		h.items.replies = map[string]ControlReply{"DeleteEvent": {Outcome: ControlNotApplied, Reason: "landing cannot be deleted"}}
		code, out = h.call(t, tl, `{"key":"k3","event":"`+string(event)+`","reason":" duplicate "}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "landing cannot be deleted" {
			t.Fatalf("status %d output %v", code, out)
		}
		calls := h.items.itemCalls()
		if len(calls) != 1 || calls[0].Method != "DeleteEvent" || calls[0].Args[0] != event || calls[0].Args[1] != " duplicate " {
			t.Fatalf("port received %+v", calls)
		}
		if r := h.runner.runCalls()[0]; r.Call.Control != controlIDDeleteEvent || r.Call.Target != string(event) || !r.Call.Keyed {
			t.Fatalf("runner received %+v", r)
		}
	})
}

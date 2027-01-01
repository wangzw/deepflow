package tools

import (
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const correctionReason = "The first text named the wrong index."

// correctionBody returns a correction of decision that passes the tool's
// checks, with the members of extra added or replaced.
func correctionBody(decision ids.DecisionID, extra map[string]any) map[string]any {
	body := decisionBody(map[string]any{"decision": decision, "reason": correctionReason})
	maps.Copy(body, extra)
	return body
}

// TestCorrectDecisionOwnOnly checks that a session corrects a decision an
// earlier run of it recorded through the tool and is refused one another
// session's run recorded and one its own run wrote in a result.
func TestCorrectDecisionOwnOnly(t *testing.T) {
	w := newWorld()
	c := w.caller(agent.KindEngineer)
	r := newDBRig(t, w, c)
	own, foreign, inResult := ids.New[ids.DecisionID](), ids.New[ids.DecisionID](), ids.New[ids.DecisionID]()
	r.ledger.decisionRecords = map[ids.DecisionID]port.DecisionRecord{
		own:      {Run: r.earlierRun, RegisteredByTool: true},
		foreign:  {Run: ids.New[ids.RunID](), RegisteredByTool: true},
		inResult: {Run: r.earlierRun, RegisteredByTool: false},
	}

	for name, decision := range map[string]ids.DecisionID{
		"another session's decision":       foreign,
		"own decision written in a result": inResult,
	} {
		rec := post(t, r.tools[IDCorrectDecision], correctionBody(decision, nil))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s: status %d, want 403 %s; body %s", name, rec.Code, problemNotOwnDecision, rec.Body)
		}
		if typ, _ := problemOf(t, rec); typ != problemNotOwnDecision {
			t.Fatalf("%s: type %q, want %s", name, typ, problemNotOwnDecision)
		}
	}
	if slices.Contains(r.ledger.calls, "CorrectDecision") {
		t.Fatalf("ledger calls %v include CorrectDecision", r.ledger.calls)
	}

	r.store.txs, r.ledger.txs = nil, nil
	var out struct {
		Decision ids.DecisionID `json:"decision"`
	}
	decode(t, post(t, r.tools[IDCorrectDecision], correctionBody(own, map[string]any{"basis": map[string]any{"grant": "grant-7"}})), &out)
	if out.Decision != own {
		t.Fatalf("answer names decision %s, want %s", out.Decision, own)
	}
	want := port.DecisionCorrection{
		Decision: own, Run: c.Run, Content: decisionContent(&port.DecisionBasis{Grant: "grant-7"}), Reason: correctionReason,
	}
	if len(r.ledger.corrections) != 1 || !reflect.DeepEqual(r.ledger.corrections[0], want) {
		t.Fatalf("corrections %+v, want %+v", r.ledger.corrections, want)
	}
	r.requireOneTransaction(t)
}

// TestCorrectDecisionRejects checks the invalid corrections and the unknown
// decision.
func TestCorrectDecisionRejects(t *testing.T) {
	w := newWorld()
	cases := []struct {
		name   string
		extra  map[string]any
		status int
		typ    string
		detail string
	}{
		{"blank reason", map[string]any{"reason": " "}, http.StatusUnprocessableEntity, problemInvalidRequest, "reason"},
		{"blank choice", map[string]any{"choice": ""}, http.StatusUnprocessableEntity, problemInvalidRequest, "choice"},
		{"malformed decision", map[string]any{"decision": "decision-1"}, http.StatusUnprocessableEntity, problemInvalidRequest, "decision"},
		{"unknown decision", map[string]any{"decision": ids.New[ids.DecisionID]()}, http.StatusNotFound, problemNotFound, "unknown decision"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := w.caller(agent.KindArchitect)
			r := newDBRig(t, w, c)
			own := ids.New[ids.DecisionID]()
			r.ledger.decisionRecords = map[ids.DecisionID]port.DecisionRecord{own: {Run: c.Run, RegisteredByTool: true}}
			rec := post(t, r.tools[IDCorrectDecision], correctionBody(own, tc.extra))
			typ, detail := problemOf(t, rec)
			if rec.Code != tc.status || typ != tc.typ || !strings.Contains(detail, tc.detail) {
				t.Fatalf("status %d type %q detail %q, want %d %s naming %q", rec.Code, typ, detail, tc.status, tc.typ, tc.detail)
			}
			if len(r.ledger.corrections) != 0 {
				t.Fatalf("corrections %+v", r.ledger.corrections)
			}
		})
	}
}

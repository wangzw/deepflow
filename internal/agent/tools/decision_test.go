package tools

import (
	"maps"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type decisionAnswer struct {
	Decision ids.DecisionID `json:"decision"`
	Repeated bool           `json:"repeated"`
}

// decisionBody returns a decision that passes the tools' checks, with the
// members of extra added or replaced.
func decisionBody(extra map[string]any) map[string]any {
	body := map[string]any{
		"question":  "Which index serves the lookup?",
		"options":   []string{"a covering index", "a partial index"},
		"choice":    "a covering index",
		"rationale": "The lookup reads every column of the row.",
		"revert":    "Drop the index.",
	}
	maps.Copy(body, extra)
	return body
}

// decisionContent is the content decisionBody carries, with basis.
func decisionContent(basis *port.DecisionBasis) port.DecisionContent {
	return port.DecisionContent{
		Question:  "Which index serves the lookup?",
		Options:   []string{"a covering index", "a partial index"},
		Choice:    "a covering index",
		Rationale: "The lookup reads every column of the row.",
		Undo:      "Drop the index.",
		Basis:     basis,
	}
}

// TestDecisionInputMatchesResultDecision checks that the decision tool takes
// the members of a result's decision, by JSON name and Go type, without the
// local references.
func TestDecisionInputMatchesResultDecision(t *testing.T) {
	members := func(typ reflect.Type) map[string]reflect.Type {
		out := map[string]reflect.Type{}
		for i := range typ.NumField() {
			f := typ.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			out[name] = f.Type
		}
		return out
	}
	want := members(reflect.TypeFor[kinds.Decision]())
	delete(want, "ref")
	delete(want, "item_ref")
	if got := members(reflect.TypeFor[recordDecisionIn]()); !maps.Equal(got, want) {
		t.Fatalf("decision input members %v, want %v", got, want)
	}
}

// TestRecordDecision checks what an engineer and an architect record, in one
// transaction with the session's runs, and the inputs the tool refuses.
func TestRecordDecision(t *testing.T) {
	w := newWorld()
	pending := ids.New[ids.PendingID]()

	t.Run("engineer", func(t *testing.T) {
		c := w.caller(agent.KindEngineer)
		r := newDBRig(t, w, c)
		body := decisionBody(map[string]any{
			"item": w.workA, "basis": map[string]any{"pending": pending}, "rejected_issues": []string{"Split the table."},
		})
		var first decisionAnswer
		decode(t, post(t, r.tools[IDRecordDecision], body), &first)
		if first.Decision == "" || first.Repeated {
			t.Fatalf("answer %+v, want a new decision", first)
		}
		content := decisionContent(&port.DecisionBasis{Pending: pending})
		content.RejectedIssues = []string{"Split the table."}
		want := port.DecisionInput{
			Project: w.projectA, Item: w.workA, Run: c.Run, SessionRuns: []ids.RunID{r.earlierRun, c.Run},
			DecisionContent: content,
		}
		if len(r.ledger.recorded) != 1 || !reflect.DeepEqual(r.ledger.recorded[0], want) {
			t.Fatalf("recorded %+v, want %+v", r.ledger.recorded, want)
		}
		r.requireOneTransaction(t)

		var again decisionAnswer
		decode(t, post(t, r.tools[IDRecordDecision], body), &again)
		if !again.Repeated || again.Decision != first.Decision || len(r.ledger.recorded) != 1 {
			t.Fatalf("repeat: answer %+v, %d recorded; want decision %s repeated, 1 recorded", again, len(r.ledger.recorded), first.Decision)
		}
	})

	t.Run("architect", func(t *testing.T) {
		c := w.caller(agent.KindArchitect)
		r := newDBRig(t, w, c)
		var out decisionAnswer
		decode(t, post(t, r.tools[IDRecordDecision], decisionBody(map[string]any{"basis": map[string]any{"grant": "grant-7"}})), &out)
		decode(t, post(t, r.tools[IDRecordDecision], decisionBody(map[string]any{"item": w.unitA})), &out)
		runs := []ids.RunID{r.earlierRun, c.Run}
		want := []port.DecisionInput{
			{Project: w.projectA, Run: c.Run, SessionRuns: runs, DecisionContent: decisionContent(&port.DecisionBasis{Grant: "grant-7"})},
			{Project: w.projectA, Item: w.unitA, Run: c.Run, SessionRuns: runs, DecisionContent: decisionContent(nil)},
		}
		if !reflect.DeepEqual(r.ledger.recorded, want) {
			t.Fatalf("recorded %+v, want %+v", r.ledger.recorded, want)
		}
	})

	cases := []struct {
		name   string
		extra  map[string]any
		status int
		detail string
	}{
		{"work item of another task", map[string]any{"item": w.workB}, http.StatusUnprocessableEntity, "item"},
		{"another task", map[string]any{"item": w.taskB}, http.StatusUnprocessableEntity, "item"},
		{"malformed item", map[string]any{"item": "item-a"}, http.StatusUnprocessableEntity, "item"},
		{"unknown item", map[string]any{"item": ids.New[ids.ItemID]()}, http.StatusNotFound, "unknown item"},
		{"blank question", map[string]any{"question": " "}, http.StatusUnprocessableEntity, "question"},
		{"blank choice", map[string]any{"choice": ""}, http.StatusUnprocessableEntity, "choice"},
		{"blank rationale", map[string]any{"rationale": "\n"}, http.StatusUnprocessableEntity, "rationale"},
		{"blank revert", map[string]any{"revert": ""}, http.StatusUnprocessableEntity, "revert"},
		{"no option", map[string]any{"options": []string{}}, http.StatusUnprocessableEntity, "options"},
		{"basis with both", map[string]any{"basis": map[string]any{"grant": "grant-7", "pending": pending}}, http.StatusUnprocessableEntity, "basis"},
		{"basis with neither", map[string]any{"basis": map[string]any{}}, http.StatusUnprocessableEntity, "basis"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newDBRig(t, w, w.caller(agent.KindEngineer))
			rec := post(t, r.tools[IDRecordDecision], decisionBody(tc.extra))
			typ, detail := problemOf(t, rec)
			wantType := problemInvalidRequest
			if tc.status == http.StatusNotFound {
				wantType = problemNotFound
			}
			if rec.Code != tc.status || typ != wantType || !strings.Contains(detail, tc.detail) {
				t.Fatalf("status %d type %q detail %q, want %d %s naming %q", rec.Code, typ, detail, tc.status, wantType, tc.detail)
			}
			if len(r.ledger.recorded) != 0 {
				t.Fatalf("recorded %+v", r.ledger.recorded)
			}
		})
	}
}

// TestRecordDecisionTextProblems checks that the ledger's refusal of the text
// answers 422 naming every problem.
func TestRecordDecisionTextProblems(t *testing.T) {
	w := newWorld()
	r := newDBRig(t, w, w.caller(agent.KindArchitect))
	problems := []string{"question: longer than 300 characters", "rationale: holds a heading"}
	r.ledger.write = func(*gorm.DB) error { return &port.TextFormatError{Problems: problems} }

	rec := post(t, r.tools[IDRecordDecision], decisionBody(nil))
	typ, detail := problemOf(t, rec)
	if rec.Code != http.StatusUnprocessableEntity || typ != problemInvalidRequest {
		t.Fatalf("status %d type %q, want 422 %s", rec.Code, typ, problemInvalidRequest)
	}
	for _, p := range problems {
		if !strings.Contains(detail, p) {
			t.Errorf("detail %q does not name %q", detail, p)
		}
	}
}

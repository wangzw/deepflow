package tools

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type askAnswer struct {
	Question agent.QuestionID `json:"question"`
	Task     ids.ItemID       `json:"task"`
	Project  ids.ProjectID    `json:"project"`
	Repeated bool             `json:"repeated"`
}

func ask(t *testing.T, r *rig, body map[string]any) (int, askAnswer, string) {
	t.Helper()
	rec := post(t, r.tools[IDAskQuestion], body)
	if rec.Code != http.StatusOK {
		typ, _ := problemOf(t, rec)
		return rec.Code, askAnswer{}, typ
	}
	var out askAnswer
	decode(t, rec, &out)
	return rec.Code, out, ""
}

// TestAskQuestionArchitect checks that an architect asks a task of another
// project, under an ID scoped by its session, in the caller's tenant.
func TestAskQuestionArchitect(t *testing.T) {
	w := newWorld()
	c := w.caller(agent.KindArchitect)
	r := newRig(w, c)

	status, out, typ := ask(t, r, map[string]any{"id": "q-1", "text": "Which schema version?", "task": w.taskB})
	if status != http.StatusOK {
		t.Fatalf("status %d %s", status, typ)
	}
	wantID := agent.QuestionID(string(c.Session) + ":q-1")
	if want := (askAnswer{Question: wantID, Task: w.taskB, Project: w.projectB}); out != want {
		t.Fatalf("answer %+v, want %+v", out, want)
	}
	want := port.QuestionInput{ID: wantID, Run: c.Run, Target: w.taskB, TargetProject: w.projectB, Text: "Which schema version?"}
	if len(r.store.recorded) != 1 || r.store.recorded[0] != want {
		t.Fatalf("recorded %+v, want %+v", r.store.recorded, want)
	}
	if !slices.Equal(r.ledger.tenants, []tenant.ID{testTenant}) || !slices.Equal(r.store.tenants, []tenant.ID{testTenant}) {
		t.Fatalf("ledger saw tenants %v, store %v; want %s each", r.ledger.tenants, r.store.tenants, testTenant)
	}

	long := strings.Repeat("x", maxQuestionIDLen)
	if status, out, typ := ask(t, r, map[string]any{"id": long, "text": "t", "task": w.taskA}); status != http.StatusOK || len(out.Question) > 255 {
		t.Fatalf("a %d-byte id: status %d %s, question id %d bytes", len(long), status, typ, len(out.Question))
	}
}

// TestAskQuestionEngineer checks that an engineer asks the task of its own
// unit and is refused another task.
func TestAskQuestionEngineer(t *testing.T) {
	w := newWorld()
	c := w.caller(agent.KindEngineer)
	r := newRig(w, c)

	for _, body := range []map[string]any{
		{"id": "q-1", "text": "May I split the table?"},
		{"id": "q-2", "text": "May I split the table?", "task": w.taskA},
	} {
		status, out, typ := ask(t, r, body)
		if status != http.StatusOK || out.Task != w.taskA || out.Project != w.projectA {
			t.Fatalf("%v: status %d %s, answer %+v; want task %s in %s", body, status, typ, out, w.taskA, w.projectA)
		}
	}

	status, _, typ := ask(t, r, map[string]any{"id": "q-3", "text": "May I split the table?", "task": w.taskB})
	if status != http.StatusUnprocessableEntity || typ != problemInvalidRequest {
		t.Fatalf("another task: status %d %s, want 422 %s", status, typ, problemInvalidRequest)
	}
	if len(r.store.recorded) != 2 {
		t.Fatalf("recorded %d questions, want 2", len(r.store.recorded))
	}
}

// TestAskQuestionRepeat checks that resubmitting a question returns the
// recorded one and that reusing its ID for other content is a conflict.
func TestAskQuestionRepeat(t *testing.T) {
	w := newWorld()
	r := newRig(w, w.caller(agent.KindArchitect))
	body := map[string]any{"id": "q-1", "text": "Which schema version?", "task": w.taskA}

	_, first, _ := ask(t, r, body)
	status, again, typ := ask(t, r, body)
	if status != http.StatusOK || !again.Repeated || again.Question != first.Question || again.Task != first.Task {
		t.Fatalf("repeat: status %d %s, answer %+v; first %+v", status, typ, again, first)
	}

	for name, other := range map[string]map[string]any{
		"other text": {"id": "q-1", "text": "Which index?", "task": w.taskA},
		"other task": {"id": "q-1", "text": "Which schema version?", "task": w.taskB},
	} {
		if status, _, typ := ask(t, r, other); status != http.StatusConflict || typ != problemQuestionConflict {
			t.Errorf("%s: status %d %s, want 409 %s", name, status, typ, problemQuestionConflict)
		}
	}
	if len(r.store.recorded) != 1 {
		t.Fatalf("recorded %d questions, want 1", len(r.store.recorded))
	}
}

// TestAskQuestionChecksComposedID checks that an id that is no question id
// once the session's identifier is put in front is refused with 422 naming
// id before any port is called.
func TestAskQuestionChecksComposedID(t *testing.T) {
	w := newWorld()
	c := w.caller(agent.KindArchitect)
	c.Session = ids.SessionID(strings.Repeat("s", 40))
	r := newRig(w, c)

	rec := post(t, r.tools[IDAskQuestion], map[string]any{"id": strings.Repeat("x", maxQuestionIDLen), "text": "t", "task": w.taskA})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status %d, want 422; body %s", rec.Code, rec.Body)
	}
	if typ, detail := problemOf(t, rec); typ != problemInvalidRequest || !strings.HasPrefix(detail, "id: ") {
		t.Fatalf("type %q detail %q, want %s naming id", typ, detail, problemInvalidRequest)
	}
	if calls := r.portCalls(); len(calls) != 0 {
		t.Fatalf("ports called: %v", calls)
	}
}

// TestAskQuestionRejects checks the invalid inputs and the unknown task an
// architect can send.
func TestAskQuestionRejects(t *testing.T) {
	w := newWorld()
	cases := []struct {
		name   string
		body   map[string]any
		status int
		typ    string
		detail string
	}{
		{"empty id", map[string]any{"id": "", "text": "t", "task": w.taskA}, http.StatusUnprocessableEntity, problemInvalidRequest, "id"},
		{"blank id", map[string]any{"id": " ", "text": "t", "task": w.taskA}, http.StatusUnprocessableEntity, problemInvalidRequest, "id"},
		{"219-byte id", map[string]any{"id": strings.Repeat("x", 219), "text": "t", "task": w.taskA}, http.StatusUnprocessableEntity, problemInvalidRequest, "id"},
		{"control character in id", map[string]any{"id": "q\x01", "text": "t", "task": w.taskA}, http.StatusUnprocessableEntity, problemInvalidRequest, "id"},
		{"blank text", map[string]any{"id": "q", "text": " \n", "task": w.taskA}, http.StatusUnprocessableEntity, problemInvalidRequest, "text"},
		{"no task", map[string]any{"id": "q", "text": "t"}, http.StatusUnprocessableEntity, problemInvalidRequest, "task"},
		{"malformed task", map[string]any{"id": "q", "text": "t", "task": "task-a"}, http.StatusUnprocessableEntity, problemInvalidRequest, "task"},
		{"not a task", map[string]any{"id": "q", "text": "t", "task": w.unitB}, http.StatusUnprocessableEntity, problemInvalidRequest, "task"},
		{"unknown task", map[string]any{"id": "q", "text": "t", "task": ids.New[ids.ItemID]()}, http.StatusNotFound, problemNotFound, "unknown item"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(w, w.caller(agent.KindArchitect))
			rec := post(t, r.tools[IDAskQuestion], tc.body)
			typ, detail := problemOf(t, rec)
			if rec.Code != tc.status || typ != tc.typ || !strings.Contains(detail, tc.detail) {
				t.Fatalf("status %d type %q detail %q, want %d %s naming %q", rec.Code, typ, detail, tc.status, tc.typ, tc.detail)
			}
			if len(r.store.recorded) != 0 {
				t.Fatalf("recorded %+v", r.store.recorded)
			}
		})
	}
}

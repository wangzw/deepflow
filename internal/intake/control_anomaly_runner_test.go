package intake_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/intake"
)

// markKnownRig is the real runner over SQLite serving control_mark_known
// through httptest, with a reconcile double.
type markKnownRig struct {
	t    *testing.T
	rec  *intake.ControlReconcile
	row  func() intake.EntryRow
	send func(key, anomaly string) (int, map[string]any)
}

func newMarkKnownRig(t *testing.T) *markKnownRig {
	t.Helper()
	h := openIntakeDB(t)
	w := &controlWords{texts: []string{"it is known"}}
	r := intake.NewControlRunner(h, &intake.ControlSeq{}, clocktest.New(controlNow), w.read)
	ctx := inTenant(t, tenantA)
	conv := controlConversation(t, ctx, h, nil, nil)
	rec := intake.NewControlReconcile(intake.ControlReply{Outcome: intake.ControlApplied}, nil)
	tl := intake.MarkKnownControl(controlCaller(tenantA, conv), r, rec)

	gin.SetMode(gin.TestMode)
	d := tl.Operation.Descriptor()
	router := gin.New()
	router.Handle(d.Method, d.Path, tl.Handler)
	return &markKnownRig{
		t:   t,
		rec: rec,
		row: func() intake.EntryRow { return controlOnlyRow(t, ctx, h, conv) },
		send: func(key, anomaly string) (int, map[string]any) {
			t.Helper()
			body := `{"key":"` + key + `","anomaly":"` + anomaly + `","reason":"why"}`
			w := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(ctx, d.Method, d.Path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(w, req)
			out := map[string]any{}
			if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
				t.Fatalf("body %q: %v", w.Body, err)
			}
			return w.Code, out
		},
	}
}

func (g *markKnownRig) reached() int { return len(intake.ControlReconcileCalls(g.rec)) }

// TestMarkKnownRecordsItsOwnKey checks that the control entry, not
// reconcile, makes marking known idempotent per key.
func TestMarkKnownRecordsItsOwnKey(t *testing.T) {
	t.Run("an applied reply is not repeated", func(t *testing.T) {
		g := newMarkKnownRig(t)
		code, first := g.send("k1", "a1")
		if code != http.StatusOK || first["outcome"] != "applied" {
			t.Fatalf("first call %d %v", code, first)
		}
		code, second := g.send("k1", "a1")
		if code != http.StatusOK || second["entry"] != first["entry"] || second["outcome"] != "applied" {
			t.Fatalf("repeat %d %v, want the first entry and outcome", code, second)
		}
		if n := g.reached(); n != 1 {
			t.Fatalf("reconcile calls = %d, want 1", n)
		}
		row := g.row()
		controlWantSettled(t, row, intake.ControlApplied, "")
		if row.Control != "control_mark_known" || row.Target != "a1" || row.Words != "it is known" {
			t.Fatalf("entry = %+v", row)
		}
	})

	t.Run("a not-applied reply is not retried", func(t *testing.T) {
		g := newMarkKnownRig(t)
		intake.SetControlReconcile(g.rec, intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "no such anomaly"}, nil)
		_, first := g.send("k1", "a1")
		intake.SetControlReconcile(g.rec, intake.ControlReply{Outcome: intake.ControlApplied}, nil)
		code, second := g.send("k1", "a1")
		if code != http.StatusOK || first["outcome"] != "not-applied" || second["outcome"] != "not-applied" ||
			second["reason"] != "no such anomaly" || second["entry"] != first["entry"] {
			t.Fatalf("first %v, repeat %d %v", first, code, second)
		}
		if n := g.reached(); n != 1 {
			t.Fatalf("reconcile calls = %d, want 1", n)
		}
	})

	t.Run("an error leaves the entry pending and a retry settles it", func(t *testing.T) {
		g := newMarkKnownRig(t)
		intake.SetControlReconcile(g.rec, intake.ControlReply{}, errors.New("reconcile is down"))
		if code, _ := g.send("k1", "a1"); code == http.StatusOK {
			t.Fatal("a reconcile error gave 200")
		}
		controlWantSettled(t, g.row(), intake.ControlPending, "")
		intake.SetControlReconcile(g.rec, intake.ControlReply{Outcome: intake.ControlApplied}, nil)
		code, out := g.send("k1", "a1")
		if code != http.StatusOK || out["outcome"] != "applied" {
			t.Fatalf("retry %d %v", code, out)
		}
		if n := g.reached(); n != 2 {
			t.Fatalf("reconcile calls = %d, want 2", n)
		}
		controlWantSettled(t, g.row(), intake.ControlApplied, "")
	})

	t.Run("a pending reply is an error and leaves the entry pending", func(t *testing.T) {
		g := newMarkKnownRig(t)
		intake.SetControlReconcile(g.rec, intake.ControlReply{Outcome: intake.ControlPending}, nil)
		if code, _ := g.send("k1", "a1"); code == http.StatusOK {
			t.Fatal("a pending reply gave 200")
		}
		controlWantSettled(t, g.row(), intake.ControlPending, "")
	})

	t.Run("the same key at another anomaly gives 422", func(t *testing.T) {
		g := newMarkKnownRig(t)
		if code, _ := g.send("k1", "a1"); code != http.StatusOK {
			t.Fatalf("first call %d", code)
		}
		code, out := g.send("k1", "a2")
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("status %d, want 422; body %v", code, out)
		}
		if detail, _ := out["detail"].(string); strings.Contains(detail, "a1") || strings.Contains(detail, "a2") {
			t.Fatalf("detail %q names an anomaly", detail)
		}
		if n := g.reached(); n != 1 {
			t.Fatalf("reconcile calls = %d, want 1", n)
		}
	})
}

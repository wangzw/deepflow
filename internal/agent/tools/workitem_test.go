package tools

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type reportAnswer struct {
	Repeated      bool `json:"repeated"`
	StopRequested bool `json:"stop_requested"`
}

// TestReportWorkItem checks that an engineer records an event of a work item
// of its unit in one transaction and that a repeated report is a duplicate.
func TestReportWorkItem(t *testing.T) {
	w := newWorld()
	c := w.caller(agent.KindEngineer)
	r := newDBRig(t, w, c)
	body := map[string]any{"item": w.workA, "event": "completed"}

	var first, again reportAnswer
	decode(t, post(t, r.tools[IDReportWorkItem], body), &first)
	r.requireOneTransaction(t)
	decode(t, post(t, r.tools[IDReportWorkItem], body), &again)
	if first != (reportAnswer{}) || again != (reportAnswer{Repeated: true}) {
		t.Fatalf("answers %+v then %+v, want new then repeated, no stop", first, again)
	}
	want := []port.WorkItemReport{{Item: w.workA, Event: port.WorkItemCompleted, Run: c.Run}}
	if !slices.Equal(r.ledger.reports, want) {
		t.Fatalf("reports %+v, want %+v", r.ledger.reports, want)
	}
}

// TestReportWorkItemStopRequested checks that the answer says whether the
// caller's run was asked to stop.
func TestReportWorkItemStopRequested(t *testing.T) {
	w := newWorld()
	for _, stop := range []bool{false, true} {
		t.Run(map[bool]string{false: "running", true: "stop requested"}[stop], func(t *testing.T) {
			c := w.caller(agent.KindEngineer)
			r := newDBRig(t, w, c)
			if stop {
				run := r.store.runs[c.Run]
				run.StopRequestedAt = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
				r.store.runs[c.Run] = run
			}
			var out reportAnswer
			decode(t, post(t, r.tools[IDReportWorkItem], map[string]any{"item": w.workA, "event": "started"}), &out)
			if out.StopRequested != stop {
				t.Fatalf("stop_requested %t, want %t", out.StopRequested, stop)
			}
		})
	}
}

// TestReportWorkItemRejects checks that only a known work item of the
// caller's unit and a valid event are recorded.
func TestReportWorkItemRejects(t *testing.T) {
	w := newWorld()
	cases := []struct {
		name   string
		body   map[string]any
		status int
		typ    string
		detail string
	}{
		{"unit", map[string]any{"item": w.unitA, "event": "started"}, http.StatusUnprocessableEntity, problemInvalidRequest, "item"},
		{"task", map[string]any{"item": w.taskA, "event": "started"}, http.StatusUnprocessableEntity, problemInvalidRequest, "item"},
		{"work item of another unit", map[string]any{"item": w.workB, "event": "started"}, http.StatusUnprocessableEntity, problemInvalidRequest, "item"},
		{"malformed item", map[string]any{"item": "work-a", "event": "started"}, http.StatusUnprocessableEntity, problemInvalidRequest, "item"},
		{"unknown item", map[string]any{"item": ids.New[ids.ItemID](), "event": "started"}, http.StatusNotFound, problemNotFound, "unknown item"},
		{"invalid event", map[string]any{"item": w.workA, "event": "finished"}, http.StatusUnprocessableEntity, problemInvalidRequest, "event"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newDBRig(t, w, w.caller(agent.KindEngineer))
			rec := post(t, r.tools[IDReportWorkItem], tc.body)
			typ, detail := problemOf(t, rec)
			if rec.Code != tc.status || typ != tc.typ || !strings.Contains(detail, tc.detail) {
				t.Fatalf("status %d type %q detail %q, want %d %s naming %q", rec.Code, typ, detail, tc.status, tc.typ, tc.detail)
			}
			if len(r.ledger.reports) != 0 {
				t.Fatalf("reports %+v", r.ledger.reports)
			}
		})
	}
}

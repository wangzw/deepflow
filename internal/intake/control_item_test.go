package intake

import (
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestItemAndProjectControlTools(t *testing.T) {
	item := ids.New[ids.ItemID]()
	project := ids.New[ids.ProjectID]()
	cases := []struct {
		tool   string
		field  string
		value  string
		method string
		arg    any
	}{
		{controlIDHoldItem, "item", string(item), "HoldItem", item},
		{controlIDReleaseHold, "item", string(item), "ReleaseHold", item},
		{controlIDPauseProject, "project", string(project), "PauseProject", project},
		{controlIDResumeProject, "project", string(project), "ResumeProject", project},
		{controlIDHaltUnit, "unit", string(item), "HaltUnit", item},
		{controlIDAlightUnit, "unit", string(item), "AlightUnit", item},
		{controlIDReopenTask, "task", string(item), "ReopenTask", item},
	}
	for _, tc := range cases {
		t.Run(tc.tool, func(t *testing.T) {
			h := newControlHarness("")
			tl := toolByID(t, controlItemTools(h.deps), tc.tool)

			t.Run("a missing or invalid identifier gives 422 without the value", func(t *testing.T) {
				for _, v := range []string{"", "secret-not-an-id"} {
					code, out := h.call(t, tl, `{"key":"k1","`+tc.field+`":`+jsonString(t, v)+`}`)
					wantInvalid(t, code, out, tc.field)
					if detail, _ := out["detail"].(string); v != "" && strings.Contains(detail, v) {
						t.Fatalf("detail %q repeats the input", detail)
					}
				}
				code, out := h.call(t, tl, `{"key":"k1"}`)
				wantInvalid(t, code, out, tc.field)
				if n := len(h.runner.runCalls()); n != 0 {
					t.Fatalf("runner called %d times for invalid input", n)
				}
			})

			t.Run("the runner and the port receive the identifier", func(t *testing.T) {
				h.items.replies = map[string]ControlReply{tc.method: {Outcome: ControlApplied}}
				code, out := h.call(t, tl, `{"key":"k2","`+tc.field+`":"`+tc.value+`"}`)
				if code != http.StatusOK || out["outcome"] != "applied" || out["key"] != "k2" || out["entry"] != float64(7) {
					t.Fatalf("status %d output %v", code, out)
				}
				runs := h.runner.runCalls()
				if len(runs) != 1 {
					t.Fatalf("runner calls %d", len(runs))
				}
				got := runs[0]
				if got.Caller != h.caller || got.Call.Control != tc.tool || got.Call.Target != tc.value ||
					got.Call.Key != "k2" || !got.Call.Keyed {
					t.Fatalf("runner received %+v", got)
				}
				calls := h.items.itemCalls()
				wantOrigin := ControlOrigin{
					Key:          ids.IdempotencyKey(string(h.caller.Conversation) + ":k2"),
					Conversation: h.caller.Conversation,
					Words:        "the user's words",
				}
				if len(calls) != 1 || calls[0].Method != tc.method || calls[0].Origin != wantOrigin ||
					len(calls[0].Args) != 1 || calls[0].Args[0] != tc.arg {
					t.Fatalf("port received %+v", calls)
				}
			})

			t.Run("not-applied reason and pending reach the output", func(t *testing.T) {
				h.items.replies = map[string]ControlReply{tc.method: {Outcome: ControlNotApplied, Reason: "not held"}}
				code, out := h.call(t, tl, `{"key":"k3","`+tc.field+`":"`+tc.value+`"}`)
				if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "not held" {
					t.Fatalf("status %d output %v", code, out)
				}
				h.items.replies = map[string]ControlReply{tc.method: {Outcome: ControlPending}}
				code, out = h.call(t, tl, `{"key":"k4","`+tc.field+`":"`+tc.value+`"}`)
				if code != http.StatusOK || out["outcome"] != "pending" {
					t.Fatalf("status %d output %v", code, out)
				}
			})
		})
	}
}

package intake

import (
	"net/http"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestUnitControlTools(t *testing.T) {
	unit := ids.New[ids.ItemID]()
	other := ids.New[ids.ItemID]()
	another := ids.New[ids.ItemID]()

	t.Run("set priority", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlUnitTools(h.deps), controlIDSetPriority)
		h.items.replies = map[string]ControlReply{"SetPriority": {Outcome: ControlApplied}}
		for _, p := range []string{"high", "normal"} {
			code, out := h.call(t, tl, `{"key":"k","unit":"`+string(unit)+`","priority":"`+p+`"}`)
			if code != http.StatusOK || out["outcome"] != "applied" {
				t.Fatalf("priority %s: status %d output %v", p, code, out)
			}
		}
		calls := h.items.itemCalls()
		if len(calls) != 2 || calls[0].Method != "SetPriority" || calls[0].Args[0] != unit ||
			calls[0].Args[1] != "high" || calls[1].Args[1] != "normal" {
			t.Fatalf("port received %+v", calls)
		}
		if run := h.runner.runCalls()[0]; run.Call.Control != controlIDSetPriority || run.Call.Target != string(unit) || !run.Call.Keyed {
			t.Fatalf("runner received %+v", run)
		}
		for _, body := range []string{
			`{"key":"k","unit":"` + string(unit) + `","priority":"urgent-secret"}`,
			`{"key":"k","unit":"` + string(unit) + `"}`,
		} {
			code, out := h.call(t, tl, body)
			wantInvalid(t, code, out, "priority")
			if detail, _ := out["detail"].(string); strings.Contains(detail, "urgent-secret") {
				t.Fatalf("detail %q repeats the input", detail)
			}
		}
		code, out := h.call(t, tl, `{"key":"k","unit":"bad","priority":"high"}`)
		wantInvalid(t, code, out, "unit")
		if n := len(h.items.itemCalls()); n != 2 {
			t.Fatalf("port called %d times in total", n)
		}
	})

	t.Run("change dependency", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlUnitTools(h.deps), controlIDChangeDependency)
		u := `"unit":"` + string(unit) + `"`
		add := func(on, until, blocks, reason string) string {
			return `{"on":"` + on + `","until":"` + until + `","blocks":"` + blocks + `","reason":"` + reason + `"}`
		}
		bad := map[string]struct{ body, field string }{
			"nothing":        {`{"key":"k",` + u + `}`, "add"},
			"empty lists":    {`{"key":"k",` + u + `,"add":[],"remove":[]}`, "add"},
			"self":           {`{"key":"k",` + u + `,"add":[` + add(string(unit), "landed", "plan", "r") + `]}`, "add"},
			"bad on":         {`{"key":"k",` + u + `,"add":[` + add("nope-x", "landed", "plan", "r") + `]}`, "add"},
			"unknown until":  {`{"key":"k",` + u + `,"add":[` + add(string(other), "sometime-x", "plan", "r") + `]}`, "until"},
			"unknown blocks": {`{"key":"k",` + u + `,"add":[` + add(string(other), "landed", "nothing-x", "r") + `]}`, "blocks"},
			"no reason":      {`{"key":"k",` + u + `,"add":[` + add(string(other), "landed", "plan", "") + `]}`, "reason"},
			"blank reason":   {`{"key":"k",` + u + `,"add":[` + add(string(other), "landed", "plan", "  ") + `]}`, "reason"},
			"remove self":    {`{"key":"k",` + u + `,"remove":[{"on":"` + string(unit) + `","until":"landed","blocks":"plan"}]}`, "remove"},
			"remove bad":     {`{"key":"k",` + u + `,"remove":[{"on":"` + string(other) + `","until":"x-x","blocks":"plan"}]}`, "until"},
			"bad unit":       {`{"key":"k","unit":"bad-x","add":[` + add(string(other), "landed", "plan", "r") + `]}`, "unit"},
		}
		for name, c := range bad {
			code, out := h.call(t, tl, c.body)
			wantInvalid(t, code, out, c.field)
			if detail, _ := out["detail"].(string); strings.Contains(detail, "-x") {
				t.Fatalf("%s: detail %q repeats the input", name, detail)
			}
		}
		if n := len(h.items.itemCalls()); n != 0 {
			t.Fatalf("port called %d times for invalid input", n)
		}

		h.items.replies = map[string]ControlReply{"ChangeDependency": {Outcome: ControlApplied}}
		body := `{"key":"k",` + u + `,"add":[` + add(string(other), "landed", "plan", "needs it") + `,` +
			add(string(another), "completed", "board", "also") + `],"remove":[` +
			`{"on":"` + string(another) + `","until":"approved","blocks":"start"},` +
			`{"on":"` + string(other) + `","until":"started","blocks":"plan"}]}`
		code, out := h.call(t, tl, body)
		if code != http.StatusOK || out["outcome"] != "applied" {
			t.Fatalf("status %d output %v", code, out)
		}
		want := ControlDependencyChange{
			Unit: unit,
			Add: []ControlDependency{
				{On: other, Until: "landed", Blocks: "plan", Reason: "needs it"},
				{On: another, Until: "completed", Blocks: "board", Reason: "also"},
			},
			Remove: []ControlDependency{
				{On: another, Until: "approved", Blocks: "start"},
				{On: other, Until: "started", Blocks: "plan"},
			},
		}
		calls := h.items.itemCalls()
		if len(calls) != 1 || calls[0].Method != "ChangeDependency" {
			t.Fatalf("port received %+v", calls)
		}
		got := calls[0].Args[0].(ControlDependencyChange)
		if got.Unit != want.Unit || !depsEqual(got.Add, want.Add) || !depsEqual(got.Remove, want.Remove) {
			t.Fatalf("port received %+v, want %+v", got, want)
		}

		code, out = h.call(t, tl, `{"key":"k2",`+u+`,"remove":[{"on":"`+string(other)+`","until":"landed","blocks":"plan"}]}`)
		if code != http.StatusOK {
			t.Fatalf("a removal needs no reason: status %d output %v", code, out)
		}
		if run := h.runner.runCalls()[len(h.runner.runCalls())-1]; run.Call.Target != string(unit) || !run.Call.Keyed {
			t.Fatalf("runner received %+v", run)
		}
	})
}

func depsEqual(a, b []ControlDependency) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestCancelAndRetryTools(t *testing.T) {
	unit := ids.New[ids.ItemID]()

	t.Run("cancel", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlUnitTools(h.deps), controlIDCancelUnit)
		code, out := h.call(t, tl, `{"key":"k"}`)
		wantInvalid(t, code, out, "unit")
		h.items.cancelled = ControlCancelReply{ControlReply: ControlReply{Outcome: ControlNotApplied, Reason: "landing"}, Landed: true}
		code, out = h.call(t, tl, `{"key":"k","unit":"`+string(unit)+`"}`)
		if code != http.StatusOK || out["outcome"] != "not-applied" || out["reason"] != "landing" || out["landed"] != true {
			t.Fatalf("status %d output %v", code, out)
		}
		calls := h.items.itemCalls()
		if len(calls) != 1 || calls[0].Method != "CancelUnit" || calls[0].Args[0] != unit {
			t.Fatalf("port received %+v", calls)
		}
		if run := h.runner.runCalls()[0]; run.Call.Control != controlIDCancelUnit || run.Call.Target != string(unit) || !run.Call.Keyed {
			t.Fatalf("runner received %+v", run)
		}
		h.items.cancelled = ControlCancelReply{ControlReply: ControlReply{Outcome: ControlApplied}}
		code, out = h.call(t, tl, `{"key":"k2","unit":"`+string(unit)+`"}`)
		if code != http.StatusOK || out["outcome"] != "applied" || out["landed"] == true {
			t.Fatalf("status %d output %v", code, out)
		}
	})

	t.Run("retry", func(t *testing.T) {
		h := newControlHarness("")
		tl := toolByID(t, controlUnitTools(h.deps), controlIDRetry)
		session := ids.New[ids.SessionID]()
		project := ids.New[ids.ProjectID]()
		for name, body := range map[string]string{
			"none":        `{"key":"k"}`,
			"two":         `{"key":"k","action":"a1","session":"` + string(session) + `"}`,
			"three":       `{"key":"k","action":"a1","session":"` + string(session) + `","dispatch":"` + string(project) + `"}`,
			"bad session": `{"key":"k","session":"nope-x"}`,
			"bad project": `{"key":"k","dispatch":"nope-x"}`,
			"bad action":  `{"key":"k","action":"has space-x"}`,
		} {
			code, out := h.call(t, tl, body)
			if code != http.StatusUnprocessableEntity {
				t.Fatalf("%s: status %d output %v", name, code, out)
			}
			if detail, _ := out["detail"].(string); strings.Contains(detail, "-x") {
				t.Fatalf("%s: detail %q repeats the input", name, detail)
			}
		}
		if n := len(h.items.itemCalls()) + len(h.runner.runCalls()); n != 0 {
			t.Fatalf("%d calls for invalid input", n)
		}

		h.items.replies = map[string]ControlReply{"Retry": {Outcome: ControlApplied}}
		cases := []struct {
			body   string
			target string
			want   ControlRetryTarget
		}{
			{`{"key":"k1","action":"act-1"}`, "action:act-1", ControlRetryTarget{Action: "act-1"}},
			{`{"key":"k2","session":"` + string(session) + `"}`, "session:" + string(session), ControlRetryTarget{Session: session}},
			{`{"key":"k3","dispatch":"` + string(project) + `"}`, "dispatch:" + string(project), ControlRetryTarget{Dispatch: project}},
		}
		for i, c := range cases {
			code, out := h.call(t, tl, c.body)
			if code != http.StatusOK || out["outcome"] != "applied" {
				t.Fatalf("status %d output %v", code, out)
			}
			run := h.runner.runCalls()[i]
			if run.Call.Control != controlIDRetry || run.Call.Target != c.target || !run.Call.Keyed {
				t.Fatalf("runner received %+v", run)
			}
			calls := h.items.itemCalls()
			if len(calls) != i+1 || calls[i].Method != "Retry" || calls[i].Args[0] != c.want {
				t.Fatalf("port received %+v", calls)
			}
		}
	})
}

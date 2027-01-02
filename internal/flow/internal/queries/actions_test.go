package queries_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
)

// addActions records each action in one transaction, in order.
func (r rig) addActions(actions ...store.Action) {
	r.t.Helper()
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, a := range actions {
			if a.Status == "" {
				a.Status = string(core.StatusDone)
			}
			if _, _, err := r.store.AddAction(ctx, tx, a); err != nil {
				return err
			}
		}
		return nil
	})
}

func action(key string, kind core.ActionKind, project ids.ProjectID, object store.Object, n int) store.Action {
	return store.Action{
		Key: ids.IdempotencyKey(key), Kind: string(kind), Project: project, Object: object, RecordedAt: at(n),
		Advancing: kind.Props().Advancing, Status: string(core.StatusDone),
	}
}

func unitObject(n int) store.Object { return store.Object{Kind: string(flow.ObjectUnit), ID: uid(n)} }

func actionsOf(t *testing.T, q *queries.Queries, ctx context.Context, aq flow.ActionQuery) []flow.ActionRecord {
	t.Helper()
	page, err := q.Actions(ctx, nil, aq)
	if err != nil {
		t.Fatalf("Actions(%+v): %v", aq, err)
	}
	return page.Actions
}

func keysOf(records []flow.ActionRecord) []string {
	var out []string
	for _, a := range records {
		out = append(out, string(a.Key))
	}
	return out
}

// TestActions checks paging in recording order, the Open, Object and Project
// selections, and the refusals of a cursor that no page gave out and of a
// limit that is not positive.
func TestActions(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA, projectB)
	fin := at(9)
	done := action("k1", core.ActionOpenUnitIssue, projectA, unitObject(1), 1)
	done.FinishedAt = &fin
	r.addActions(
		done,
		action("k2", core.ActionStartEngineer, projectA, unitObject(1), 2),
		action("k3", core.ActionStartEngineer, projectB, unitObject(2), 3),
		action("k4", core.ActionStopRun, "", store.Object{Kind: string(flow.ObjectSession), ID: uid(7)}, 4),
		action("k5", core.ActionOpenTaskIssue, projectA, store.Object{Kind: string(flow.ObjectTask), ID: uid(3)}, 5),
	)
	all := flow.ActionQuery{Limit: 10}
	if got, want := keysOf(actionsOf(t, r.q, r.ctx, all)), []string{"k1", "k2", "k3", "k4", "k5"}; !slices.Equal(got, want) {
		t.Errorf("all actions = %v, want %v", got, want)
	}
	var paged []string
	aq := flow.ActionQuery{Limit: 2}
	for pages := 0; ; pages++ {
		page, err := r.q.Actions(r.ctx, nil, aq)
		if err != nil {
			t.Fatalf("Actions page %d: %v", pages, err)
		}
		if len(page.Actions) > 2 || pages > 3 {
			t.Fatalf("page %d holds %d actions", pages, len(page.Actions))
		}
		paged = append(paged, keysOf(page.Actions)...)
		if page.Next == "" {
			break
		}
		aq.Cursor = page.Next
	}
	if want := []string{"k1", "k2", "k3", "k4", "k5"}; !slices.Equal(paged, want) {
		t.Errorf("paged actions = %v, want %v", paged, want)
	}
	for name, c := range map[string]struct {
		q    flow.ActionQuery
		want []string
	}{
		"open":    {flow.ActionQuery{Open: true, Limit: 10}, []string{"k2", "k3", "k4", "k5"}},
		"project": {flow.ActionQuery{Project: projectA, Limit: 10}, []string{"k1", "k2", "k5"}},
		"object": {
			flow.ActionQuery{Object: &flow.ObjectRef{Kind: flow.ObjectUnit, Project: projectA, ID: uid(1)}, Limit: 10},
			[]string{"k1", "k2"},
		},
		"open project": {flow.ActionQuery{Project: projectA, Open: true, Limit: 10}, []string{"k2", "k5"}},
		"unregistered": {flow.ActionQuery{Project: ids.ProjectID(uid(99)), Limit: 10}, nil},
	} {
		if got := keysOf(actionsOf(t, r.q, r.ctx, c.q)); !slices.Equal(got, c.want) {
			t.Errorf("%s: actions = %v, want %v", name, got, c.want)
		}
	}
	first, err := r.q.Actions(r.ctx, nil, flow.ActionQuery{Limit: 1})
	if err != nil || first.Next == "" {
		t.Fatalf("first page of one: %+v, %v", first, err)
	}
	for name, bad := range map[string]flow.ActionQuery{
		"altered cursor":   {Limit: 1, Cursor: first.Next + "x"},
		"foreign cursor":   {Limit: 1, Cursor: "bm90LWEtY3Vyc29y"},
		"no limit":         {},
		"malformed object": {Limit: 1, Object: &flow.ObjectRef{Kind: "nothing"}},
		"malformed":        {Limit: 1, Project: "not-an-id"},
	} {
		if _, err := r.q.Actions(r.ctx, nil, bad); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: %v, want flow.ErrInvalidRequest", name, err)
		}
	}
}

// TestActionProperties checks the booleans of each kind against core's action
// table; without a recorded cause every kind counts its retries, and then
// CountsRetries follows the cause for kinds retried by cause.
func TestActionProperties(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	kinds := []core.ActionKind{core.ActionPrepareWorktree, core.ActionStartEngineer, core.ActionHandOver, core.ActionStopRun, core.ActionOpenTaskIssue}
	var seeded []store.Action
	for i, k := range kinds {
		project := projectA
		obj := store.Object{Kind: string(k.Props().Object), ID: uid(10 + i)}
		switch k.Props().Object {
		case core.ObjectSession:
			project = ""
		case core.ObjectProject:
			obj.ID = ""
		}
		seeded = append(seeded, action("p"+string(k), k, project, obj, i+1))
	}
	r.addActions(seeded...)
	for _, a := range actionsOf(t, r.q, r.ctx, flow.ActionQuery{Limit: 20}) {
		p := core.ActionKind(a.Kind).Props()
		got := []bool{a.Advancing, a.StartsSession, a.NeedsPlatform, a.NeedsSandbox, a.HandsToTrain, a.CountsRetries}
		want := []bool{p.Advancing, p.StartsSession, p.NeedsPlatform, p.NeedsSandbox, p.HandsToTrain, true}
		if !slices.Equal(got, want) {
			t.Errorf("%s: properties %v, want %v", a.Kind, got, want)
		}
	}
	// A kind retried by cause counts a failure unless its cause is one the
	// design does not count; a kind that always counts keeps counting.
	counts := map[string]bool{
		"": true, "other": true, "project-sandbox:p": true, "login-expired": true,
		"sandbox-capacity": false, "sandbox-backend": false, "model-server-error": false,
		"platform-token": false, "platform-unreadable": false, "platform-rate-limit": false,
		"plan-copy-mismatch": false, "credential:token-a": false,
	}
	rr := open(t)
	rr.registerProjects(projectA)
	var failed []store.Action
	n := 0
	for cause := range counts {
		n++
		a := action("c"+cause, core.ActionStartEngineer, projectA, unitObject(100+n), n)
		a.Status, a.Cause = string(core.StatusFailed), cause
		failed = append(failed, a)
	}
	always := action("always", core.ActionHandOver, projectA, unitObject(99), 50)
	always.Status, always.Cause = string(core.StatusFailed), "sandbox-backend"
	rr.addActions(append(failed, always)...)
	for _, a := range actionsOf(t, rr.q, rr.ctx, flow.ActionQuery{Limit: 50}) {
		want := a.Key == "always" || counts[a.Cause]
		if a.CountsRetries != want {
			t.Errorf("%s with cause %q: CountsRetries = %v, want %v", a.Kind, a.Cause, a.CountsRetries, want)
		}
	}
}

// TestActionStep checks that Step names the script step only while the
// execution has started, and only for a kind that runs one.
func TestActionStep(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	started := at(5)
	running := action("s1", core.ActionCheckSubmission, projectA, unitObject(1), 1)
	running.StartedAt = &started
	idle := action("s2", core.ActionPrepareWorktree, projectA, unitObject(2), 2)
	idle.Status = string(core.StatusFailed)
	session := action("s3", core.ActionStartEngineer, projectA, unitObject(3), 3)
	session.StartedAt = &started
	fin := at(6)
	ended := action("s4", core.ActionCheckSubmission, projectA, unitObject(4), 4)
	ended.FinishedAt = &fin
	r.addActions(running, idle, session, ended)
	got := map[string]string{}
	for _, a := range actionsOf(t, r.q, r.ctx, flow.ActionQuery{Limit: 10}) {
		got[string(a.Key)] = a.Step
	}
	want := map[string]string{"s1": "flow-verify-submission", "s2": "", "s3": "", "s4": ""}
	if len(got) != len(want) {
		t.Fatalf("steps %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("Step of %s = %q, want %q", k, got[k], v)
		}
	}
}

// TestActionFailureFields checks the fields of a retrying, a retry-limit, a
// done and a run-starting action, and that only LastError carries error text.
func TestActionFailureFields(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	first, done := at(2), at(8)
	retrying := action("f1", core.ActionOpenUnitIssue, projectA, unitObject(1), 1)
	retrying.Status, retrying.Tries, retrying.Failures, retrying.Counted = string(core.StatusFailed), 3, 3, 3
	retrying.FirstFailureAt, retrying.LastError, retrying.Cause = &first, "platform: class rate limit", "platform-rate-limit"
	limit := action("f2", core.ActionOpenTaskIssue, projectA, store.Object{Kind: string(flow.ObjectTask), ID: uid(2)}, 2)
	limit.Status, limit.Tries, limit.Failures, limit.Counted = string(core.StatusRetryLimit), 6, 6, 6
	limit.FirstFailureAt, limit.LastError = &first, "handler defect: panic"
	started := action("f3", core.ActionStartEngineer, projectA, unitObject(3), 3)
	started.Tries, started.FinishedAt = 1, &done
	started.Result = json.RawMessage(`{"Session":"` + uid(40) + `","Run":"` + uid(41) + `"}`)
	plain := action("f4", core.ActionCheckSubmission, projectA, unitObject(4), 4)
	plain.Result = json.RawMessage(`{"Run":"` + uid(42) + `"}`)
	plain.Purpose = "submission 2"
	r.addActions(retrying, limit, started, plain)
	got := map[string]flow.ActionRecord{}
	for _, a := range actionsOf(t, r.q, r.ctx, flow.ActionQuery{Limit: 10}) {
		got[string(a.Key)] = a
	}
	f1, f2, f3, f4 := got["f1"], got["f2"], got["f3"], got["f4"]
	if !f1.Retrying || f1.AtRetryLimit || f1.Attempts != 3 || f1.FirstFailureAt == nil || !f1.FirstFailureAt.Equal(first) ||
		f1.LastError != retrying.LastError || f1.Cause != "platform-rate-limit" || f1.DoneAt != nil || f1.CountsRetries {
		t.Errorf("retrying action = %+v", f1)
	}
	if f2.Retrying || !f2.AtRetryLimit || f2.Attempts != 6 || f2.LastError != "handler defect: panic" || f2.DoneAt != nil {
		t.Errorf("retry-limit action = %+v", f2)
	}
	if f3.Retrying || f3.AtRetryLimit || f3.DoneAt == nil || !f3.DoneAt.Equal(done) || f3.Run != ids.RunID(uid(41)) || f3.LastError != "" {
		t.Errorf("done start = %+v", f3)
	}
	if f4.Run != "" || f4.For != "submission 2" || f4.Object.Kind != flow.ObjectUnit || f4.Object.ID != uid(4) ||
		f4.Object.Project != projectA || f4.Project != projectA || !f4.RecordedAt.Equal(at(4)) {
		t.Errorf("done check = %+v, want no run for a kind that starts none", f4)
	}
	for _, a := range got {
		if a.Step != "" || a.Key == "" || a.Kind == "" {
			t.Errorf("action %+v: a step outside a running execution or a missing identity", a)
		}
	}
}

// TestStateReadsFailure checks that failures of the store come back with
// their class only, and that a call without a tenant fails.
func TestStateReadsFailure(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	r.addActions(action("k1", core.ActionStopRun, "", store.Object{Kind: string(flow.ObjectSession), ID: uid(7)}, 1))
	const marker = "driver: secret-host-marker unreachable"
	boom := errors.New(marker)
	calls := map[string]func(q *queries.Queries) error{
		"Actions": func(q *queries.Queries) error {
			_, err := q.Actions(r.ctx, nil, flow.ActionQuery{Limit: 1})
			return err
		},
		"Stalls": func(q *queries.Queries) error {
			_, err := q.Stalls(r.ctx, nil, flow.StallQuery{ServiceLevel: true})
			return err
		},
		"Positions":       func(q *queries.Queries) error { _, err := q.Positions(r.ctx, nil); return err },
		"AssistantPolicy": func(q *queries.Queries) error { _, err := q.AssistantPolicy(r.ctx, nil, projectA); return err },
	}
	store2 := map[string]string{"Actions": "Actions", "Stalls": "Stalls", "Positions": "Positions", "AssistantPolicy": "Policies"}
	for name, call := range calls {
		failing := storefake.NewFailing(r.store)
		failing.Fail(store2[name], boom, 0)
		c := r.config()
		c.Store = failing
		q, err := queries.New(c)
		if err != nil {
			t.Fatalf("queries.New: %v", err)
		}
		if err := call(q); !errors.Is(err, boom) || containsText(err, marker) {
			t.Errorf("%s with the store failing: %v, want the cause wrapped and its text not in the message", name, err)
		}
		if err := call(r.q); err != nil && !errors.Is(err, flow.ErrUnknownProject) {
			t.Errorf("%s without a failure: %v", name, err)
		}
	}
	if _, err := r.q.Actions(t.Context(), nil, flow.ActionQuery{Limit: 1}); err == nil {
		t.Error("Actions without a tenant succeeded")
	}
}

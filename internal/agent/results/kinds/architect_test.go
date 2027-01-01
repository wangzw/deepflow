package kinds

import (
	"errors"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const architectBase = `{"kind":"architect.result","conclusion":{"matter":"m1","outcome":"breakdown"}}`

func inConclusion(e edit) edit { return in("conclusion", e) }

// first applies e, when it is not nil, to the first element of the list
// member.
func first(member string, e edit) edit {
	return func(d map[string]any) {
		if e != nil {
			e(d[member].([]any)[0].(map[string]any))
		}
	}
}

func newUnitDoc() map[string]any {
	return obj("ref", "u1", "title", "t", "theme", true)
}

func planDoc() map[string]any {
	return obj("unit_ref", "u1", "path", "p.md", "worktree", true, "code", false)
}

// TestArchitectResult checks the members, rules and duplicate rules of the
// architect kinds, the cases left to flow, and that the full sample sets every
// member.
func TestArchitectResult(t *testing.T) {
	t.Run("registration", func(t *testing.T) {
		var got []Name
		for _, s := range All() {
			if strings.HasPrefix(string(s.Name), "architect.") {
				got = append(got, s.Name)
				if r := s.New().ResultKind(); r != s.Name {
					t.Errorf("New of %s reports kind %s", s.Name, r)
				}
			}
		}
		if want := []Name{KindArchitectReplyOnly, KindArchitectResult}; !slices.Equal(got, want) {
			t.Errorf("registered architect kinds = %v, want %v", got, want)
		}
		if spec, _ := Lookup(KindArchitectResult); spec.RepliesRequired {
			t.Error("architect.result requires replies")
		}
		if spec, _ := Lookup(KindArchitectReplyOnly); !spec.RepliesRequired {
			t.Error("architect.reply_only does not require replies")
		}
	})

	t.Run("enum values", func(t *testing.T) {
		checkValues[Disposition](t, "plan", "reject")
		checkValues[TrainAnswerKind](t, "retry", "waive", "wait", "rebuild", "landed", "author", "cancel")
		checkValues[VerificationResult](t, "passed", "failed")
	})

	t.Run("architect.result schema", func(t *testing.T) {
		spec, _ := Lookup(KindArchitectResult)
		withUnit := func(e edit) edit { return edits(set("add_units", list(newUnitDoc())), first("add_units", e)) }
		withPlan := func(e edit) edit { return edits(set("plans", list(planDoc())), first("plans", e)) }
		withWorkItem := func(e edit) edit {
			return withUnit(edits(set("work_items", list(obj("number", "1", "title", "w"))), first("work_items", e)))
		}
		dispose := inConclusion(set("outcome", "dispose_issues"))
		issue := func(kv ...any) edit { return inConclusion(set("issues", list(obj(kv...)))) }
		checkSchemaCases(t, spec.Schema, architectBase, []schemaCase{
			cases("base document", true, nil),
			cases("replies accepted", true, set("replies", list(obj("to", "q", "text", "a")))),
			cases("missing conclusion", false, del("conclusion")),
			cases("null conclusion", false, set("conclusion", nil)),
			cases("wrong kind", false, set("kind", "architect.reply_only")),
			cases("missing kind", false, del("kind")),
			cases("unknown member", false, set("extra", 1)),
			cases("user_decisions rejected", false, set("user_decisions", list(obj("question", "q", "choice", "c")))),

			cases("conclusion without matter", false, inConclusion(del("matter"))),
			cases("conclusion with empty matter", false, inConclusion(set("matter", ""))),
			cases("conclusion without outcome", false, inConclusion(del("outcome"))),
			cases("outcome outside the set", false, inConclusion(set("outcome", "approve"))),
			cases("conclusion unknown member", false, inConclusion(set("note", "n"))),
			cases("dispose_issues without issues", false, dispose),
			cases("dispose_issues with empty issues", false, edits(dispose, inConclusion(set("issues", []any{})))),
			cases("dispose_issues with issues", true, edits(dispose, issue("issue", "I1", "disposition", "reject"))),
			cases("disposition outside the set", false, edits(dispose, issue("issue", "I1", "disposition", "keep"))),
			cases("disposition without issue", false, edits(dispose, issue("disposition", "plan"))),
			cases("issue without disposition", false, edits(dispose, issue("issue", "I1"))),
			cases("issues with another outcome", true, issue("issue", "I1", "disposition", "plan")),
			cases("not_caused_here without reason", false, inConclusion(set("outcome", "not_caused_here"))),
			cases("not_caused_here with empty reason", false, inConclusion(edits(set("outcome", "not_caused_here"), set("reason", "")))),
			cases("not_caused_here with reason", true, inConclusion(edits(set("outcome", "not_caused_here"), set("reason", "r")))),
			cases("reason with another outcome", true, inConclusion(set("reason", "r"))),

			cases("waive without reason", true, set("train_answer", obj("report", 3, "answer", "waive"))),
			cases("report without basis", true, set("reports", list(obj("project", testUUID, "content", "c")))),
			cases("interface list without affected units", true, set("interface_list", obj("path", "i.md"))),

			cases("train answer report zero", false, set("train_answer", obj("report", 0, "answer", "retry"))),
			cases("train answer report as text", false, set("train_answer", obj("report", "3", "answer", "retry"))),
			cases("train answer outside the set", false, set("train_answer", obj("report", 3, "answer", "skip"))),
			cases("train answer without answer", false, set("train_answer", obj("report", 3))),
			cases("report without project", false, set("reports", list(obj("content", "c")))),
			cases("report project not a UUID", false, set("reports", list(obj("project", "p", "content", "c")))),
			cases("report without content", false, set("reports", list(obj("project", testUUID)))),
			cases("report basis ref malformed", false, set("reports", list(obj("project", testUUID, "content", "c", "basis_refs", list("-d"))))),
			cases("interface list without path", false, set("interface_list", obj("affected", list(testUUID)))),
			cases("verification outside the set", false, set("verification", obj("result", "partial", "text", "t"))),
			cases("verification without text", false, set("verification", obj("result", "failed"))),
			cases("no_more_units as text", false, set("no_more_units", "true")),

			cases("new unit", true, withUnit(nil)),
			cases("new unit without ref", false, withUnit(del("ref"))),
			cases("new unit ref malformed", false, withUnit(set("ref", "-u"))),
			cases("new unit without title", false, withUnit(del("title"))),
			cases("new unit without theme", false, withUnit(del("theme"))),
			cases("new unit not in the theme", true, withUnit(set("theme", false))),
			cases("new unit priority outside the set", false, withUnit(set("priority", "low"))),
			cases("new unit fix as text", false, withUnit(set("fix", "yes"))),
			cases("new unit introduced by nothing", false, withUnit(set("introduced_by", obj()))),
			cases("work item without number", false, withWorkItem(del("number"))),
			cases("work item with empty number", false, withWorkItem(set("number", ""))),
			cases("work item number as integer", false, withWorkItem(set("number", 1))),
			cases("work item without title", false, withWorkItem(del("title"))),
			cases("work item unknown member", false, withWorkItem(set("owner", "e"))),

			cases("modify without item", false, set("modify", list(obj("title", "t")))),
			cases("modify theme false", true, set("modify", list(obj("item", testUUID, "theme", false)))),
			cases("modify removal without reason", false, set("modify", list(obj("item", testUUID,
				"remove_dependencies", list(obj("on", testUUID2, "until", "landed", "blocks", "start")))))),
			cases("cancel without reason", false, set("cancel", list(obj("item", testUUID)))),
			cases("cancel without item", false, set("cancel", list(obj("reason", "r")))),

			cases("plan with unit_ref", true, withPlan(nil)),
			cases("plan with unit", true, withPlan(edits(del("unit_ref"), set("unit", testUUID)))),
			cases("plan with unit and unit_ref", false, withPlan(set("unit", testUUID))),
			cases("plan without unit", false, withPlan(del("unit_ref"))),
			cases("plan without path", false, withPlan(del("path"))),
			cases("plan with absolute path", false, withPlan(set("path", "/p.md"))),
			cases("plan without worktree", false, withPlan(del("worktree"))),
			cases("plan without code", false, withPlan(del("code"))),
			cases("plan with credentials", true, withPlan(set("credentials", list("registry")))),

			cases("withdraw plan not a UUID", false, set("withdraw_plans", list("u"))),
			cases("keep plan not a UUID", false, set("keep_plans", list("u"))),
			cases("new task without interfaces", false, set("add_tasks", list(obj("title", "t", "scope", "s", "done_criteria", "d")))),
			cases("new task with empty scope", false, set("add_tasks", list(obj("title", "t", "scope", "", "done_criteria", "d", "interfaces", "i")))),
			cases("task update empty", true, set("task", obj())),
			cases("task update unknown member", false, set("task", obj("title", "t"))),
			cases("halt without reason", true, set("halt", list(obj("unit", testUUID)))),
			cases("halt without unit", false, set("halt", list(obj("reason", "r")))),
			cases("unboard without unit", false, set("unboard", list(obj()))),
			cases("pending item", true, pendingList()),
			cases("decision without revert", false, set("decisions", list(obj("question", "q", "options", list("a"), "choice", "a", "rationale", "r")))),
		})
	})

	t.Run("architect.reply_only schema", func(t *testing.T) {
		spec, _ := Lookup(KindArchitectReplyOnly)
		base := `{"kind":"architect.reply_only","replies":[{"to":"q","text":"a"}]}`
		checkSchemaCases(t, spec.Schema, base, []schemaCase{
			cases("base document", true, nil),
			cases("missing replies", false, del("replies")),
			cases("empty replies", false, set("replies", []any{})),
			cases("conclusion rejected", false, set("conclusion", obj("matter", "m", "outcome", "reply"))),
			cases("pending rejected", false, pendingList()),
			cases("wrong kind", false, set("kind", "architect.result")),
		})
		if _, err := Decode([]byte(base)); err != nil {
			t.Errorf("Decode: %v", err)
		}
	})

	t.Run("samples set every member", func(t *testing.T) {
		present, members := map[string]bool{}, map[string]bool{}
		for _, name := range []string{"architect.result.full.json", "architect.result.breakdown.json"} {
			data, err := os.ReadFile("kindstest/testdata/" + name)
			if err != nil {
				t.Fatal(err)
			}
			res, err := Decode(data)
			if err != nil {
				t.Fatalf("Decode %s: %v", name, err)
			}
			setMembers(reflect.ValueOf(res), present)
		}
		allMembers(reflect.TypeFor[ArchitectResult](), members)
		for _, m := range slices.Sorted(maps.Keys(members)) {
			if !present[m] {
				t.Errorf("member %s is not set", m)
			}
		}
	})

	t.Run("duplicate refs", func(t *testing.T) {
		unit := `{"ref":"u1","title":"t","theme":true,"work_items":[{"number":"1","title":"w","ref":"w1"}]}`
		task := `{"ref":"%s","title":"t","scope":"s","done_criteria":"d","interfaces":"i"}`
		decision := `{"ref":"%s","question":"q","options":["a"],"choice":"a","rationale":"r","revert":"v"}`
		change := `{"item":"` + testUUID + `","add_work_items":[{"number":"2","title":"w","ref":"%s"}]}`
		doc := func(taskRef, decisionRef, changeRef string) string {
			return `{"kind":"architect.result","conclusion":{"matter":"m","outcome":"breakdown"},` +
				`"decisions":[` + strings.Replace(decision, "%s", decisionRef, 1) + `],` +
				`"add_units":[` + unit + `],` +
				`"modify":[` + strings.Replace(change, "%s", changeRef, 1) + `],` +
				`"add_tasks":[` + strings.Replace(task, "%s", taskRef, 1) + `]}`
		}
		for _, c := range []struct {
			name, doc, pointer string
		}{
			{"task repeats a unit", doc("u1", "d1", "w2"), "/add_tasks/0/ref"},
			{"work item repeats a decision", doc("t1", "w1", "w2"), "/add_units/0/work_items/0/ref"},
			{"added work item repeats a unit", doc("t1", "d1", "u1"), "/modify/0/add_work_items/0/ref"},
			{"decision repeats a task", doc("d1", "d1", "w2"), "/add_tasks/0/ref"},
		} {
			_, err := Decode([]byte(c.doc))
			if !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), c.pointer) {
				t.Errorf("%s: err = %v, want ErrMalformed naming %s", c.name, err, c.pointer)
			}
		}
		if _, err := Decode([]byte(doc("t1", "d1", "w2"))); err != nil {
			t.Errorf("distinct refs rejected: %v", err)
		}
	})

	t.Run("duplicate work item numbers", func(t *testing.T) {
		unit := func(ref, n1, n2 string) string {
			return `{"ref":"` + ref + `","title":"t","theme":true,"work_items":[` +
				`{"number":"` + n1 + `","title":"a"},{"number":"` + n2 + `","title":"b"}]}`
		}
		change := func(item, n string) string {
			return `{"item":"` + item + `","add_work_items":[{"number":"` + n + `","title":"c"}]}`
		}
		doc := func(units, changes string) string {
			return `{"kind":"architect.result","conclusion":{"matter":"m","outcome":"breakdown"},` +
				`"add_units":[` + units + `],"modify":[` + changes + `]}`
		}
		for _, c := range []struct {
			name, doc, pointer string
		}{
			{"within a new unit", doc(unit("u1", "1", "1"), change(testUUID, "1")), "/add_units/0/work_items/1/number"},
			{"across changes of one item", doc(unit("u1", "1", "2"), change(testUUID, "3")+","+change(testUUID, "3")), "/modify/1/add_work_items/0/number"},
		} {
			_, err := Decode([]byte(c.doc))
			if !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), c.pointer) {
				t.Errorf("%s: err = %v, want ErrMalformed naming %s", c.name, err, c.pointer)
			}
		}
		distinct := doc(unit("u1", "1", "2")+","+unit("u2", "1", "2"), change(testUUID, "1")+","+change(testUUID2, "1"))
		if _, err := Decode([]byte(distinct)); err != nil {
			t.Errorf("the same numbers in different units rejected: %v", err)
		}
	})
}

// TestArchitectOutcomes checks that Outcomes returns exactly the outcome
// identifiers, sorted, and that the schema of Outcome accepts the same set.
func TestArchitectOutcomes(t *testing.T) {
	want := []string{
		"fix_units", "not_caused_here", "no_fix", "mark_urgent", "drop_dependency",
		"merge_into_fix", "reply", "decide", "answer_train", "remedy",
		"change_plan", "cancel", "resplit", "restart", "add_units",
		"not_needed", "dispose_issues", "keep_plan", "withdraw_plan", "other_changed",
		"wait_for", "report", "finish", "stop", "abandon",
		"breakdown", "no_units", "verify", "continue", "waiting",
	}
	checkValues[Outcome](t, want...)
	got := Outcomes()
	var names []string
	for _, o := range got {
		names = append(names, string(o))
	}
	if sorted := slices.Sorted(slices.Values(want)); !slices.Equal(names, sorted) {
		t.Errorf("Outcomes() = %v, want %v", names, sorted)
	}
	got[0] = "changed"
	if Outcomes()[0] == "changed" {
		t.Error("Outcomes returns a shared slice")
	}
}

// setMembers records, as "<Go type>.<member>", every member that holds a
// non-zero value somewhere in v.
func setMembers(v reflect.Value, present map[string]bool) {
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Struct:
		for _, f := range jsonFields(v.Type()) {
			fv := v.FieldByIndex(f.index)
			if !fv.IsZero() {
				present[v.Type().Name()+"."+f.name] = true
				setMembers(fv, present)
			}
		}
	case reflect.Slice:
		for i := range v.Len() {
			setMembers(v.Index(i), present)
		}
	}
}

// allMembers records, as "<Go type>.<member>", every member that a value of
// type t can hold.
func allMembers(t reflect.Type, members map[string]bool) {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return
	}
	for _, f := range jsonFields(t) {
		members[t.Name()+"."+f.name] = true
		allMembers(f.typ, members)
	}
}

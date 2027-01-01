package kinds

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
)

const (
	testUUID2 = "1192f3a4-5b6c-7d8e-9f01-23456789abcd"
)

// schemaProperties returns the member names and required members of the
// derived schema of a struct type.
func schemaProperties(t *testing.T, schema json.RawMessage) (names, required []string, props map[string]map[string]any) {
	t.Helper()
	var s struct {
		Properties map[string]map[string]any `json:"properties"`
		Required   []string                  `json:"required"`
	}
	if err := json.Unmarshal(schema, &s); err != nil {
		t.Fatal(err)
	}
	for n := range s.Properties {
		names = append(names, n)
	}
	slices.Sort(names)
	slices.Sort(s.Required)
	return names, s.Required, s.Properties
}

func checkMembers[T any](t *testing.T, members, required []string) {
	t.Helper()
	names, req, _ := schemaProperties(t, typeSchema[T](t))
	if want := slices.Sorted(slices.Values(members)); !slices.Equal(names, want) {
		t.Errorf("members = %v, want %v", names, want)
	}
	if want := slices.Sorted(slices.Values(required)); !slices.Equal(req, want) {
		t.Errorf("required = %v, want %v", req, want)
	}
}

func checkValues[T interface{ Values() []string }](t *testing.T, want ...string) {
	t.Helper()
	var v T
	if got := v.Values(); !slices.Equal(got, want) {
		t.Errorf("%v values = %v, want %v", reflect.TypeFor[T](), got, want)
	}
	s := typeSchema[T](t)
	var parsed struct {
		Enum []string `json:"enum"`
	}
	if err := json.Unmarshal(s, &parsed); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(parsed.Enum, want) {
		t.Errorf("%v enum = %v, want %v", reflect.TypeFor[T](), parsed.Enum, want)
	}
}

func cases(name string, valid bool, e edit) schemaCase {
	if e == nil {
		e = func(map[string]any) {}
	}
	return schemaCase{name, e, valid}
}

func TestDependencyFieldShape(t *testing.T) {
	checkValues[Until](t, "started", "submitted", "approved", "boarded", "landed", "completed")
	checkValues[Blocks](t, "plan", "start", "board")

	checkMembers[Dependency](t, []string{"on", "on_ref", "until", "blocks", "reason"}, []string{"until", "blocks", "reason"})
	checkMembers[DependencyRemoval](t, []string{"on", "until", "blocks", "reason"}, []string{"on", "until", "blocks", "reason"})
	checkMembers[WaitCancel](t, []string{"on", "reason"}, []string{"on", "reason"})

	dep := `{"on":"` + testUUID + `","until":"approved","blocks":"start","reason":"needs the code"}`
	checkSchemaCases(t, typeSchema[Dependency](t), dep, []schemaCase{
		cases("on only", true, nil),
		cases("on_ref only", true, edits(del("on"), set("on_ref", "unit-1"))),
		cases("both on and on_ref", false, set("on_ref", "unit-1")),
		cases("neither on nor on_ref", false, del("on")),
		cases("empty on_ref", false, edits(del("on"), set("on_ref", ""))),
		cases("bad on_ref form", false, edits(del("on"), set("on_ref", "-x"))),
		cases("on not a UUID", false, set("on", "unit-1")),
		cases("missing until", false, del("until")),
		cases("missing blocks", false, del("blocks")),
		cases("missing reason", false, del("reason")),
		cases("empty reason", false, set("reason", "")),
		cases("until outside the set", false, set("until", "done")),
		cases("blocks outside the set", false, set("blocks", "finish")),
		cases("unknown member", false, set("extra", 1)),
	})

	removal := `{"on":"` + testUUID + `","until":"landed","blocks":"board","reason":"obsolete"}`
	checkSchemaCases(t, typeSchema[DependencyRemoval](t), removal, []schemaCase{
		cases("complete", true, nil),
		cases("missing on", false, del("on")),
		cases("missing until", false, del("until")),
		cases("missing blocks", false, del("blocks")),
		cases("missing reason", false, del("reason")),
		cases("on_ref is not a member", false, set("on_ref", "unit-1")),
	})

	cancel := `{"on":"` + testUUID + `","reason":"the target was cancelled"}`
	checkSchemaCases(t, typeSchema[WaitCancel](t), cancel, []schemaCase{
		cases("complete", true, nil),
		cases("missing on", false, del("on")),
		cases("missing reason", false, del("reason")),
		cases("empty reason", false, set("reason", "")),
		cases("until is not a member", false, set("until", "landed")),
	})
}

func TestDecisionFieldShape(t *testing.T) {
	checkMembers[Decision](t,
		[]string{"ref", "item", "item_ref", "question", "options", "choice", "rationale", "revert", "basis", "rejected_issues"},
		[]string{"question", "options", "choice", "rationale", "revert"})
	checkMembers[Basis](t, []string{"grant", "pending"}, nil)

	decision := `{"question":"which way","options":["a","b"],"choice":"a","rationale":"simpler","revert":"cannot be undone"}`
	checkSchemaCases(t, typeSchema[Decision](t), decision, []schemaCase{
		cases("project decision", true, nil),
		cases("with item", true, set("item", testUUID)),
		cases("with item_ref", true, set("item_ref", "unit-1")),
		cases("with item and item_ref", false, edits(set("item", testUUID), set("item_ref", "unit-1"))),
		cases("with ref", true, set("ref", "d1")),
		cases("with rejected issues", true, set("rejected_issues", list("i1", "i2"))),
		cases("empty rejected issues is not null", true, set("rejected_issues", []any{})),
		cases("null rejected issues", false, set("rejected_issues", nil)),
		cases("basis grant", true, set("basis", obj("grant", "grant-7"))),
		cases("basis pending", true, set("basis", obj("pending", testUUID))),
		cases("basis both", false, set("basis", obj("grant", "grant-7", "pending", testUUID))),
		cases("basis neither", false, set("basis", obj())),
		cases("basis empty grant", false, set("basis", obj("grant", ""))),
		cases("basis pending not a UUID", false, set("basis", obj("pending", "p1"))),
		cases("basis unknown member", false, set("basis", obj("grant", "g", "extra", 1))),
		cases("missing question", false, del("question")),
		cases("missing options", false, del("options")),
		cases("empty options", false, set("options", []any{})),
		cases("null options", false, set("options", nil)),
		cases("missing choice", false, del("choice")),
		cases("missing rationale", false, del("rationale")),
		cases("empty rationale", false, set("rationale", "")),
		cases("missing revert", false, del("revert")),
		cases("unknown member", false, set("extra", 1)),
	})
}

func TestPendingItemFieldShape(t *testing.T) {
	checkValues[PendingKind](t, "decision", "blocker")
	checkValues[PendingStops](t, "action", "item")
	checkValues[Priority](t, "high", "normal")
	checkMembers[PendingItem](t,
		[]string{"item", "kind", "stops", "question", "background", "options", "recommendation"},
		[]string{"kind", "stops", "question", "background", "options"})

	item := `{"kind":"decision","stops":"action","question":"may we push","background":"the branch is shared","options":["yes","no"]}`
	checkSchemaCases(t, typeSchema[PendingItem](t), item, []schemaCase{
		cases("without object", true, nil),
		cases("with item", true, set("item", testUUID)),
		cases("item not a UUID", false, set("item", "unit-1")),
		cases("blocker", true, set("kind", "blocker")),
		cases("stops item", true, set("stops", "item")),
		cases("with recommendation", true, set("recommendation", "yes")),
		cases("kind outside the set", false, set("kind", "question")),
		cases("stops outside the set", false, set("stops", "unit")),
		cases("missing kind", false, del("kind")),
		cases("missing stops", false, del("stops")),
		cases("missing question", false, del("question")),
		cases("missing background", false, del("background")),
		cases("empty background", false, set("background", "")),
		cases("missing options", false, del("options")),
		cases("empty options", false, set("options", []any{})),
		cases("null options", false, set("options", nil)),
		cases("unknown member", false, set("extra", 1)),
	})
}

func TestIntroducedByFieldShape(t *testing.T) {
	checkMembers[IntroducedBy](t, []string{"units", "unknown"}, nil)

	intro := `{"units":["` + testUUID + `","` + testUUID2 + `"]}`
	checkSchemaCases(t, typeSchema[IntroducedBy](t), intro, []schemaCase{
		cases("units", true, nil),
		cases("one unit", true, set("units", list(testUUID))),
		cases("unknown only", true, edits(del("units"), set("unknown", "history was squashed"))),
		cases("units and unknown", false, set("unknown", "x")),
		cases("neither", false, del("units")),
		cases("empty units", false, set("units", []any{})),
		cases("null units", false, set("units", nil)),
		cases("unit not a UUID", false, set("units", list("u1"))),
		cases("empty unknown", false, edits(del("units"), set("unknown", ""))),
		cases("unknown member", false, set("extra", 1)),
	})
}

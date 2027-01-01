package kinds

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

const (
	judgeSubmission = "3f786850-e387-4550-8b36-ed7e6dc881de"
	judgeUnitA      = "0b6a4d7e-1c2f-4e8a-9a55-2f1d3c4b5a60"
	judgeUnitB      = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
	judgeIssue      = `{"id":"I1","owner":"plan","text":"t"}`
)

func unitDoc(conclusion, rest string) string {
	return `{"kind":"dispatcher.plan_check","units":[{"unit":"` + judgeUnitA + `","version":1,"conclusion":"` + conclusion + `"` + rest + `}]}`
}

func inUnit(e edit) edit {
	return func(d map[string]any) { e(d["units"].([]any)[0].(map[string]any)) }
}

func TestJudgeKinds(t *testing.T) {
	type kindCase struct {
		name     Name
		doc      string
		required []string
		extra    []schemaCase
	}
	noIssues := set("issues", []any{})
	badIssue := func(e edit) edit {
		return func(d map[string]any) { e(d["issues"].([]any)[0].(map[string]any)) }
	}
	issueCases := []schemaCase{
		cases("issues empty", false, noIssues),
		cases("issue without id", false, badIssue(del("id"))),
		cases("issue without text", false, badIssue(del("text"))),
		cases("issue without owner", false, badIssue(del("owner"))),
		cases("issue owner outside the set", false, badIssue(set("owner", "reviewer"))),
		cases("issue owner other_units", true, badIssue(set("owner", "other_units"))),
		cases("issue empty id", false, badIssue(set("id", ""))),
		cases("issue unknown member", false, badIssue(set("line", 1))),
	}
	submissionCases := []schemaCase{
		cases("submission not a UUID", false, set("submission", "s1")),
	}
	fixCases := []schemaCase{
		cases("report zero", false, set("report", 0)),
		cases("report as text", false, set("report", "3")),
		cases("report fractional", false, set("report", 1.5)),
	}
	covered := []kindCase{
		{name: KindReviewerApprove, doc: `{"kind":"reviewer.approve","submission":"` + judgeSubmission + `"}`, required: []string{"submission"}, extra: submissionCases},
		{
			name:     KindReviewerReturn,
			doc:      `{"kind":"reviewer.return","submission":"` + judgeSubmission + `","issues":[` + judgeIssue + `]}`,
			required: []string{"submission", "issues"},
			extra:    append(slices.Clone(issueCases), submissionCases...),
		},
		{name: KindReviewerRereviewPass, doc: `{"kind":"reviewer.rereview_pass","submission":"` + judgeSubmission + `"}`, required: []string{"submission"}, extra: submissionCases},
		{
			name:     KindReviewerRereviewReturn,
			doc:      `{"kind":"reviewer.rereview_return","submission":"` + judgeSubmission + `","issues":[` + judgeIssue + `]}`,
			required: []string{"submission", "issues"},
			extra:    issueCases,
		},
		{name: KindReviewerFixPass, doc: `{"kind":"reviewer.fix_pass","report":3,"reason":"r"}`, required: []string{"report", "reason"}, extra: fixCases},
		{name: KindReviewerFixFail, doc: `{"kind":"reviewer.fix_fail","report":3,"reason":"r"}`, required: []string{"report", "reason"}, extra: fixCases},
		{
			name:     KindDispatcherPlanCheck,
			doc:      unitDoc("start", ""),
			required: []string{"units"},
			extra: []schemaCase{
				cases("units empty", false, set("units", []any{})),
				cases("unit without version", false, inUnit(del("version"))),
				cases("version zero", false, inUnit(set("version", 0))),
				cases("version as text", false, inUnit(set("version", "1"))),
				cases("unit without unit", false, inUnit(del("unit"))),
				cases("unit not a UUID", false, inUnit(set("unit", "u1"))),
				cases("unit without conclusion", false, inUnit(del("conclusion"))),
				cases("conclusion outside the set", false, inUnit(set("conclusion", "stop"))),
				cases("unit unknown member", false, inUnit(set("note", "x"))),
				cases("start with no other member", true, nil),
			},
		},
		{
			name:     KindDispatcherRootCause,
			doc:      `{"kind":"dispatcher.root_cause","cause":"outside","explanation":"e"}`,
			required: []string{"cause", "explanation"},
			extra: []schemaCase{
				cases("cause outside the set", false, set("cause", "network")),
				cases("unit cause without unit", false, set("cause", "unit")),
				cases("unit cause with unit", true, edits(set("cause", "unit"), set("unit", judgeUnitA))),
				cases("unit cause with unit not a UUID", false, edits(set("cause", "unit"), set("unit", "u"))),
				cases("insufficient cause without missing", false, set("cause", "insufficient")),
				cases("insufficient cause with missing", true, edits(set("cause", "insufficient"), set("missing", list("log")))),
				cases("insufficient cause with empty missing", false, edits(set("cause", "insufficient"), set("missing", []any{}))),
				cases("outside cause with empty missing", false, set("missing", []any{})),
				cases("outside cause with unit", true, set("unit", judgeUnitA)),
			},
		},
		{
			name:     KindTriagerAccept,
			doc:      `{"kind":"triager.accept","scope":"s","done_criteria":"d","target_branch":"main","grant":"g"}`,
			required: []string{"scope", "done_criteria", "target_branch", "grant"},
			extra:    []schemaCase{cases("empty grant", false, set("grant", ""))},
		},
		{
			name:     KindTriagerRecommend,
			doc:      `{"kind":"triager.recommend","scope":"s","done_criteria":"d","target_branch":"main"}`,
			required: []string{"scope", "done_criteria", "target_branch"},
			extra:    []schemaCase{cases("grant rejected", false, set("grant", "g"))},
		},
		{
			name:     KindTriagerExisting,
			doc:      `{"kind":"triager.existing","item":"` + judgeUnitA + `"}`,
			required: []string{"item"},
			extra:    []schemaCase{cases("item not a UUID", false, set("item", "i1"))},
		},
		{name: KindTriagerDecline, doc: `{"kind":"triager.decline","reason":"r"}`, required: []string{"reason"}},
		{
			name:     KindTriagerInsufficient,
			doc:      `{"kind":"triager.insufficient","missing":["m"]}`,
			required: []string{"missing"},
			extra:    []schemaCase{cases("missing empty", false, set("missing", []any{}))},
		},
	}

	for _, k := range covered {
		t.Run(string(k.name), func(t *testing.T) {
			spec, ok := Lookup(k.name)
			if !ok {
				t.Fatal("kind is not registered")
			}
			if spec.RepliesRequired {
				t.Error("RepliesRequired is set")
			}
			if got := spec.New().ResultKind(); got != k.name {
				t.Errorf("New reports kind %s", got)
			}
			c := []schemaCase{
				cases("base document", true, nil),
				cases("replies accepted", true, set("replies", list(obj("to", "q", "text", "a")))),
				cases("pending rejected", false, pendingList()),
			}
			for _, m := range k.required {
				c = append(c,
					cases("missing "+m, false, del(m)),
					cases("null "+m, false, set(m, nil)),
				)
			}
			c = append(c,
				cases("wrong kind", false, set("kind", "other.kind")),
				cases("missing kind", false, del("kind")),
				cases("unknown member", false, set("extra", 1)),
			)
			checkSchemaCases(t, spec.Schema, k.doc, append(c, k.extra...))
			if _, err := Decode([]byte(k.doc)); err != nil {
				t.Errorf("Decode of the base document: %v", err)
			}
		})
	}

	t.Run("kinds of the judges", func(t *testing.T) {
		var got, want []string
		for _, s := range All() {
			for _, p := range []string{"reviewer.", "dispatcher.", "triager."} {
				if strings.HasPrefix(string(s.Name), p) {
					got = append(got, string(s.Name))
				}
			}
		}
		for _, k := range covered {
			want = append(want, string(k.name))
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("registered kinds = %v, want %v", got, want)
		}
	})

	t.Run("plan check required-when rules", func(t *testing.T) {
		spec, _ := Lookup(KindDispatcherPlanCheck)
		on := `,"on":["` + judgeUnitB + `"]`
		why := `,"explanation":"w"`
		miss := `,"missing":["m"]`
		table := []struct {
			name  string
			doc   string
			valid bool
		}{
			{"start alone", unitDoc("start", ""), true},
			{"wait with on and explanation", unitDoc("wait", on+why), true},
			{"wait without on", unitDoc("wait", why), false},
			{"wait with empty on", unitDoc("wait", `,"on":[]`+why), false},
			{"wait without explanation", unitDoc("wait", on), false},
			{"conflict with on and explanation", unitDoc("conflict", on+why), true},
			{"conflict without on", unitDoc("conflict", why), false},
			{"conflict without explanation", unitDoc("conflict", on), false},
			{"missing_dependency with explanation", unitDoc("missing_dependency", why), true},
			{"missing_dependency without explanation", unitDoc("missing_dependency", ""), false},
			{"missing_dependency with on", unitDoc("missing_dependency", on+why), true},
			{"insufficient with missing", unitDoc("insufficient", miss), true},
			{"insufficient without missing", unitDoc("insufficient", ""), false},
			{"insufficient with empty missing", unitDoc("insufficient", `,"missing":[]`), false},
			{"start with empty on", unitDoc("start", `,"on":[]`), false},
			{"start with explanation", unitDoc("start", why), true},
		}
		validate := compileSchema(t, spec.Schema)
		for _, c := range table {
			t.Run(c.name, func(t *testing.T) {
				err := validate([]byte(c.doc))
				if c.valid && err != nil {
					t.Errorf("rejected: %v", err)
				}
				if !c.valid && err == nil {
					t.Error("accepted")
				}
			})
		}
	})

	t.Run("enum values", func(t *testing.T) {
		checkValues[IssueOwner](t, "implementation", "plan", "other_units")
		checkValues[PlanConclusion](t, "start", "wait", "missing_dependency", "conflict", "insufficient")
		checkValues[CauseKind](t, "unit", "outside", "insufficient")
	})

	t.Run("duplicate issue ids", func(t *testing.T) {
		for _, kind := range []string{"reviewer.return", "reviewer.rereview_return"} {
			doc := `{"kind":"` + kind + `","submission":"` + judgeSubmission + `","issues":[` +
				`{"id":"I1","owner":"plan","text":"a"},{"id":"I2","owner":"plan","text":"b"},{"id":"I1","owner":"plan","text":"c"}]}`
			_, err := Decode([]byte(doc))
			if !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), "/issues/2/id") {
				t.Errorf("%s: err = %v, want ErrMalformed naming /issues/2/id", kind, err)
			}
			ok := strings.Replace(doc, `"id":"I1","owner":"plan","text":"c"`, `"id":"I3","owner":"plan","text":"c"`, 1)
			if _, err := Decode([]byte(ok)); err != nil {
				t.Errorf("%s: distinct ids rejected: %v", kind, err)
			}
		}
	})

	t.Run("duplicate units", func(t *testing.T) {
		doc := `{"kind":"dispatcher.plan_check","units":[` +
			`{"unit":"` + judgeUnitA + `","version":1,"conclusion":"start"},` +
			`{"unit":"` + judgeUnitB + `","version":1,"conclusion":"start"},` +
			`{"unit":"` + judgeUnitA + `","version":2,"conclusion":"start"}]}`
		_, err := Decode([]byte(doc))
		if !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), "/units/2/unit") {
			t.Errorf("err = %v, want ErrMalformed naming /units/2/unit", err)
		}
		ok := strings.Replace(doc, judgeUnitA+`","version":2`, "9d8e7f60-1a2b-4c3d-8e4f-5a6b7c8d9e0f\",\"version\":2", 1)
		if _, err := Decode([]byte(ok)); err != nil {
			t.Errorf("distinct units rejected: %v", err)
		}
	})
}

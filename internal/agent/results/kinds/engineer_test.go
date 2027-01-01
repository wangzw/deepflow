package kinds

import (
	"slices"
	"testing"
)

const (
	testCommit2 = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	rangeDoc    = `{"base":"` + testCommit + `","head":"` + testCommit2 + `"}`
)

func pendingList() edit {
	return set("pending", list(obj("kind", "decision", "stops", "action", "question", "q", "background", "b", "options", list("a"))))
}

func TestEngineerKinds(t *testing.T) {
	type kindCase struct {
		name     Name
		doc      string
		pending  bool
		required []string
		extra    []schemaCase
	}
	wrongCommit := set("head", "ABC")
	covered := []kindCase{
		{
			name:     KindEngineerSubmit,
			doc:      `{"kind":"engineer.submit","commits":` + rangeDoc + `,"evidence":{"path":"e.md","commit":"` + testCommit + `"}}`,
			pending:  true,
			required: []string{"commits", "evidence"},
			extra: []schemaCase{
				cases("commit range without head", false, in("commits", del("head"))),
				cases("commit range without base", false, in("commits", del("base"))),
				cases("short head", false, in("commits", wrongCommit)),
				cases("evidence without commit", false, in("evidence", del("commit"))),
				cases("evidence without path", false, in("evidence", del("path"))),
				cases("absolute evidence path", false, in("evidence", set("path", "/e.md"))),
				cases("evidence commit malformed", false, in("evidence", set("commit", "xyz"))),
				cases("unknown commits member", false, in("commits", set("tip", testCommit))),
			},
		},
		{
			name:     KindEngineerReport,
			doc:      `{"kind":"engineer.report","report":"r.md","evidence":"e.md"}`,
			pending:  true,
			required: []string{"report", "evidence"},
			extra: []schemaCase{
				cases("absolute report path", false, set("report", "/r.md")),
				cases("empty evidence path", false, set("evidence", "")),
			},
		},
		{
			name:     KindEngineerNeedWorktree,
			doc:      `{"kind":"engineer.need_worktree","mode":"code"}`,
			pending:  true,
			required: []string{"mode"},
			extra: []schemaCase{
				cases("mode checkout", true, set("mode", "checkout")),
				cases("mode outside the set", false, set("mode", "branch")),
				cases("empty mode", false, set("mode", "")),
			},
		},
		{
			name:     KindEngineerRevisit,
			doc:      `{"kind":"engineer.revisit","at":"2027-01-02T08:00:00+08:00","observed":"still queued"}`,
			pending:  true,
			required: []string{"at", "observed"},
			extra: []schemaCase{
				cases("time in UTC", true, set("at", "2027-01-02T00:00:00Z")),
				cases("time without zone", false, set("at", "2027-01-02T08:00:00")),
				cases("date only", false, set("at", "2027-01-02")),
				cases("day the month lacks", false, set("at", "2027-02-30T08:00:00Z")),
				cases("time as a number", false, set("at", 1)),
			},
		},
		{name: KindEngineerWait, doc: `{"kind":"engineer.wait"}`, pending: true},
		{name: KindEngineerBlocked, doc: `{"kind":"engineer.blocked","reason":"no build"}`, pending: true, required: []string{"reason"}},
		{name: KindEngineerNoRework, doc: `{"kind":"engineer.no_rework"}`, pending: true},
		{name: KindEngineerRework, doc: `{"kind":"engineer.rework","reason":"plan changed"}`, pending: true, required: []string{"reason"}},
		{
			name:     KindEngineerMechanicalFix,
			doc:      `{"kind":"engineer.mechanical_fix","report":3,"segment":` + rangeDoc + `,"fixes":["` + testCommit + `"]}`,
			pending:  true,
			required: []string{"report", "segment", "fixes"},
			extra: []schemaCase{
				cases("fixes empty", true, set("fixes", []any{})),
				cases("fixes null", false, set("fixes", nil)),
				cases("fix malformed", false, set("fixes", list("abc"))),
				cases("report zero", false, set("report", 0)),
				cases("report negative", false, set("report", -1)),
				cases("report as text", false, set("report", "3")),
				cases("report fractional", false, set("report", 1.5)),
				cases("segment without base", false, in("segment", del("base"))),
			},
		},
		{
			name:     KindEngineerSubstantive,
			doc:      `{"kind":"engineer.substantive","report":3,"reason":"behaviour change"}`,
			pending:  true,
			required: []string{"report", "reason"},
			extra: []schemaCase{
				cases("report zero", false, set("report", 0)),
				cases("report as text", false, set("report", "3")),
			},
		},
		{
			name:    KindEngineerReplyOnly,
			doc:     `{"kind":"engineer.reply_only","replies":[{"to":"q1","text":"a"}]}`,
			pending: false,
			extra: []schemaCase{
				cases("replies missing", false, del("replies")),
				cases("replies empty", false, set("replies", []any{})),
				cases("pending rejected", false, pendingList()),
			},
		},
	}

	registered := map[Name]bool{}
	for _, s := range All() {
		registered[s.Name] = true
	}
	for _, k := range covered {
		t.Run(string(k.name), func(t *testing.T) {
			if !registered[k.name] {
				t.Fatalf("kind is not registered")
			}
			spec, _ := Lookup(k.name)
			if want := k.name == KindEngineerReplyOnly; spec.RepliesRequired != want {
				t.Errorf("RepliesRequired = %v, want %v", spec.RepliesRequired, want)
			}
			if got := spec.New().ResultKind(); got != k.name {
				t.Errorf("New reports kind %s", got)
			}
			c := []schemaCase{cases("base document", true, nil)}
			for _, m := range k.required {
				c = append(c, cases("missing "+m, false, del(m)))
				c = append(c, cases("null "+m, false, set(m, nil)))
			}
			c = append(c,
				cases("wrong kind", false, set("kind", "engineer.other")),
				cases("missing kind", false, del("kind")),
				cases("unknown member", false, set("extra", 1)),
			)
			if k.pending {
				c = append(c,
					cases("pending accepted", true, pendingList()),
					cases("pending empty list", true, set("pending", []any{})),
					cases("pending item without question", false, set("pending", list(obj("kind", "decision", "stops", "action", "background", "b", "options", list("a"))))),
					cases("pending null", false, set("pending", nil)),
				)
			}
			for _, s := range k.extra {
				if s.name == "" {
					t.Fatal("unnamed case")
				}
				c = append(c, s)
			}
			checkSchemaCases(t, spec.Schema, k.doc, c)
		})
	}

	t.Run("kinds of the engineer", func(t *testing.T) {
		var got []string
		for _, s := range All() {
			if len(s.Name) > 9 && s.Name[:9] == "engineer." {
				got = append(got, string(s.Name))
			}
		}
		var want []string
		for _, k := range covered {
			want = append(want, string(k.name))
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("registered engineer kinds = %v, want %v", got, want)
		}
	})

	t.Run("worktree mode values", func(t *testing.T) {
		checkValues[WorktreeMode](t, "code", "checkout")
	})
}

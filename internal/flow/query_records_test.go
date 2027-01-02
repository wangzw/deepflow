package flow_test

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// init adds the enum of the record queries to the checks of
// TestVocabularyEnums.
func init() {
	enums["GrantSource"] = enum(flow.ParseGrantSource)
}

const (
	otherProject = ids.ProjectID("4f5a6b7c-8d9e-4f0a-9b1c-3d4e5f6a7b8c")
	reportID     = ids.ReportID("5a6b7c8d-9e0f-4a1b-8c2d-4e5f6a7b8c9d")
	earlierID    = ids.ReportID("6b7c8d9e-0f1a-4b2c-9d3e-5f6a7b8c9d0e")
	controlKey   = ids.IdempotencyKey(string(convID) + ":submit-1")
)

// TestRecordQueryValidate checks the project and the limit of the three paged
// record queries.
func TestRecordQueryValidate(t *testing.T) {
	type query interface{ Validate() error }
	build := map[string]func(p ids.ProjectID, cursor string, limit int) query{
		"requirements": func(p ids.ProjectID, c string, n int) query {
			return flow.RequirementQuery{Project: p, Cursor: c, Limit: n}
		},
		"reports": func(p ids.ProjectID, c string, n int) query { return flow.ReportQuery{Project: p, Cursor: c, Limit: n} },
		"grants":  func(p ids.ProjectID, c string, n int) query { return flow.GrantQuery{Project: p, Cursor: c, Limit: n} },
	}
	for name, q := range build {
		t.Run(name, func(t *testing.T) {
			for _, ok := range []query{q("", "", 1), q(project, "opaque-page-2", 50)} {
				if err := ok.Validate(); err != nil {
					t.Errorf("%+v: %v", ok, err)
				}
			}
			wantInvalid(t, q(project, "", 0).Validate(), "limit")
			wantInvalid(t, q("", "opaque-page-2", -3).Validate(), "limit")
			wantInvalid(t, q("p1", "", 10).Validate(), "project")
		})
	}
}

// TestGrantActive checks Active for a grant with an end in the future and in
// the past, one that lasts until it is revoked, and revocations before, at
// and after the time asked about.
func TestGrantActive(t *testing.T) {
	grant := func(terms flow.GrantTerms, revoked *time.Time) flow.GrantView {
		return flow.GrantView{
			ID: grantID, Project: project, Terms: terms, Source: flow.GrantSourceUser, GivenAt: hour0, RevokedAt: revoked,
		}
	}
	untilAt := func(end time.Time) flow.GrantTerms {
		return flow.GrantTerms{Scope: "publish", Until: &end, Credentials: []string{"token"}}
	}
	revocable := flow.GrantTerms{Scope: "publish", UntilRevoked: true}
	now := hour2
	cases := []struct {
		name string
		g    flow.GrantView
		want bool
	}{
		{"ends later", grant(untilAt(hour3), nil), true},
		{"ended before", grant(untilAt(hour1), nil), false},
		{"ends now", grant(untilAt(now), nil), false},
		{"until revoked", grant(revocable, nil), true},
		{"revoked before", grant(revocable, ptr(hour1)), false},
		{"revoked now", grant(revocable, ptr(now)), false},
		{"revoked later", grant(revocable, ptr(hour3)), true},
		{"ends later, revoked before", grant(untilAt(hour3), ptr(hour1)), false},
		{"ended, revoked later", grant(untilAt(hour1), ptr(hour3)), false},
	}
	for _, c := range cases {
		if got := c.g.Active(now); got != c.want {
			t.Errorf("%s: Active = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestRequirementViewValidate checks RequirementView.Validate: the
// identifiers, the statement, the tasks, and the progress against the
// withdrawal and the tasks.
func TestRequirementViewValidate(t *testing.T) {
	view := func() flow.RequirementView {
		return flow.RequirementView{
			ID: requirementID, Project: project, Words: "add a report export", Statement: "Add an export of reports.",
			Conversation: convID, Control: controlKey, Tasks: []ids.ItemID{unitA, unitB},
			Progress: flow.RequirementInProgress, SubmittedAt: hour0,
		}
	}
	edited := func(edit func(*flow.RequirementView)) flow.RequirementView {
		v := view()
		edit(&v)
		return v
	}
	valid := map[string]flow.RequirementView{
		"in progress": view(),
		"done":        edited(func(v *flow.RequirementView) { v.Progress = flow.RequirementDone }),
		"withdrawn with ended tasks": edited(func(v *flow.RequirementView) {
			v.Progress, v.WithdrawnAt = flow.RequirementWithdrawn, ptr(hour1)
		}),
		"done with its end": edited(func(v *flow.RequirementView) {
			v.Progress, v.EndedAt = flow.RequirementDone, ptr(hour1)
		}),
		"done at the submission": edited(func(v *flow.RequirementView) {
			v.Progress, v.EndedAt = flow.RequirementDone, ptr(hour0)
		}),
		"no tasks yet": edited(func(v *flow.RequirementView) { v.Tasks = nil }),
		"only the required fields": edited(func(v *flow.RequirementView) {
			v.Words, v.Conversation, v.Control, v.Tasks = "", "", "", nil
		}),
	}
	for name, v := range valid {
		if err := v.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	refusals := []struct {
		name  string
		edit  func(*flow.RequirementView)
		field string
	}{
		{"malformed id", func(v *flow.RequirementView) { v.ID = "r1" }, "id"},
		{"malformed project", func(v *flow.RequirementView) { v.Project = "" }, "project"},
		{"malformed conversation", func(v *flow.RequirementView) { v.Conversation = "c1" }, "conversation"},
		{"malformed control", func(v *flow.RequirementView) { v.Control = "submit 1" }, "control"},
		{"no statement", func(v *flow.RequirementView) { v.Statement = " " }, "statement"},
		{"malformed task", func(v *flow.RequirementView) { v.Tasks = []ids.ItemID{unitA, "t2"} }, "tasks"},
		{"task named twice", func(v *flow.RequirementView) { v.Tasks = []ids.ItemID{unitA, unitA} }, "tasks"},
		{"unknown progress", func(v *flow.RequirementView) { v.Progress = "stuck" }, "progress"},
		{"withdrawn shown as done", func(v *flow.RequirementView) {
			v.Progress, v.WithdrawnAt = flow.RequirementDone, ptr(hour1)
		}, "progress"},
		{"withdrawn without a time", func(v *flow.RequirementView) { v.Progress = flow.RequirementWithdrawn }, "progress"},
		{"done without tasks", func(v *flow.RequirementView) {
			v.Progress, v.Tasks = flow.RequirementDone, nil
		}, "progress"},
		{"no submission time", func(v *flow.RequirementView) { v.SubmittedAt = time.Time{} }, "submitted"},
		{"end while in progress", func(v *flow.RequirementView) { v.EndedAt = ptr(hour1) }, "ended"},
		{"end of a withdrawn requirement", func(v *flow.RequirementView) {
			v.Progress, v.WithdrawnAt, v.EndedAt = flow.RequirementWithdrawn, ptr(hour1), ptr(hour1)
		}, "ended"},
		{"ended before submitted", func(v *flow.RequirementView) {
			v.Progress, v.SubmittedAt, v.EndedAt = flow.RequirementDone, hour2, ptr(hour1)
		}, "ended"},
		{"withdrawn before submitted", func(v *flow.RequirementView) {
			v.Progress, v.SubmittedAt, v.WithdrawnAt = flow.RequirementWithdrawn, hour2, ptr(hour1)
		}, "withdrawn"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, edited(c.edit).Validate(), c.field) })
	}
}

// TestReportViewValidate checks ReportView.Validate: the identifiers, the
// content, the stored JSON, the times, the tasks and every wait.
func TestReportViewValidate(t *testing.T) {
	view := func() flow.ReportView {
		return flow.ReportView{
			ID: reportID, Project: project, From: otherProject, FromTask: unitC, Follows: earlierID,
			Content: "the export drops the header row", Existing: []string{string(unitB)},
			Basis: []ids.DecisionID{decisionID}, Conclusion: json.RawMessage(`{"accept":true}`),
			UserAnswer: json.RawMessage(`"yes"`), Progress: flow.ReportAccepted, ReceivedAt: hour0, Since: hour1,
			Tasks: []ids.ItemID{unitA},
			Waits: []flow.WaitRecord{{Edge: flow.EdgeItem, Counterpart: string(unitA), Since: hour1}},
		}
	}
	edited := func(edit func(*flow.ReportView)) flow.ReportView {
		v := view()
		edit(&v)
		return v
	}
	valid := map[string]flow.ReportView{
		"accepted": view(),
		"just received": edited(func(v *flow.ReportView) {
			v.FromTask, v.Follows, v.Existing, v.Basis, v.Conclusion, v.UserAnswer = "", "", nil, nil, nil, nil
			v.Progress, v.Since, v.Tasks, v.Waits = flow.ReportTriaging, hour0, nil, nil
		}),
	}
	for name, v := range valid {
		if err := v.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	refusals := []struct {
		name  string
		edit  func(*flow.ReportView)
		field string
	}{
		{"malformed id", func(v *flow.ReportView) { v.ID = "r1" }, "id"},
		{"malformed project", func(v *flow.ReportView) { v.Project = "p1" }, "project"},
		{"no sender", func(v *flow.ReportView) { v.From = "" }, "from"},
		{"malformed task of the sender", func(v *flow.ReportView) { v.FromTask = "t1" }, "from task"},
		{"malformed earlier report", func(v *flow.ReportView) { v.Follows = "r0" }, "follows"},
		{"follows itself", func(v *flow.ReportView) { v.Follows = v.ID }, "follows"},
		{"no content", func(v *flow.ReportView) { v.Content = "" }, "content"},
		{"empty existing item", func(v *flow.ReportView) { v.Existing = []string{string(unitB), ""} }, "existing"},
		{"malformed decision", func(v *flow.ReportView) { v.Basis = []ids.DecisionID{"d1"} }, "basis"},
		{"conclusion not JSON", func(v *flow.ReportView) { v.Conclusion = json.RawMessage(`{accept}`) }, "conclusion"},
		{"answer not JSON", func(v *flow.ReportView) { v.UserAnswer = json.RawMessage(`yes`) }, "user answer"},
		{"unknown progress", func(v *flow.ReportView) { v.Progress = "lost" }, "progress"},
		{"no receipt time", func(v *flow.ReportView) { v.ReceivedAt = time.Time{} }, "received"},
		{"changed before received", func(v *flow.ReportView) { v.Since = hour0.Add(-time.Minute) }, "since"},
		{"malformed task", func(v *flow.ReportView) { v.Tasks = []ids.ItemID{"t9"} }, "tasks"},
		{"task named twice", func(v *flow.ReportView) { v.Tasks = []ids.ItemID{unitA, unitA} }, "tasks"},
		{"malformed wait", func(v *flow.ReportView) { v.Waits[0].Counterpart = "u1" }, "counterpart"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, edited(c.edit).Validate(), c.field) })
	}
}

// TestGrantSourceTexts fixes the texts of the grant sources, which other
// modules store and map.
func TestGrantSourceTexts(t *testing.T) {
	want := map[flow.GrantSource]string{
		flow.GrantSourceUser:          "user",
		flow.GrantSourcePendingAnswer: "pending-answer",
	}
	for s, text := range want {
		got, err := flow.ParseGrantSource(text)
		if err != nil || got != s || !got.Valid() || got.String() != text {
			t.Errorf("ParseGrantSource(%q) = %q, %v; want %q", text, got, err, s)
		}
	}
	if texts := constantTexts(t)["GrantSource"]; !slices.Equal(texts, []string{"user", "pending-answer"}) {
		t.Errorf("grant source texts = %q", texts)
	}
	if _, err := flow.ParseGrantSource("pending"); err == nil {
		t.Error("the stored text pending is a grant source")
	}
}

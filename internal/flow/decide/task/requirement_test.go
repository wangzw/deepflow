package task_test

import (
	"os"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	submitID    = ids.IdempotencyKey("0190a0b2-0000-7000-8000-0000000000b1:submit-1")
	submitID2   = ids.IdempotencyKey("0190a0b2-0000-7000-8000-0000000000b1:submit-2")
	submitWords = "I want a report page with a chart by week"
	checkName   = core.TableInput("需求和受理结论的核对")
)

var (
	submitted = flow.SubmitRequirement{
		Project: project, Statement: "  Add a report page\nwith a chart of the week  ", DesignDocument: "docs/report.md",
		TargetBranch: "release", CompletionCriteria: "the page shows the week",
	}
	projectObj = core.ObjectRef{Kind: core.ObjectProject}
	reportObj  = core.ObjectRef{Kind: core.ObjectReport, ID: "0190a0b2-0000-7000-8000-0000000000e1"}
)

func requirementObj(id ids.RequirementID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectRequirement, ID: string(id)}
}

// submitIn returns the call of the submit control with spec, the words and
// the conversation of coretest.Control.
func submitIn(spec flow.SubmitRequirement) core.Input {
	in := coretest.Control(project, at(1001), submitID, spec)
	c := in.Payload.(core.ControlInput)
	c.Request.Words = submitWords
	in.Payload = c
	return in
}

func checkRequest(spec flow.SubmitRequirement) task.CheckRequest {
	return task.CheckRequest{Spec: spec, Words: submitWords, Control: submitID, Conversation: coretest.Conversation}
}

// checkIn returns the result of the check of req that ended with out.
func checkIn(req task.CheckRequest, out core.ActionOutcome) core.Input {
	return coretest.ActionResult(project, at(1002), task.CheckAction(project, req).Ref(), out)
}

func doneData(t *testing.T, d task.CheckData) core.ActionOutcome {
	t.Helper()
	raw, err := task.EncodeCheckData(d)
	if err != nil {
		t.Fatalf("EncodeCheckData: %v", err)
	}
	return core.ActionOutcome{Status: core.StatusDone, Data: raw}
}

func passed(req task.CheckRequest) task.CheckData {
	return task.CheckData{Request: req, TargetBranch: "release", BranchChecked: true, BranchExists: true, DocumentExists: true}
}

// registerCheck returns the plan of in routed to 需求和受理结论的核对 about
// object.
func registerCheck(t *testing.T, in core.Input, object core.ObjectRef) core.Plan {
	t.Helper()
	route := core.Route{Table: core.TableOther, Input: checkName, Object: object}
	p, err := rules(t, true).Register(coretest.NewSnapshot(project, at(1000)), in, route)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	return p
}

// createdTask returns the one task the plan's one ledger write creates.
func createdTask(t *testing.T, p core.Plan) port.NewTask {
	t.Helper()
	if len(p.Ledger) != 1 {
		t.Fatalf("ledger writes %+v, want the one that creates the task", p.Ledger)
	}
	c, ok := p.Ledger[0].(port.CreateItems)
	if !ok || len(c.Tasks) != 1 {
		t.Fatalf("ledger write %+v, want one task created", p.Ledger[0])
	}
	return c.Tasks[0]
}

// TestSubmitRecordsCheck checks that the submit control records the check of
// its requirement, carrying the request, and writes no control result, and
// that another input at its name is a stall.
func TestSubmitRecordsCheck(t *testing.T) {
	r := rules(t, true)
	route := core.Route{Table: core.TableOther, Input: "提交需求", Object: projectObj}
	p, err := r.Register(coretest.NewSnapshot(project, at(1000)), submitIn(submitted), route)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Flow)+len(p.Bound) != 0 || len(p.Actions) != 1 {
		t.Fatalf("plan %+v, want the check's action alone and no control result", p)
	}
	id := task.RequirementID(submitID)
	a := p.Actions[0]
	if a.Kind != core.ActionCheckRequirement || a.Project != project || a.Object != requirementObj(id) ||
		a.Key != ids.IdempotencyKey("check-requirement/"+string(id)) || a.For != string(submitID) {
		t.Errorf("action %+v, want check-requirement about %s keyed by it, for the control", a, id)
	}
	if got, err := task.DecodeCheck(a); err != nil || got != checkRequest(submitted) {
		t.Errorf("payload %+v (%v), want the request, the words, the control and the conversation", got, err)
	}
	built := task.CheckAction(project, checkRequest(submitted))
	if built.Ref() != a.Ref() || built.For != a.For || string(built.Payload) != string(a.Payload) {
		t.Errorf("CheckAction %+v, want the action the control records", built)
	}

	other := coretest.Control(project, at(1001), submitID, flow.RegisterProject{Directory: "/srv/p"})
	if p, err := r.Register(coretest.NewSnapshot(project, at(1000)), other, route); err != nil || p.Verdict != core.VerdictStall {
		t.Errorf("another control: plan %+v (%v), want a stall", p, err)
	}
}

// TestRequirementIDStable checks that the requirement id is canonical UUID
// text derived from the control alone: the same for one control, another for
// another control, and unchanged from the value handed out before.
func TestRequirementIDStable(t *testing.T) {
	a, b := task.RequirementID(submitID), task.RequirementID(submitID2)
	if a != task.RequirementID(submitID) {
		t.Error("one control gives two ids")
	}
	if a == b {
		t.Errorf("two controls give the one id %q", a)
	}
	for _, id := range []ids.RequirementID{a, b} {
		if _, err := ids.Parse[ids.RequirementID](string(id)); err != nil {
			t.Errorf("%q: %v", id, err)
			continue
		}
		if id[14] != '8' || !strings.ContainsRune("89ab", rune(id[19])) {
			t.Errorf("%s: version 8 and the variant bits not set", id)
		}
	}
	if a != "d37bcc84-87e0-82b0-9770-1918f36cab7c" {
		t.Errorf("id of %s is %s, not the one handed out before", submitID, a)
	}
}

// TestCheckPassed checks a check that passes, with a design document on the
// target branch and without a document: the requirement is registered as
// submitted, its task is created from it, and the control applies naming the
// requirement.
func TestCheckPassed(t *testing.T) {
	noDoc := submitted
	noDoc.DesignDocument, noDoc.TargetBranch, noDoc.CompletionCriteria = "", "", ""
	for _, c := range []struct {
		name string
		data task.CheckData
	}{
		{"with a document", passed(checkRequest(submitted))},
		{"without a document", task.CheckData{Request: checkRequest(noDoc), TargetBranch: "main"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			req := c.data.Request
			id := task.RequirementID(submitID)
			p := registerCheck(t, checkIn(req, doneData(t, c.data)), requirementObj(id))
			if p.Verdict != core.VerdictApply || len(p.Actions)+len(p.Bound) != 0 || len(p.Flow) != 2 {
				t.Fatalf("plan %+v, want the requirement, its task and the control's result", p)
			}
			rw, ok := p.Flow[0].(core.RequirementWrite)
			if !ok || rw.Requirement != id || rw.Spec == nil || *rw.Spec != req.Spec || rw.Words != submitWords ||
				rw.Control != submitID || rw.Conversation != coretest.Conversation || rw.Withdrawn {
				t.Errorf("first flow write %+v, want the requirement registered as submitted", p.Flow[0])
			}
			cw, ok := p.Flow[1].(core.ControlResultWrite)
			if !ok || cw.Control != submitID || cw.Reply.Outcome != flow.OutcomeApplied ||
				cw.Reply.Detail != (flow.SubmitRequirementDetail{Requirement: id}) {
				t.Errorf("second flow write %+v, want the control applied naming %s", p.Flow[1], id)
			}
			nt := createdTask(t, p)
			c0 := p.Ledger[0].(port.CreateItems)
			if c0.Project != project || len(c0.Units)+len(c0.WorkItems)+len(c0.Dependencies) != 0 ||
				c0.By.Registrant.Kind != port.RegistrantKindEngine || strings.TrimSpace(c0.By.Reason) == "" {
				t.Errorf("create %+v, want the task alone by the engine with a reason", c0)
			}
			want := port.NewTask{
				Ref: nt.Ref, Title: "Add a report page", Origin: port.Origin{Requirement: id}, Scope: req.Spec.Statement,
				DoneCriteria: req.Spec.CompletionCriteria, TargetBranch: c.data.TargetBranch,
			}
			if nt.Ref == "" || nt != want {
				t.Errorf("task %+v, want %+v", nt, want)
			}
		})
	}
}

// TestCheckFailed checks a check that does not pass: nothing is registered
// and the control does not apply, its reason naming what failed with the
// branch and the path. A malformed branch fails with or without a design
// document.
func TestCheckFailed(t *testing.T) {
	req := checkRequest(submitted)
	badPath := submitted
	badPath.DesignDocument = "/docs/x.md"
	noDoc := submitted
	noDoc.DesignDocument = ""
	badPathReq, noDocReq := checkRequest(badPath), checkRequest(noDoc)
	for _, c := range []struct {
		name   string
		data   task.CheckData
		reason string
	}{
		{"branch missing", task.CheckData{Request: req, TargetBranch: "release", BranchChecked: true}, task.CheckReasonBranchMissing + "release"},
		{
			"document missing",
			task.CheckData{Request: req, TargetBranch: "release", BranchChecked: true, BranchExists: true},
			task.CheckReasonDocumentMissing + "docs/report.md on release",
		},
		{
			"branch malformed",
			task.CheckData{Request: req, TargetBranch: "release..2", BranchMalformed: true},
			task.CheckReasonBranchMalformed + "release..2",
		},
		{
			"branch malformed without a document",
			task.CheckData{Request: noDocReq, TargetBranch: "-release", BranchMalformed: true},
			task.CheckReasonBranchMalformed + "-release",
		},
		{
			"path malformed",
			task.CheckData{Request: badPathReq, TargetBranch: "release", PathMalformed: true},
			task.CheckReasonPathMalformed + "/docs/x.md",
		},
		{
			"branch and path malformed",
			task.CheckData{Request: badPathReq, TargetBranch: "release..2", BranchMalformed: true, PathMalformed: true},
			task.CheckReasonBranchMalformed + "release..2; " + task.CheckReasonPathMalformed + "/docs/x.md",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := registerCheck(t, checkIn(c.data.Request, doneData(t, c.data)), requirementObj(task.RequirementID(submitID)))
			if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Actions)+len(p.Bound) != 0 || len(p.Flow) != 1 {
				t.Fatalf("plan %+v, want the control's result alone", p)
			}
			cw, ok := p.Flow[0].(core.ControlResultWrite)
			if !ok || cw.Control != submitID || cw.Reply.Outcome != flow.OutcomeNotApplied || cw.Reply.Reason != c.reason ||
				cw.Reply.Detail != nil {
				t.Errorf("flow write %+v, want the control not applied with reason %q", p.Flow[0], c.reason)
			}
		})
	}
}

// TestCheckDataRoundTrip checks that the data of a done check decodes to what
// was encoded, the malformed marks included, and that a malformed target
// branch without text still decodes.
func TestCheckDataRoundTrip(t *testing.T) {
	req := checkRequest(submitted)
	for _, d := range []task.CheckData{
		passed(req),
		{Request: req, TargetBranch: "release..2", BranchMalformed: true},
		{Request: req, TargetBranch: "release", PathMalformed: true},
		{Request: req, TargetBranch: " ", BranchMalformed: true, PathMalformed: true},
	} {
		if got, err := task.DecodeCheckData(doneData(t, d)); err != nil || got != d {
			t.Errorf("DecodeCheckData(EncodeCheckData(%+v)) = %+v, %v, want it back", d, got, err)
		}
	}
}

// TestCheckOtherStatuses checks that a check that failed, found no sandbox
// place or whose start is unknown changes nothing: the action stays.
func TestCheckOtherStatuses(t *testing.T) {
	req := checkRequest(submitted)
	for _, st := range []core.ActionStatus{core.StatusFailed, core.StatusNoSandboxPlace, core.StatusStartUnknown} {
		t.Run(string(st), func(t *testing.T) {
			p := registerCheck(t, checkIn(req, core.ActionOutcome{Status: st, Detail: "step failed"}), requirementObj(task.RequirementID(submitID)))
			if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Flow)+len(p.Actions)+len(p.Bound) != 0 {
				t.Errorf("plan %+v, want an applied plan with nothing", p)
			}
		})
	}
}

// TestCheckRetryLimit checks that a requirement's check and a report's
// triage check at their retry limit record the retry-limit stall about their
// object and nothing else.
func TestCheckRetryLimit(t *testing.T) {
	for _, c := range []struct {
		name   string
		action core.ActionRef
	}{
		{"requirement", task.CheckAction(project, checkRequest(submitted)).Ref()},
		{"report", core.ActionRef{Kind: core.ActionCheckTriageConclusion, Key: "check-triage-conclusion/1", Object: reportObj}},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := coretest.ActionResult(project, at(1002), c.action, core.ActionOutcome{Status: core.StatusRetryLimit})
			p := registerCheck(t, in, c.action.Object)
			if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Actions)+len(p.Bound) != 0 || len(p.Flow) != 1 {
				t.Fatalf("plan %+v, want the stall record alone", p)
			}
			sw, ok := p.Flow[0].(core.StallWrite)
			if !ok || sw.Kind != flow.StallRetryLimit || sw.Object != c.action.Object || sw.Detail != string(c.action.Kind) {
				t.Errorf("flow write %+v, want the retry-limit stall about %s", p.Flow[0], c.action.Object.Kind)
			}
		})
	}
}

// TestCheckDefect checks that an input the router does not send to the name,
// or a done check whose data cannot be read or belongs to another
// requirement, is a stall.
func TestCheckDefect(t *testing.T) {
	req := checkRequest(submitted)
	reqObj := requirementObj(task.RequirementID(submitID))
	other := req
	other.Control = submitID2
	noBranch := passed(req)
	noBranch.TargetBranch = ""
	answer := core.ActionRef{Kind: core.ActionAnswerQuestion, Key: "answer-question/q-1", Object: taskObj}
	triage := core.ActionRef{Kind: core.ActionCheckTriageConclusion, Key: "check-triage-conclusion/1", Object: reportObj}
	for _, c := range []struct {
		name   string
		in     core.Input
		object core.ObjectRef
	}{
		{"another action's result", coretest.ActionResult(project, at(1002), answer, core.ActionOutcome{Status: core.StatusDone}), taskObj},
		{"a triage check before its limit", coretest.ActionResult(project, at(1002), triage, core.ActionOutcome{Status: core.StatusDone}), reportObj},
		{"unreadable data", checkIn(req, core.ActionOutcome{Status: core.StatusDone, Data: []byte(`"passed"`)}), reqObj},
		{"data without a target branch", checkIn(req, doneData(t, noBranch)), reqObj},
		{"data of another requirement", checkIn(req, doneData(t, passed(other))), reqObj},
		{"a status that does not reach the name", checkIn(req, core.ActionOutcome{Status: core.StatusNotExecuted}), reqObj},
		{"not an action result", submitIn(submitted), projectObj},
	} {
		t.Run(c.name, func(t *testing.T) {
			if p := registerCheck(t, c.in, c.object); p.Verdict != core.VerdictStall {
				t.Errorf("plan %+v, want a stall", p)
			}
		})
	}
}

// TestTaskTitleFromStatement checks the new task's title: the statement's
// first line with text, cut at 80 characters, or a fixed title when the
// statement has no text; always one line the ledger takes.
func TestTaskTitleFromStatement(t *testing.T) {
	for _, c := range []struct {
		name, statement, want string
	}{
		{"first line", "Add a report page\nwith a chart", "Add a report page"},
		{"carriage return", "Add a report page\r\nwith a chart", "Add a report page"},
		{"blank lines first", "\n  \n  Add a report page  \nwith a chart", "Add a report page"},
		{"80 characters kept", strings.Repeat("a", 80), strings.Repeat("a", 80)},
		{"cut at a character", strings.Repeat("页", 100) + "\nmore", strings.Repeat("页", 80)},
		{"no text", " \n\t\n ", "Untitled requirement"},
	} {
		t.Run(c.name, func(t *testing.T) {
			spec := submitted
			spec.Statement = c.statement
			req := checkRequest(spec)
			nt := createdTask(t, registerCheck(t, checkIn(req, doneData(t, passed(req))), requirementObj(task.RequirementID(submitID))))
			if nt.Title != c.want {
				t.Errorf("title %q, want %q", nt.Title, c.want)
			}
			if strings.ContainsAny(nt.Title, "\r\n") || utf8.RuneCountInString(nt.Title) > 80 || strings.TrimSpace(nt.Title) == "" {
				t.Errorf("title %q is not one line of at most 80 characters", nt.Title)
			}
			if nt.Scope != c.statement {
				t.Errorf("scope %q, want the statement as given", nt.Scope)
			}
		})
	}
}

// listedInputs returns the items of the table of design-flow "输入的清单":
// the cells after the first column, split at the full-width semicolons.
func listedInputs(t *testing.T, design string) []string {
	t.Helper()
	_, section, ok := strings.Cut(design, "\n### 输入的清单\n")
	if !ok {
		t.Fatal(`heading "### 输入的清单" not found`)
	}
	section, _, _ = strings.Cut(section, "\n### ")
	var items []string
	for _, line := range strings.Split(section, "\n") {
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if !strings.HasPrefix(line, "|") || len(cells) != 2 {
			continue
		}
		for _, item := range strings.Split(cells[1], "；") {
			items = append(items, strings.TrimSpace(item))
		}
	}
	return items
}

// TestRequirementRowsCovered checks the rules of this package against the
// decision tables of design-flow, and that the submission and the check are
// registered at their names in "输入的清单".
func TestRequirementRowsCovered(t *testing.T) {
	var r core.Rules
	if err := task.Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range tablecheck.Coverage(tables, &r, nil).Problems {
		t.Errorf("coverage: %+v", p)
	}
	items := listedInputs(t, string(data))
	for _, name := range []core.TableInput{"提交需求", checkName} {
		e, ok := r.Other.Lookup(name)
		if !ok || e.Rule == nil {
			t.Errorf("no rule for %s", name)
			continue
		}
		if !slices.Contains(items, string(name)) {
			t.Errorf("%s is not an item of 输入的清单", name)
		}
		if e.Row != "design-flow#输入的清单|"+string(name) {
			t.Errorf("row %q of %s, want its item of 输入的清单", e.Row, name)
		}
	}
}

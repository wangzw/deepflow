package projects_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

const (
	nameSandboxIdle     = core.TableInput("专用沙箱空闲")
	nameFetchTimer      = core.TableInput("定时抓取目标分支")
	nameSandboxUnusable = core.TableInput("专用沙箱不能用")
	nameFetchResult     = core.TableInput("更新远端跟踪引用，定时抓取也在内，发现下车之后合并段由外部合入的写明是哪些单元")
	nameSandboxResult   = core.TableInput("建立、恢复、挂起和另建专用沙箱，其中建立和恢复同样有没有名额和沙箱后端连不上两种")
	nameSetObservation  = core.TableInput("设定观察参数")
	nameSetTrainParams  = core.TableInput("设定列车参数")
	nameBranchMoved     = core.TableInput("目标分支移动")
)

// ref returns the reference to the action of kind keyed key, about the
// project or, for update-remote-refs, its target branch main.
func ref(kind core.ActionKind, key ids.IdempotencyKey) core.ActionRef {
	object := onProject
	if kind == core.ActionUpdateRemoteRefs {
		object = core.ObjectRef{Kind: core.ObjectTargetBranch, ID: "main"}
	}
	return core.ActionRef{Kind: kind, Key: key, Object: object}
}

// resultOf returns the input of the result of the action of kind that ended
// with status and data.
func resultOf(kind core.ActionKind, status core.ActionStatus, data string) core.Input {
	out := core.ActionOutcome{Status: status, Data: json.RawMessage(data)}
	if status != core.StatusDone {
		out.Detail = "the step did not finish"
	}
	return coretest.ActionResult(project, now, ref(kind, "result-key/1"), out)
}

// retryLimitStall returns the stall record the retry limit of the action of
// kind gives, of the stall kind k, about the action's object.
func retryLimitStall(kind core.ActionKind, k flow.StallKind) core.StallWrite {
	return core.StallWrite{Kind: k, Object: ref(kind, "").Object, Detail: string(kind)}
}

// checkStalled checks that the rule of name turns in, which it cannot
// receive, into a stall.
func checkStalled(t *testing.T, name core.TableInput, in core.Input) {
	t.Helper()
	p := rule(t, name)(storing(nil), in, onProject)
	if err := p.Validate(); err != nil {
		t.Fatalf("plan: %v", err)
	}
	if p.Verdict != core.VerdictStall || p.Stall == nil || p.Row != rowOf(name) {
		t.Errorf("plan for %s = %+v, want a stall naming the row of %s", in.Kind, p, name)
	}
}

// TestObservationAndTrainParamsResults checks the results of set-observation
// and set-train-params: a finished or failed execution writes nothing and the
// retry limit gives the stall record; another input is a stall.
func TestObservationAndTrainParamsResults(t *testing.T) {
	for _, c := range []struct {
		name core.TableInput
		kind core.ActionKind
	}{{nameSetObservation, core.ActionSetObservation}, {nameSetTrainParams, core.ActionSetTrainParams}} {
		t.Run(string(c.name), func(t *testing.T) {
			for _, st := range []core.ActionStatus{core.StatusDone, core.StatusFailed, core.StatusNotExecuted} {
				checkFlow(t, run(t, storing(nil), c.name, resultOf(c.kind, st, "")))
			}
			checkFlow(t, run(t, storing(nil), c.name, resultOf(c.kind, core.StatusRetryLimit, "")),
				retryLimitStall(c.kind, flow.StallRetryLimit))
			checkStalled(t, c.name, coretest.Timer(core.InputTimerFetchTargetBranch, project, now, core.FetchTimerKey, onProject))
			checkStalled(t, c.name, resultOf(core.ActionFetchTargetBranch, core.StatusDone, ""))
		})
	}
}

// TestSetTrainParamsProjectUnknown checks that a set-train-params that train
// refused because the project is not registered with it, which cannot occur,
// is a stall of 设定列车参数; that done data without that refusal writes
// nothing; and that data that does not decode is a stall too.
func TestSetTrainParamsProjectUnknown(t *testing.T) {
	data, err := json.Marshal(projects.SetTrainParamsData{ProjectUnknown: true})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		data   string
		reason string
	}{
		"project unknown":       {string(data), "not registered with train"},
		"data not decoded":      {`[]`, "not a SetTrainParamsData"},
		"field of another type": {`{"project_unknown": "yes"}`, "not a SetTrainParamsData"},
	} {
		t.Run(name, func(t *testing.T) {
			p := rule(t, nameSetTrainParams)(storing(nil), resultOf(core.ActionSetTrainParams, core.StatusDone, c.data), onProject)
			if verr := p.Validate(); verr != nil {
				t.Fatalf("plan: %v", verr)
			}
			if p.Verdict != core.VerdictStall || p.Stall == nil || p.Row != rowOf(nameSetTrainParams) ||
				!strings.Contains(p.Stall.Detail, c.reason) {
				t.Errorf("plan = %+v, want a stall of %s saying %q", p, nameSetTrainParams, c.reason)
			}
		})
	}
	known, err := json.Marshal(projects.SetTrainParamsData{})
	if err != nil {
		t.Fatal(err)
	}
	checkFlow(t, run(t, storing(nil), nameSetTrainParams, resultOf(core.ActionSetTrainParams, core.StatusDone, string(known))))
}

// TestBranchMoved checks that a target branch moving writes nothing, and that
// another input is a stall.
func TestBranchMoved(t *testing.T) {
	moved := coretest.External(project, now, port.ExternalChange{
		Number: 1, Project: project, Kind: port.ExternalChangeKindBranchMoved, At: now, Branch: "main",
	})
	checkFlow(t, run(t, storing(nil), nameBranchMoved, moved))
	checkStalled(t, nameBranchMoved, resultOf(core.ActionFetchTargetBranch, core.StatusDone, ""))
}

// TestFetchDataMatchesStep checks that FetchData reads and writes the
// document of the flow-fetch step unchanged.
func TestFetchDataMatchesStep(t *testing.T) {
	doc, err := json.Marshal(steps.FetchResult{Targets: []steps.FetchedTarget{
		{Target: "main", Exists: true, Commit: "c2", Previous: "c1", Changed: true, Contains: []string{"t1"}},
		{Target: "gone", Commit: "", Previous: "", Contains: nil},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var data projects.FetchData
	if err = json.Unmarshal(doc, &data); err != nil {
		t.Fatal(err)
	}
	back, err := json.Marshal(data)
	if err != nil || string(back) != string(doc) {
		t.Errorf("FetchData writes %s (%v), want %s", back, err, doc)
	}
	if len(data.Targets) != 2 || data.Targets[0].Commit != "c2" || !data.Targets[0].Changed {
		t.Errorf("FetchData %+v lost a field of the document", data)
	}
}

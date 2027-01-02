package task

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The names in design-flow "输入的清单" of the submission of a requirement and
// of the checks' results.
const (
	inSubmit core.TableInput = "提交需求"
	inCheck  core.TableInput = "需求和受理结论的核对"
)

// The reasons of a submit control that did not apply because its check did
// not pass, each followed by what it names: a missing or malformed target
// branch by the branch, a malformed design document path by the path, a
// document missing on the branch by the path, " on " and the branch. A branch
// and a path both malformed give their two reasons joined by "; ".
const (
	CheckReasonBranchMissing   = "target branch not found on the remote: "
	CheckReasonDocumentMissing = "design document not found on the target branch: "
	CheckReasonBranchMalformed = "target branch is not a valid branch name: "
	CheckReasonPathMalformed   = "design document path is not a slash-separated relative path without empty, . or .. elements: "
)

const (
	// requirementSpace prefixes the control in RequirementID; changing it
	// changes every requirement id handed out before.
	requirementSpace = "deepflow/requirement/"
	untitledTask     = "Untitled requirement"
	maxTitle         = 80
)

// RequirementID returns the identifier of the requirement the submit control
// control registers: canonical UUID text of version 8 taken from the SHA-256
// of control, the same every time for the same control.
func RequirementID(control ids.IdempotencyKey) ids.RequirementID {
	b := sha256.Sum256([]byte(requirementSpace + string(control)))
	b[6] = b[6]&0x0f | 0x80
	b[8] = b[8]&0x3f | 0x80
	return ids.RequirementID(fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]))
}

// CheckRequest is the payload of core.ActionCheckRequirement: the submitted
// requirement, the user's words and the control call and conversation it
// came from.
type CheckRequest struct {
	Spec         flow.SubmitRequirement `json:"spec"`
	Words        string                 `json:"words,omitempty"`
	Control      ids.IdempotencyKey     `json:"control"`
	Conversation ids.ConversationID     `json:"conversation,omitempty"`
}

// EncodeCheck returns the payload of the check of req.
func EncodeCheck(req CheckRequest) (json.RawMessage, error) { return json.Marshal(req) }

// DecodeCheck returns the payload of a core.ActionCheckRequirement action. It
// returns an error when the payload is missing, is not the payload or names
// no control.
func DecodeCheck(a core.Action) (CheckRequest, error) {
	var req CheckRequest
	if err := json.Unmarshal(a.Payload, &req); err != nil {
		return CheckRequest{}, fmt.Errorf("payload of action %s: %w", a.Kind, err)
	}
	if req.Control == "" {
		return CheckRequest{}, fmt.Errorf("payload of action %s names no control", a.Kind)
	}
	return req, nil
}

// CheckData is the data of a done core.ActionCheckRequirement: the request
// checked, echoed; the target branch, the spec's or the project's default;
// whether the target branch or the design document's path is malformed by
// the rules flow-check-target applies, in which case the remote was not read;
// and whether the branch was checked, exists on the remote and holds the
// design document. Without a design document the remote is not read.
type CheckData struct {
	Request         CheckRequest `json:"request"`
	TargetBranch    string       `json:"target_branch"`
	BranchMalformed bool         `json:"branch_malformed,omitempty"`
	PathMalformed   bool         `json:"path_malformed,omitempty"`
	BranchChecked   bool         `json:"branch_checked,omitempty"`
	BranchExists    bool         `json:"branch_exists,omitempty"`
	DocumentExists  bool         `json:"document_exists,omitempty"`
}

// EncodeCheckData returns the data of a done check that found d.
func EncodeCheckData(d CheckData) (json.RawMessage, error) { return json.Marshal(d) }

// DecodeCheckData returns the data of the outcome o of a
// core.ActionCheckRequirement. It returns an error when the data is missing,
// is not the data, or names no control or, unless it is marked malformed, no
// target branch.
func DecodeCheckData(o core.ActionOutcome) (CheckData, error) {
	var d CheckData
	if err := json.Unmarshal(o.Data, &d); err != nil {
		return CheckData{}, fmt.Errorf("data of a check-requirement outcome: %w", err)
	}
	if d.Request.Control == "" || !d.BranchMalformed && strings.TrimSpace(d.TargetBranch) == "" {
		return CheckData{}, errors.New("data of a check-requirement outcome names no control or no target branch")
	}
	return d, nil
}

// CheckAction returns the action of project that checks req: about the
// requirement RequirementID(req.Control), keyed by it, for the control.
func CheckAction(project ids.ProjectID, req CheckRequest) core.Action {
	id := RequirementID(req.Control)
	payload, _ := EncodeCheck(req)
	return core.Action{
		Kind: core.ActionCheckRequirement, Project: project, Object: core.ObjectRef{Kind: core.ObjectRequirement, ID: string(id)},
		Key: ids.IdempotencyKey(string(core.ActionCheckRequirement) + "/" + string(id)), For: string(req.Control), Payload: payload,
	}
}

// registerRequirement adds the rules of 提交需求 and of 需求和受理结论的核对.
func registerRequirement(r *core.Rules) error {
	if err := r.Other.Add(inSubmit, rowOther+string(inSubmit), submitRequirement); err != nil {
		return err
	}
	return r.Other.Add(inCheck, rowOther+string(inCheck), requirementChecked)
}

func otherStall(name core.TableInput, detail string) core.Plan {
	return core.Plan{Row: rowOther + string(name), Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: detail}}
}

// submitRequirement is 提交需求: the control records the check of its
// requirement and stays pending until the check's result decides it
// (design-flow "任务的推进", "给 `intake` 的控制").
func submitRequirement(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	c, ok := in.Payload.(core.ControlInput)
	spec, isSpec := c.Request.Control.(flow.SubmitRequirement)
	if !ok || !isSpec {
		return otherStall(inSubmit, fmt.Sprintf("input %s is not the call of a submit control", in.Kind))
	}
	req := CheckRequest{Spec: spec, Words: c.Request.Words, Control: c.Request.ID, Conversation: c.Request.Conversation}
	return core.Plan{Row: rowOther + string(inSubmit), Verdict: core.VerdictApply, Actions: []core.Action{CheckAction(s.Project, req)}}
}

// requirementChecked is 需求和受理结论的核对 (design-flow "任务的判定表",
// "给 `intake` 的控制"). A report's triage check reaches it only at its retry
// limit.
func requirementChecked(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowOther + string(inCheck), Verdict: core.VerdictApply}
	r, ok := in.Payload.(core.ActionResultInput)
	st := r.Outcome.Status
	switch {
	case !ok || in.Kind != core.InputActionResult:
		return otherStall(inCheck, fmt.Sprintf("input %s is not an action result", in.Kind))
	case st == core.StatusRetryLimit && (r.Action.Kind == core.ActionCheckRequirement || r.Action.Kind == core.ActionCheckTriageConclusion):
		p.Flow = core.RetryLimitStall(in)
		return p
	case r.Action.Kind != core.ActionCheckRequirement:
		return otherStall(inCheck, fmt.Sprintf("a %s result %s does not reach %s", r.Action.Kind, st, inCheck))
	case st == core.StatusFailed, st == core.StatusNoSandboxPlace, st == core.StatusStartUnknown:
		return p
	case st != core.StatusDone:
		return otherStall(inCheck, fmt.Sprintf("a check-requirement result %s does not reach %s", st, inCheck))
	}
	d, err := DecodeCheckData(r.Outcome)
	if err != nil || r.Action.Object.ID != string(RequirementID(d.Request.Control)) {
		return otherStall(inCheck, "the data of a done check-requirement is not the check of its requirement")
	}
	req, doc := d.Request, d.Request.Spec.DesignDocument
	switch {
	case d.BranchMalformed || d.PathMalformed:
		var why []string
		if d.BranchMalformed {
			why = append(why, CheckReasonBranchMalformed+d.TargetBranch)
		}
		if d.PathMalformed {
			why = append(why, CheckReasonPathMalformed+doc)
		}
		p.Flow = []core.FlowWrite{notApplied(req.Control, strings.Join(why, "; "))}
	case doc != "" && !d.BranchExists:
		p.Flow = []core.FlowWrite{notApplied(req.Control, CheckReasonBranchMissing+d.TargetBranch)}
	case doc != "" && !d.DocumentExists:
		p.Flow = []core.FlowWrite{notApplied(req.Control, CheckReasonDocumentMissing+doc+" on "+d.TargetBranch)}
	default:
		registerRequirementAndTask(s, &p, d)
	}
	return p
}

func notApplied(control ids.IdempotencyKey, reason string) core.ControlResultWrite {
	return core.ControlResultWrite{Control: control, Reply: flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: reason}}
}

// registerRequirementAndTask adds to p the requirement d checked, its task,
// whose scope and done criteria are the requirement's as given, and the
// control applied naming the requirement.
func registerRequirementAndTask(s *core.Snapshot, p *core.Plan, d CheckData) {
	req := d.Request
	spec := req.Spec
	id := RequirementID(req.Control)
	p.Ledger = []port.LedgerWrite{port.CreateItems{
		Project: s.Project,
		Tasks: []port.NewTask{{
			Ref: "task", Title: taskTitle(spec.Statement), Origin: port.Origin{Requirement: id}, Scope: spec.Statement,
			DoneCriteria: spec.CompletionCriteria, TargetBranch: d.TargetBranch,
		}},
		By: port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "requirement checked"},
	}}
	p.Flow = []core.FlowWrite{
		core.RequirementWrite{Requirement: id, Spec: &spec, Words: req.Words, Control: req.Control, Conversation: req.Conversation},
		core.ControlResultWrite{Control: req.Control, Reply: flow.ControlReply{
			Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: id},
		}},
	}
}

// taskTitle returns the first line of statement that has text, trimmed and
// cut to maxTitle characters, or untitledTask when statement has no text.
func taskTitle(statement string) string {
	line := strings.TrimSpace(statement)
	if i := strings.IndexAny(line, "\r\n"); i >= 0 {
		line = strings.TrimSpace(line[:i])
	}
	if r := []rune(line); len(r) > maxTitle {
		line = strings.TrimSpace(string(r[:maxTitle]))
	}
	if line == "" {
		return untitledTask
	}
	return line
}

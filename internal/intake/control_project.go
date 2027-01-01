package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// controlOperation declares the operation of the control tool id: POST at the
// catalogue's path, exported to mcpServer only, idempotent, destructive when
// the catalogue says the control cannot be undone, with the failures of an
// assistant tool. what says what the control does; the description adds what
// every control tool has in common.
func controlOperation[In, Out any](id, summary, what string) speedhttp.Operation[In, Out] {
	spec, ok := controlByID(id)
	if !ok {
		panic(fmt.Sprintf("intake: control %q is not in the catalogue", id))
	}
	responses := speedhttp.Failures(toolFailures(AudienceAssistant), speedhttp.Response{
		Status:      http.StatusOK,
		Description: "The control's outcome.",
		Body:        &speedhttp.Body{MediaType: "application/json", Structure: reflect.TypeFor[Out]()},
	})
	readOnly, idempotent, destructive := false, true, !spec.Undoable
	return speedhttp.NewOperation[In, Out](
		id, http.MethodPost, controlPath(id), summary, controlDescription(what, spec.Undoable),
		&speedhttp.RequestBody{MediaType: "application/json", Required: true},
		responses,
		speedhttp.ExportTool(speedhttp.Tool{
			Servers:     []string{mcpServer},
			ReadOnly:    &readOnly,
			Destructive: &destructive,
			Idempotent:  &idempotent,
		}),
	)
}

func controlDescription(what string, undoable bool) string {
	var b strings.Builder
	b.WriteString(what)
	b.WriteString(" The control is recorded in the conversation with the user's words and then handed over.")
	b.WriteString(" `key` is yours to choose: give a new key to every control, and repeat the same key to retry a call that failed or got no answer; the same key never takes effect twice.")
	if undoable {
		b.WriteString(" This control can be undone.")
	} else {
		b.WriteString(" This control cannot be undone: ask the user before calling it.")
	}
	b.WriteString(" The outcome is `applied`, `not-applied` with a reason, or `pending`; `pending` means the result comes later and is found by the key.")
	return b.String()
}

// controlRun records the control id in the caller's conversation and forwards
// it through d.Runner with Keyed set; invoke is the call of the FlowControls
// method.
func controlRun(ctx context.Context, d controlDeps, c Caller, key, id, target string, invoke func(ctx context.Context, o ControlOrigin) (ControlReply, error)) (controlRecord, error) {
	return d.Runner.run(ctx, c, controlCall{Key: key, Control: id, Target: target, Keyed: true, Invoke: invoke})
}

func controlInvalid(field, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrInvalidRequest, field, fmt.Sprintf(format, args...))
}

func controlParseID[T ids.ID](field, s string) (T, error) {
	id, err := ids.Parse[T](s)
	if err != nil {
		return "", controlInvalid(field, "%v", err)
	}
	return id, nil
}

type registerProjectIn struct {
	Key       string `json:"key" description:"Your key for this control."`
	Directory string `json:"directory" description:"Absolute path of the project's directory on the host."`
}

type registerProjectOut struct {
	Key     string         `json:"key"`
	Entry   EntryNo        `json:"entry"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason,omitempty"`
	Project ids.ProjectID  `json:"project,omitempty"`
	Remote  string         `json:"remote,omitempty"`
}

type setPolicyIn struct {
	Key        string          `json:"key" description:"Your key for this control."`
	Project    string          `json:"project" description:"Identifier of the project."`
	Parameters json.RawMessage `json:"parameters" description:"The policy parameters to set, a JSON object passed on as it is; the query tools tell which parameters exist and their current values."`
}

type setPolicyOut struct {
	Key                string         `json:"key"`
	Entry              EntryNo        `json:"entry"`
	Outcome            ControlOutcome `json:"outcome"`
	Reason             string         `json:"reason,omitempty"`
	MissingCredentials []string       `json:"missingCredentials,omitempty"`
}

type submitRequirementIn struct {
	Key                string `json:"key" description:"Your key for this control."`
	Project            string `json:"project,omitempty" description:"Identifier of the project; a project assistant's own project when omitted, required for the global assistant."`
	Statement          string `json:"statement" description:"The requirement as it is to be worked on."`
	DesignDocument     string `json:"designDocument,omitempty" description:"Design document the requirement refers to."`
	TargetBranch       string `json:"targetBranch,omitempty" description:"Branch the work is to land on."`
	CompletionCriteria string `json:"completionCriteria,omitempty" description:"When the requirement counts as done."`
}

type submitRequirementOut struct {
	Key         string            `json:"key"`
	Entry       EntryNo           `json:"entry"`
	Outcome     ControlOutcome    `json:"outcome"`
	Reason      string            `json:"reason,omitempty"`
	Requirement ids.RequirementID `json:"requirement,omitempty"`
}

type withdrawRequirementIn struct {
	Key         string `json:"key" description:"Your key for this control."`
	Requirement string `json:"requirement" description:"Identifier of the requirement."`
}

type withdrawRequirementOut struct {
	Key     string         `json:"key"`
	Entry   EntryNo        `json:"entry"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason,omitempty"`
}

func registerProjectTool(d controlDeps) tool {
	const id = controlIDRegisterProject
	op := controlOperation[registerProjectIn, registerProjectOut](id, "Register a project",
		"Registers a project by its directory on the host.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in registerProjectIn) (registerProjectOut, error) {
		if !filepath.IsAbs(in.Directory) {
			return registerProjectOut{}, controlInvalid("directory", "must be an absolute path")
		}
		var reply ProjectRegistration
		rec, err := controlRun(ctx, d, c, in.Key, id, in.Directory, func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
			var ferr error
			reply, ferr = d.Flow.RegisterProject(ctx, o, in.Directory)
			return reply.ControlReply, ferr
		})
		if err != nil {
			return registerProjectOut{}, err
		}
		return registerProjectOut{
			Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason,
			Project: reply.Project, Remote: reply.Remote,
		}, nil
	})
}

func setPolicyTool(d controlDeps) tool {
	const id = controlIDSetPolicy
	op := controlOperation[setPolicyIn, setPolicyOut](id, "Set policy parameters",
		"Changes a project's policy parameters and its merge train parameters; the parameters not named stay as they are.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in setPolicyIn) (setPolicyOut, error) {
		project, err := controlParseID[ids.ProjectID]("project", in.Project)
		if err != nil {
			return setPolicyOut{}, err
		}
		if !controlIsJSONObject(in.Parameters) {
			return setPolicyOut{}, controlInvalid("parameters", "must be a JSON object")
		}
		var reply PolicySet
		rec, err := controlRun(ctx, d, c, in.Key, id, string(project), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
			var ferr error
			reply, ferr = d.Flow.SetPolicy(ctx, o, project, in.Parameters)
			return reply.ControlReply, ferr
		})
		if err != nil {
			return setPolicyOut{}, err
		}
		return setPolicyOut{
			Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason,
			MissingCredentials: reply.MissingCredentials,
		}, nil
	})
}

// controlIsJSONObject reports whether raw is one valid JSON object.
func controlIsJSONObject(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && raw[0] == '{' && json.Valid(raw)
}

func submitRequirementTool(d controlDeps) tool {
	const id = controlIDSubmitRequirement
	op := controlOperation[submitRequirementIn, submitRequirementOut](id, "Submit a requirement",
		"Submits a requirement to a project. The user's words are attached by the system; do not paste them into the statement.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in submitRequirementIn) (submitRequirementOut, error) {
		project := c.Project
		if in.Project != "" {
			var err error
			if project, err = controlParseID[ids.ProjectID]("project", in.Project); err != nil {
				return submitRequirementOut{}, err
			}
		}
		if project == "" {
			return submitRequirementOut{}, controlInvalid("project", "required for the global assistant")
		}
		if strings.TrimSpace(in.Statement) == "" {
			return submitRequirementOut{}, controlInvalid("statement", "must not be blank")
		}
		req := RequirementSubmission{
			Project:            project,
			Statement:          in.Statement,
			DesignDocument:     in.DesignDocument,
			TargetBranch:       in.TargetBranch,
			CompletionCriteria: in.CompletionCriteria,
		}
		var reply RequirementSubmitted
		rec, err := controlRun(ctx, d, c, in.Key, id, string(project), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
			var ferr error
			reply, ferr = d.Flow.SubmitRequirement(ctx, o, req)
			return reply.ControlReply, ferr
		})
		if err != nil {
			return submitRequirementOut{}, err
		}
		return submitRequirementOut{
			Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason,
			Requirement: reply.Requirement,
		}, nil
	})
}

func withdrawRequirementTool(d controlDeps) tool {
	const id = controlIDWithdrawRequirement
	op := controlOperation[withdrawRequirementIn, withdrawRequirementOut](id, "Withdraw a requirement",
		"Withdraws a requirement: its unfinished units are cancelled and cleaned up.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in withdrawRequirementIn) (withdrawRequirementOut, error) {
		req, err := controlParseID[ids.RequirementID]("requirement", in.Requirement)
		if err != nil {
			return withdrawRequirementOut{}, err
		}
		rec, err := controlRun(ctx, d, c, in.Key, id, string(req), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
			return d.Flow.WithdrawRequirement(ctx, o, req)
		})
		if err != nil {
			return withdrawRequirementOut{}, err
		}
		return withdrawRequirementOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
	})
}

// controlProjectTools returns the tools of the project and requirement
// controls.
func controlProjectTools(d controlDeps) []tool {
	return []tool{
		registerProjectTool(d),
		setPolicyTool(d),
		submitRequirementTool(d),
		withdrawRequirementTool(d),
	}
}

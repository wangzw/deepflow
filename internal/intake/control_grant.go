package intake

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// controlGrantIn is the terms of a grant as the assistant states them.
type controlGrantIn struct {
	Scope        string     `json:"scope" description:"What the grant allows."`
	Until        *time.Time `json:"until,omitempty" description:"When the grant ends, RFC 3339. Give this or untilRevoked, not both."`
	UntilRevoked bool       `json:"untilRevoked,omitempty" description:"True when the grant lasts until it is revoked. Give this or until, not both."`
	Credentials  []string   `json:"credentials,omitempty" description:"Names of the credentials the grant lets the work use."`
}

// controlGrantTerms checks the shape of g, which is named field in errors, and
// returns the terms: a scope, and exactly one of a non-zero until and
// untilRevoked. Whether the period lies in the future and whether the
// credential names are usable are flow's checks.
func controlGrantTerms(field string, g controlGrantIn) (grantTerms, error) {
	if strings.TrimSpace(g.Scope) == "" {
		return grantTerms{}, controlInvalid(field+".scope", "must not be blank")
	}
	if (g.Until == nil) == !g.UntilRevoked {
		return grantTerms{}, controlInvalid(field+".until", "give exactly one of until and untilRevoked")
	}
	if g.Until != nil && g.Until.IsZero() {
		return grantTerms{}, controlInvalid(field+".until", "must not be the zero time")
	}
	return grantTerms{
		Scope:        g.Scope,
		Until:        g.Until,
		UntilRevoked: g.UntilRevoked,
		Credentials:  slices.Clone(g.Credentials),
	}, nil
}

type answerPendingIn struct {
	Key     string          `json:"key" description:"Your key for this control."`
	Pending string          `json:"pending" description:"Identifier of the pending item."`
	Choice  string          `json:"choice,omitempty" description:"The option the user chose. Give choice, content or both."`
	Content string          `json:"content,omitempty" description:"The user's answer in words. Give choice, content or both."`
	Grant   *controlGrantIn `json:"grant,omitempty" description:"A grant the user gives along with the answer."`
}

type answerPendingOut struct {
	Key                string         `json:"key"`
	Entry              EntryNo        `json:"entry"`
	Outcome            ControlOutcome `json:"outcome"`
	Reason             string         `json:"reason,omitempty"`
	EarlierAnswer      string         `json:"earlierAnswer,omitempty"`
	Grant              string         `json:"grant,omitempty"`
	MissingCredentials []string       `json:"missingCredentials,omitempty"`
}

type giveGrantIn struct {
	Key          string     `json:"key" description:"Your key for this control."`
	Project      string     `json:"project" description:"Identifier of the project the grant is for."`
	Scope        string     `json:"scope" description:"What the grant allows."`
	Until        *time.Time `json:"until,omitempty" description:"When the grant ends, RFC 3339. Give this or untilRevoked, not both."`
	UntilRevoked bool       `json:"untilRevoked,omitempty" description:"True when the grant lasts until it is revoked. Give this or until, not both."`
	Credentials  []string   `json:"credentials,omitempty" description:"Names of the credentials the grant lets the work use."`
}

type giveGrantOut struct {
	Key                string         `json:"key"`
	Entry              EntryNo        `json:"entry"`
	Outcome            ControlOutcome `json:"outcome"`
	Reason             string         `json:"reason,omitempty"`
	Grant              string         `json:"grant,omitempty"`
	MissingCredentials []string       `json:"missingCredentials,omitempty"`
}

type revokeGrantIn struct {
	Key   string `json:"key" description:"Your key for this control."`
	Grant string `json:"grant" description:"Identifier of the grant."`
}

type revokeGrantOut struct {
	Key     string         `json:"key"`
	Entry   EntryNo        `json:"entry"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason,omitempty"`
}

type addInstructionIn struct {
	Key     string `json:"key" description:"Your key for this control."`
	Project string `json:"project" description:"Identifier of the project the instruction is for."`
}

type addInstructionOut struct {
	Key         string         `json:"key"`
	Entry       EntryNo        `json:"entry"`
	Outcome     ControlOutcome `json:"outcome"`
	Reason      string         `json:"reason,omitempty"`
	Instruction string         `json:"instruction,omitempty"`
}

type deleteInstructionIn struct {
	Key         string `json:"key" description:"Your key for this control."`
	Instruction string `json:"instruction" description:"Identifier of the instruction."`
}

type deleteInstructionOut struct {
	Key     string         `json:"key"`
	Entry   EntryNo        `json:"entry"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason,omitempty"`
}

func answerPendingTool(d controlDeps) tool {
	const id = controlIDAnswerPending
	op := controlOperation[answerPendingIn, answerPendingOut](id, "Answer a pending item",
		"Answers a pending item with the user's choice or words, and may give a grant along with the answer. An item already answered or withdrawn is not applied and the reply carries the earlier answer.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in answerPendingIn) (answerPendingOut, error) {
		pending, err := controlParseID[ids.PendingID]("pending", in.Pending)
		if err != nil {
			return answerPendingOut{}, err
		}
		if strings.TrimSpace(in.Choice) == "" && strings.TrimSpace(in.Content) == "" {
			return answerPendingOut{}, controlInvalid("choice", "give choice or content")
		}
		answer := pendingAnswer{Pending: pending, Choice: in.Choice, Content: in.Content}
		if in.Grant != nil {
			terms, terr := controlGrantTerms("grant", *in.Grant)
			if terr != nil {
				return answerPendingOut{}, terr
			}
			answer.Grant = &terms
		}
		var reply pendingAnswered
		rec, err := controlRun(ctx, d, c, in.Key, id, string(pending), func(ctx context.Context, o controlOrigin) (controlReply, error) {
			var ferr error
			reply, ferr = d.Flow.answerPending(ctx, o, answer)
			return reply.controlReply, ferr
		})
		if err != nil {
			return answerPendingOut{}, err
		}
		return answerPendingOut{
			Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason,
			EarlierAnswer: reply.EarlierAnswer, Grant: reply.Grant, MissingCredentials: reply.MissingCredentials,
		}, nil
	})
}

func giveGrantTool(d controlDeps) tool {
	const id = controlIDGiveGrant
	op := controlOperation[giveGrantIn, giveGrantOut](id, "Give a grant",
		"Gives a project a grant for actions that need the user's permission, for a period or until it is revoked. Credential names missing from the credential directory are reported, they do not make the control fail.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in giveGrantIn) (giveGrantOut, error) {
		project, err := controlParseID[ids.ProjectID]("project", in.Project)
		if err != nil {
			return giveGrantOut{}, err
		}
		terms, err := controlGrantTerms("", controlGrantIn{
			Scope: in.Scope, Until: in.Until, UntilRevoked: in.UntilRevoked, Credentials: in.Credentials,
		})
		if err != nil {
			return giveGrantOut{}, err
		}
		req := grantRequest{Project: project, grantTerms: terms}
		var reply grantGiven
		rec, err := controlRun(ctx, d, c, in.Key, id, string(project), func(ctx context.Context, o controlOrigin) (controlReply, error) {
			var ferr error
			reply, ferr = d.Flow.giveGrant(ctx, o, req)
			return reply.controlReply, ferr
		})
		if err != nil {
			return giveGrantOut{}, err
		}
		return giveGrantOut{
			Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason,
			Grant: reply.Grant, MissingCredentials: reply.MissingCredentials,
		}, nil
	})
}

func revokeGrantTool(d controlDeps) tool {
	const id = controlIDRevokeGrant
	op := controlOperation[revokeGrantIn, revokeGrantOut](id, "Revoke a grant",
		"Revokes a grant: work that relied on it is not given the permission again.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in revokeGrantIn) (revokeGrantOut, error) {
		if strings.TrimSpace(in.Grant) == "" {
			return revokeGrantOut{}, controlInvalid("grant", "must not be blank")
		}
		rec, err := controlRun(ctx, d, c, in.Key, id, in.Grant, func(ctx context.Context, o controlOrigin) (controlReply, error) {
			return d.Flow.revokeGrant(ctx, o, in.Grant)
		})
		if err != nil {
			return revokeGrantOut{}, err
		}
		return revokeGrantOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
	})
}

func addInstructionTool(d controlDeps) tool {
	const id = controlIDAddInstruction
	op := controlOperation[addInstructionIn, addInstructionOut](id, "Add a project instruction",
		"Adds an instruction of the user to a project. The instruction is stored in the user's own words, which the system attaches.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in addInstructionIn) (addInstructionOut, error) {
		project, err := controlParseID[ids.ProjectID]("project", in.Project)
		if err != nil {
			return addInstructionOut{}, err
		}
		var reply instructionAdded
		rec, err := controlRun(ctx, d, c, in.Key, id, string(project), func(ctx context.Context, o controlOrigin) (controlReply, error) {
			var ferr error
			reply, ferr = d.Flow.addInstruction(ctx, o, project)
			return reply.controlReply, ferr
		})
		if err != nil {
			return addInstructionOut{}, err
		}
		return addInstructionOut{
			Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason,
			Instruction: reply.Instruction,
		}, nil
	})
}

func deleteInstructionTool(d controlDeps) tool {
	const id = controlIDDeleteInstruction
	op := controlOperation[deleteInstructionIn, deleteInstructionOut](id, "Delete a project instruction",
		"Deletes an instruction of a project.")
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in deleteInstructionIn) (deleteInstructionOut, error) {
		if strings.TrimSpace(in.Instruction) == "" {
			return deleteInstructionOut{}, controlInvalid("instruction", "must not be blank")
		}
		rec, err := controlRun(ctx, d, c, in.Key, id, in.Instruction, func(ctx context.Context, o controlOrigin) (controlReply, error) {
			return d.Flow.deleteInstruction(ctx, o, in.Instruction)
		})
		if err != nil {
			return deleteInstructionOut{}, err
		}
		return deleteInstructionOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
	})
}

// controlGrantTools returns the tools of the pending-item, grant and
// instruction controls.
func controlGrantTools(d controlDeps) []tool {
	return []tool{
		answerPendingTool(d),
		giveGrantTool(d),
		revokeGrantTool(d),
		addInstructionTool(d),
		deleteInstructionTool(d),
	}
}

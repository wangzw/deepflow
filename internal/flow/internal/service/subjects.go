package service

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// subject is what a call decides about the objects its control names: the
// project whose processing line gets the input, empty for the service-level
// line, or the reason the control is refused.
type subject struct {
	project ids.ProjectID
	refusal string
}

func refused(project ids.ProjectID, format string, args ...any) subject {
	return subject{project: project, refusal: fmt.Sprintf(format, args...)}
}

// subjectOf reads in one read-only transaction whether each object c names
// exists and which line gets c's input; the project of that line must be
// registered. It decides existence only, never whether the control can
// apply, which is the line's rule.
func (s *Service) subjectOf(ctx context.Context, c flow.Control) (subject, error) {
	var sub subject
	err := dbtx.ReadOnly(ctx, s.db, nil, func(tx *gorm.DB) error {
		r := reader{s: s, ctx: ctx, tx: tx}
		var err error
		if sub, err = r.subject(c); err != nil || sub.refusal != "" || sub.project == "" {
			return err
		}
		policies, err := s.store.Policies(ctx, tx, []ids.ProjectID{sub.project})
		if err == nil && len(policies) == 0 {
			sub = refused("", "project %s is not registered", sub.project)
		}
		return err
	})
	return sub, err
}

type reader struct {
	s   *Service
	ctx context.Context
	tx  *gorm.DB
}

func (r reader) subject(c flow.Control) (subject, error) {
	switch c := c.(type) {
	case flow.SubmitRequirement:
		return subject{project: c.Project}, nil
	case flow.GiveGrant:
		return subject{project: c.Project}, nil
	case flow.AddInstruction:
		return subject{project: c.Project}, nil
	case flow.PauseProject:
		return subject{project: c.Project}, nil
	case flow.ResumeProject:
		return subject{project: c.Project}, nil
	case flow.SetPolicy:
		return subject{project: c.Project}, nil
	case flow.WithdrawRequirement:
		return r.requirement(c.Requirement)
	case flow.AnswerPending:
		return r.pending(c.Pending)
	case flow.RevokeGrant:
		return r.grant(c.Grant)
	case flow.DeleteInstruction:
		return r.instruction(c.Instruction)
	case flow.TellSession:
		return r.managedSession(c.Session, "intake delivers words to it")
	case flow.DiscardSession:
		return r.managedSession(c.Session, "discard its conversation to end it")
	case flow.HoldItem:
		return r.item(c.Item, "")
	case flow.ReleaseHold:
		return r.item(c.Item, "")
	case flow.HaltUnit:
		return r.item(c.Unit, port.ItemKindUnit)
	case flow.AlightUnit:
		return r.item(c.Unit, port.ItemKindUnit)
	case flow.SetPriority:
		return r.item(c.Unit, port.ItemKindUnit)
	case flow.ChangeDependency:
		return r.dependencies(c)
	case flow.CancelUnit:
		return r.item(c.Unit, port.ItemKindUnit)
	case flow.ReopenTask:
		return r.item(c.Task, port.ItemKindTask)
	case flow.Retry:
		return r.retry(c.Target)
	case flow.InterruptRun:
		return r.run(c.Run)
	case flow.TerminateRun:
		return r.run(c.Run)
	case flow.DiscardConversation:
		return r.conversation(c)
	case flow.CorrectLedger:
		if c.Event != "" {
			return r.event(c.Event)
		}
		return r.decision(c.Decision)
	case flow.DeleteEvent:
		return r.event(c.Event)
	}
	return subject{}, nil
}

func (r reader) requirement(id ids.RequirementID) (subject, error) {
	found, err := r.s.store.Requirements(r.ctx, r.tx, store.RequirementFilter{IDs: []ids.RequirementID{id}})
	if err != nil || len(found) == 0 {
		return refused("", "requirement %s does not exist", id), err
	}
	return subject{project: found[0].Project}, nil
}

// grant gives the project that holds the grant, so that the input reaches
// only that project's line and the line never acts on another project's
// grant. instruction does the same for an instruction.
func (r reader) grant(id flow.GrantID) (subject, error) {
	found, err := r.s.store.Grants(r.ctx, r.tx, store.GrantFilter{IDs: []string{string(id)}})
	if err != nil || len(found) == 0 {
		return refused("", "grant %s does not exist", id), err
	}
	return subject{project: found[0].Project}, nil
}

func (r reader) instruction(id flow.InstructionID) (subject, error) {
	found, err := r.s.store.Directives(r.ctx, r.tx, store.DirectiveFilter{IDs: []string{string(id)}, IncludeDeleted: true})
	if err != nil || len(found) == 0 {
		return refused("", "instruction %s does not exist", id), err
	}
	return subject{project: found[0].Project}, nil
}

func (r reader) pending(id ids.PendingID) (subject, error) {
	p, err := r.s.ledger.Pending(r.ctx, r.tx, id)
	if notFound(err, port.RecordKindPending) {
		return refused("", "pending item %s does not exist", id), nil
	}
	return subject{project: p.Subject.Project}, err
}

func (r reader) event(id ids.EventID) (subject, error) {
	item, err := r.s.ledger.EventItem(r.ctx, r.tx, id)
	if notFound(err, port.RecordKindEvent) {
		return refused("", "event %s does not exist", id), nil
	}
	return subject{project: item.Project}, err
}

func (r reader) decision(id ids.DecisionID) (subject, error) {
	project, _, err := r.s.ledger.DecisionSubject(r.ctx, r.tx, id)
	if notFound(err, port.RecordKindDecision) {
		return refused("", "decision %s does not exist", id), nil
	}
	return subject{project: project}, err
}

func notFound(err error, kind port.RecordKind) bool {
	var nf *port.NotFoundError
	return errors.As(err, &nf) && nf.Kind == kind
}

// item refuses an item the ledger lacks, or one that is not of kind when
// kind is set.
func (r reader) item(id ids.ItemID, kind port.ItemKind) (subject, error) {
	infos, err := r.s.ledger.Items(r.ctx, r.tx, []ids.ItemID{id})
	if err != nil {
		return subject{}, err
	}
	i := slices.IndexFunc(infos, func(info port.ItemInfo) bool { return info.ID == id })
	switch {
	case i < 0:
		return refused("", "item %s does not exist", id), nil
	case kind != "" && infos[i].Kind != kind:
		return refused(infos[i].Project, "item %s is not a %s", id, kind), nil
	}
	return subject{project: infos[i].Project}, nil
}

// dependencies refuses a change of the dependencies of a unit that does not
// exist, or one adding a dependency on an item that does not exist.
func (r reader) dependencies(c flow.ChangeDependency) (subject, error) {
	sub, err := r.item(c.Unit, port.ItemKindUnit)
	for _, d := range c.Add {
		if err != nil || sub.refusal != "" {
			break
		}
		var on subject
		if on, err = r.item(d.On, ""); on.refusal != "" {
			sub.refusal = on.refusal
		}
	}
	return sub, err
}

// session reads a session; its line is its owner's project, the
// service-level line for an assistant session.
func (r reader) session(id ids.SessionID) (port.SessionInfo, subject, error) {
	info, err := r.s.agent.Session(r.ctx, r.tx, id)
	if errors.Is(err, port.ErrUnknownSession) {
		return info, refused("", "session %s does not exist", id), nil
	}
	return info, subject{project: lineOf(info.Kind, info.Owner)}, err
}

func lineOf(kind port.SessionKind, owner port.Owner) ids.ProjectID {
	if kind == port.SessionKindAssistant {
		return ""
	}
	return owner.Project
}

// managedSession refuses an assistant session, saying what reaches it
// instead.
func (r reader) managedSession(id ids.SessionID, instead string) (subject, error) {
	info, sub, err := r.session(id)
	if err == nil && sub.refusal == "" && info.Kind == port.SessionKindAssistant {
		sub = refused("", "session %s is an assistant session; %s", id, instead)
	}
	return sub, err
}

func (r reader) run(id ids.RunID) (subject, error) {
	info, err := r.s.agent.Run(r.ctx, r.tx, id)
	if errors.Is(err, port.ErrUnknownRun) {
		return refused("", "run %s does not exist", id), nil
	}
	return subject{project: lineOf(info.Kind, info.Owner)}, err
}

// retry refuses what only a line of a project can retry: an assistant
// session and an action of no project. Their stalls are resolved by
// discarding the conversation, or by interrupting or terminating the run.
func (r reader) retry(t flow.RetryTarget) (subject, error) {
	switch {
	case t.Action != "":
		a, err := r.s.store.Action(r.ctx, r.tx, t.Action)
		if errors.Is(err, store.ErrNotFound) {
			return refused("", "action %s does not exist", t.Action), nil
		}
		if err == nil && a.Project == "" {
			return refused("", "action %s belongs to no project; a retry reaches only an action of a project", t.Action), nil
		}
		return subject{project: a.Project}, err
	case t.Session != "":
		info, sub, err := r.session(t.Session)
		if err == nil && sub.refusal == "" && info.Kind == port.SessionKindAssistant {
			sub = refused("", "session %s is an assistant session; its stalls are resolved by discarding its conversation, "+
				"or by interrupting or terminating its run", t.Session)
		}
		return sub, err
	}
	return subject{project: t.Dispatch}, nil
}

// conversation refuses a session that is not the assistant session of the
// conversation discarded.
func (r reader) conversation(c flow.DiscardConversation) (subject, error) {
	info, sub, err := r.session(c.Session)
	if err != nil || sub.refusal != "" {
		return sub, err
	}
	if info.Kind != port.SessionKindAssistant || info.Owner.Conversation != c.Conversation {
		return refused("", "session %s is not the assistant session of conversation %s", c.Session, c.Conversation), nil
	}
	return subject{}, nil
}

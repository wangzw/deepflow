package assembly

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/intake"
)

var (
	errUnknownKind    = errors.New("unknown entry kind")
	errUnknownValue   = errors.New("unknown enumerated value")
	errMissingMembers = errors.New("entry lacks the fields of its kind")
)

type conversations struct {
	changeseq.Waiter
	intake intake.Conversations
}

func newConversations(c intake.Conversations) dashboard.Conversations {
	return conversations{Waiter: c, intake: c}
}

func (a conversations) Create(ctx context.Context, req dashboard.CreateRequest) (ids.ConversationID, error) {
	id, err := a.intake.Create(ctx, intake.CreateRequest{Key: req.Key, Project: req.Project})
	if err != nil {
		return "", conversationError("create conversation", err)
	}
	return id, nil
}

func (a conversations) List(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.ConversationSummary, error) {
	list, err := a.intake.List(ctx, tx, project)
	if err != nil {
		return nil, conversationError("list conversations", err)
	}
	out := make([]dashboard.ConversationSummary, 0, len(list))
	for _, s := range list {
		state, ok := conversationState(s.State)
		if !ok {
			return nil, failure("intake", "list conversations", errUnknownValue)
		}
		var stop *dashboard.StopReason
		if s.Stop != "" {
			reason, ok := stopReason(s.Stop)
			if !ok {
				return nil, failure("intake", "list conversations", errUnknownValue)
			}
			stop = &reason
		}
		out = append(out, dashboard.ConversationSummary{
			ID: s.ID, Project: s.Project, Title: s.Title, State: state, Starting: s.Starting,
			Stop: stop, CreatedAt: s.CreatedAt, ActiveAt: s.ActiveAt,
		})
	}
	return out, nil
}

func (a conversations) ReadEntries(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, r dashboard.EntryRange) (dashboard.EntryPage, error) {
	req := intake.EntryRange{Tail: r.Tail, Before: intake.EntryNo(r.Before), After: intake.EntryNo(r.After), Limit: r.Limit}
	if r.Reread != nil {
		req.Reread = make([]intake.EntryNo, len(r.Reread))
		for i, no := range r.Reread {
			req.Reread[i] = intake.EntryNo(no)
		}
	}
	page, err := a.intake.ReadEntries(ctx, tx, conv, req)
	if err != nil {
		return dashboard.EntryPage{}, conversationError("read entries", err)
	}
	entries := make([]dashboard.Entry, 0, len(page.Entries))
	for _, e := range page.Entries {
		converted, err := entry(e)
		if err != nil {
			return dashboard.EntryPage{}, failure("intake", "read entries", err)
		}
		entries = append(entries, converted)
	}
	return dashboard.EntryPage{Entries: entries, Earlier: page.Earlier}, nil
}

func (a conversations) ReadLive(ctx context.Context, conv ids.ConversationID, from dashboard.LivePosition) (dashboard.LiveReply, error) {
	live, err := a.intake.ReadLive(ctx, conv, intake.LivePosition{Run: from.Run, From: from.From})
	if err != nil {
		return dashboard.LiveReply{}, conversationError("read live reply", err)
	}
	return dashboard.LiveReply{Run: live.Run, From: live.From, Text: live.Text}, nil
}

func (a conversations) Say(ctx context.Context, req dashboard.SayRequest) (dashboard.Entry, error) {
	e, err := a.intake.Say(ctx, intake.SayRequest{Conversation: req.Conversation, Key: req.Key, Text: req.Text})
	if err != nil {
		return dashboard.Entry{}, conversationError("say", err)
	}
	out, err := entry(e)
	if err != nil {
		return dashboard.Entry{}, failure("intake", "say", err)
	}
	return out, nil
}

func (a conversations) Discard(ctx context.Context, conv ids.ConversationID, key ids.IdempotencyKey) (dashboard.ConversationState, error) {
	state, err := a.intake.Discard(ctx, conv, key)
	if err != nil {
		return "", conversationError("discard conversation", err)
	}
	out, ok := conversationState(state)
	if !ok {
		return "", failure("intake", "discard conversation", errUnknownValue)
	}
	return out, nil
}

// conversationError turns an error of intake.Conversations into dashboard's
// sentinel for it, or a failure of op.
func conversationError(op string, err error) error {
	switch {
	case errors.Is(err, intake.ErrConversationNotFound):
		return mapped(dashboard.ErrConversationNotFound, err)
	case errors.Is(err, intake.ErrConversationDiscarded):
		return mapped(dashboard.ErrConversationDiscarded, err)
	case errors.Is(err, intake.ErrProjectNotRegistered):
		return mapped(dashboard.ErrProjectNotRegistered, err)
	case errors.Is(err, intake.ErrInvalidRequest):
		return invalid(err)
	}
	return failure("intake", op, err)
}

func entry(e intake.Entry) (dashboard.Entry, error) {
	out := dashboard.Entry{No: dashboard.EntryNo(e.No), Time: e.Time, Text: e.Text, Settled: e.Settled}
	switch e.Kind {
	case intake.EntryUser:
		if e.User == nil {
			return dashboard.Entry{}, errMissingMembers
		}
		delivery, ok := delivery(e.User.Delivery)
		if !ok {
			return dashboard.Entry{}, errUnknownValue
		}
		out.Kind = dashboard.EntryUser
		out.User = &dashboard.UserWords{Key: e.User.Key, Delivery: delivery, FromConversation: e.User.FromConversation}
	case intake.EntryReply:
		if e.Reply == nil {
			return dashboard.Entry{}, errMissingMembers
		}
		out.Kind = dashboard.EntryReply
		out.Reply = &dashboard.ReplyRun{Run: e.Reply.Run}
	case intake.EntryControl:
		if e.Control == nil {
			return dashboard.Entry{}, errMissingMembers
		}
		outcome, ok := controlOutcome(e.Control.Outcome)
		if !ok {
			return dashboard.Entry{}, errUnknownValue
		}
		out.Kind = dashboard.EntryControl
		out.Control = &dashboard.Control{
			Key: e.Control.Key, Control: e.Control.Control, Target: e.Control.Target,
			Words: e.Control.Words, Outcome: outcome, Reason: e.Control.Reason,
		}
	case intake.EntryTell:
		if e.Tell == nil {
			return dashboard.Entry{}, errMissingMembers
		}
		outcome, ok := tellOutcome(e.Tell.Outcome)
		if !ok {
			return dashboard.Entry{}, errUnknownValue
		}
		out.Kind = dashboard.EntryTell
		out.Tell = &dashboard.Tell{Key: e.Tell.Key, Session: e.Tell.Session, Outcome: outcome, Reason: e.Tell.Reason}
	case intake.EntryAnswer:
		if e.Answer == nil {
			return dashboard.Entry{}, errMissingMembers
		}
		out.Kind = dashboard.EntryAnswer
		out.Answer = &dashboard.Answer{
			Session: e.Answer.Session, Item: e.Answer.Item,
			Answers: dashboard.EntryNo(e.Answer.Answers), Question: e.Answer.Question,
		}
	default:
		return dashboard.Entry{}, errUnknownKind
	}
	return out, nil
}

func delivery(d intake.Delivery) (dashboard.Delivery, bool) {
	switch d {
	case intake.DeliveryReceived:
		return dashboard.DeliveryReceived, true
	case intake.DeliveryDelivered:
		return dashboard.DeliveryDelivered, true
	case intake.DeliveryNextReply:
		return dashboard.DeliveryNextReply, true
	}
	return "", false
}

func controlOutcome(o intake.ControlOutcome) (dashboard.ControlOutcome, bool) {
	switch o {
	case intake.ControlPending:
		return dashboard.ControlPending, true
	case intake.ControlApplied:
		return dashboard.ControlApplied, true
	case intake.ControlNotApplied:
		return dashboard.ControlNotApplied, true
	}
	return "", false
}

func tellOutcome(o intake.TellOutcome) (dashboard.TellOutcome, bool) {
	switch o {
	case intake.TellDelivered:
		return dashboard.TellDelivered, true
	case intake.TellHandedToEngine:
		return dashboard.TellHandedToEngine, true
	case intake.TellEnded:
		return dashboard.TellEnded, true
	}
	return "", false
}

func conversationState(s intake.ConversationState) (dashboard.ConversationState, bool) {
	switch s {
	case intake.StateIdle:
		return dashboard.StateIdle, true
	case intake.StateReplying:
		return dashboard.StateReplying, true
	case intake.StateRetrying:
		return dashboard.StateRetrying, true
	case intake.StateStopped:
		return dashboard.StateStopped, true
	case intake.StateDiscarding:
		return dashboard.StateDiscarding, true
	case intake.StateDiscarded:
		return dashboard.StateDiscarded, true
	}
	return "", false
}

func stopReason(r intake.StopReason) (dashboard.StopReason, bool) {
	switch r {
	case intake.StopLimit:
		return dashboard.StopLimit, true
	case intake.StopByUser:
		return dashboard.StopByUser, true
	case intake.StopLoginExpired:
		return dashboard.StopLoginExpired, true
	case intake.StopRateLimited:
		return dashboard.StopRateLimited, true
	}
	return "", false
}

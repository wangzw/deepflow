package assembly

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/intake"
)

// flowEngine implements intake's ports over flow's policies, stalls, project
// states and the discard of a conversation.
type flowEngine struct {
	svc  flow.Service
	runs agent.RecordReads
}

func newAssistantFlow(s flow.Service, r agent.RecordReads) intake.AssistantFlow {
	return flowEngine{svc: s, runs: r}
}

func newDiscardFlow(s flow.Service) intake.DiscardFlow { return flowEngine{svc: s} }

func newQueryFlowOverview(s flow.Service) intake.QueryFlowOverview { return flowEngine{svc: s} }

func (a flowEngine) AssistantPolicy(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (intake.AssistantPolicy, error) {
	p, err := a.svc.AssistantPolicy(ctx, tx, project)
	if err != nil {
		return intake.AssistantPolicy{}, failure("flow", "read assistant policy", err)
	}
	return intake.AssistantPolicy{Limit: p.Limit, Image: p.Image}, nil
}

func (a flowEngine) ProposeStuck(ctx context.Context, s intake.StuckAssistant) (ids.RunID, error) {
	return a.stall(ctx, s, "propose stall", a.svc.ProposeStall)
}

func (a flowEngine) ClearStuck(ctx context.Context, s intake.StuckAssistant) error {
	_, err := a.stall(ctx, s, "clear stall", a.svc.ClearStall)
	return err
}

// stall calls flow with the run of s or, when s names none, with the latest
// run agent recorded for the session of s, and returns the run it called
// flow with.
func (a flowEngine) stall(ctx context.Context, s intake.StuckAssistant, op string, call func(context.Context, ids.RunID, flow.Situation) error) (ids.RunID, error) {
	run := s.Run
	if run == "" {
		var err error
		if run, err = a.latestRun(ctx, s.Session); err != nil {
			return "", err
		}
	}
	if err := call(ctx, run, flow.SituationAssistantInvalid); err != nil {
		return "", failure("flow", op, err)
	}
	return run, nil
}

func (a flowEngine) latestRun(ctx context.Context, session ids.SessionID) (ids.RunID, error) {
	if session != "" {
		runs, err := a.runs.Runs(ctx, nil, agent.RunQuery{Sessions: []ids.SessionID{session}, Running: true, Ended: true})
		if err != nil {
			return "", failure("agent", "read runs", err)
		}
		if len(runs) > 0 {
			return runs[len(runs)-1].ID, nil
		}
	}
	return "", fmt.Errorf("intake: agent has no run of session %q", session)
}

// DiscardConversation returns nil for a discard flow did not apply: flow
// recorded it under key, so repeating it cannot change it.
func (a flowEngine) DiscardConversation(ctx context.Context, conv ids.ConversationID, session ids.SessionID, key ids.IdempotencyKey) error {
	reply, err := callFlow(ctx, a.svc, flow.ControlRequest{
		ID: key, Control: flow.DiscardConversation{Conversation: conv, Session: session},
	})
	if err != nil {
		return err
	}
	if reply.Outcome == flow.OutcomeNotApplied {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelInfo, "intake: flow did not apply the discard of a conversation",
			slog.String("conversation", string(conv)), slog.String("session", string(session)), slog.String("reason", reply.Reason))
	}
	return nil
}

// Dispatch gives one entry per project: flow keeps stops of dispatch per
// project only.
func (a flowEngine) Dispatch(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]intake.QueryDispatch, error) {
	views, err := a.svc.Projects(ctx, tx, project)
	if err != nil {
		return nil, failure("flow", "read projects", err)
	}
	out := make([]intake.QueryDispatch, len(views))
	for i, v := range views {
		out[i].Project = v.Project
		for _, s := range v.DispatchStops {
			if s.End != nil {
				continue
			}
			if !out[i].Stopped || s.Since.Before(out[i].Since) {
				out[i].Since = s.Since
			}
			out[i].Stopped = true
			out[i].Reasons = append(out[i].Reasons, string(s.Reason))
		}
	}
	return out, nil
}

// callFlow calls the control of req and checks flow's reply against its
// kind.
func callFlow(ctx context.Context, c flow.Controls, req flow.ControlRequest) (flow.ControlReply, error) {
	reply, err := c.Call(ctx, req)
	if err != nil {
		return flow.ControlReply{}, failure("flow", "call control", err)
	}
	if err := reply.Validate(req.Control.Kind()); err != nil {
		return flow.ControlReply{}, failure("flow", "check control reply", err)
	}
	return reply, nil
}

// flowStreams implements intake's ports over flow's control-record and
// reply streams. The reads that keep part of the control-record stream scan
// until they have limit records or reach the end of their range, and report
// the last record scanned, so a short page means nothing more is kept before
// the tail.
type flowStreams struct {
	changeseq.Waiter
	ctl flow.Controls
}

func newTellFlow(s flow.Service) intake.TellFlow { return flowStreams{Waiter: s, ctl: s} }

func newControlResultFeed(s flow.Service) intake.ControlResultFeed {
	return flowStreams{Waiter: s, ctl: s}
}

func newDigestControls(s flow.Service) intake.DigestControls { return flowStreams{Waiter: s, ctl: s} }

// Tell reports a tell flow did not apply as an unknown session, the one
// refusal of a tell.
func (a flowStreams) Tell(ctx context.Context, req intake.TellFlowRequest) (intake.TellFlowResult, error) {
	reply, err := callFlow(ctx, a.ctl, flow.ControlRequest{
		ID: req.Key, Conversation: req.Conversation, Words: req.Words,
		Control: flow.TellSession{Session: req.Session, Text: req.Text},
	})
	if err != nil {
		return intake.TellFlowResult{}, err
	}
	if reply.Outcome == flow.OutcomeNotApplied {
		return intake.TellFlowResult{}, intake.ErrTellUnknownSession
	}
	d, _ := reply.Detail.(flow.TellDetail)
	return intake.TellFlowResult{Outcome: intake.TellOutcome(d.Outcome), Reason: reply.Reason}, nil
}

func (a flowStreams) Replies(ctx context.Context, tx *gorm.DB, after string, limit int) (intake.TellReplyPage, error) {
	from, err := streamPos(after)
	if err != nil {
		return intake.TellReplyPage{}, err
	}
	page, err := a.ctl.Replies(ctx, tx, from, limit)
	if err != nil {
		return intake.TellReplyPage{}, failure("flow", "read replies", err)
	}
	out := intake.TellReplyPage{Next: after}
	for _, r := range page.Replies {
		var item ids.ItemID
		if r.Owner.Kind == flow.ObjectTask || r.Owner.Kind == flow.ObjectUnit {
			item = ids.ItemID(r.Owner.ID)
		}
		out.Replies = append(out.Replies, intake.TellReply{
			ID: r.ID, Key: r.Control, Session: r.Session, Item: item, Text: r.Text, Words: r.Words, At: r.At,
		})
		out.Next = strconv.FormatUint(r.Pos, 10)
	}
	return out, nil
}

func (a flowStreams) TellResults(ctx context.Context, tx *gorm.DB, after string, limit int) (intake.TellResultPage, error) {
	var out []intake.TellResultChange
	next, err := a.scan(ctx, tx, after, limit, func(r flow.ControlRecord) bool {
		if r.Kind != flow.ControlRecordResulted || r.Control != flow.ControlTellSession {
			return false
		}
		out = append(out, intake.TellResultChange{Key: r.ID, Outcome: intake.TellOutcome(r.Tell), Reason: r.Reason, At: r.At})
		return true
	})
	if err != nil {
		return intake.TellResultPage{}, err
	}
	return intake.TellResultPage{Changes: out, Next: next}, nil
}

func (a flowStreams) ControlResultsAfter(ctx context.Context, tx *gorm.DB, after string, limit int) (intake.ControlFeedPage, error) {
	var out []intake.ControlFeedResult
	next, err := a.scan(ctx, tx, after, limit, func(r flow.ControlRecord) bool {
		if r.Kind != flow.ControlRecordResulted || !shownControl(r.Control) {
			return false
		}
		out = append(out, intake.ControlFeedResult{Key: r.ID, Outcome: intake.ControlOutcome(r.Outcome), Reason: r.Reason})
		return true
	})
	if err != nil {
		return intake.ControlFeedPage{}, err
	}
	return intake.ControlFeedPage{Results: out, Next: next}, nil
}

func (a flowStreams) ControlTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	n, err := a.ctl.ControlTail(ctx, tx)
	if err != nil {
		return 0, failure("flow", "read control tail", err)
	}
	return n, nil
}

func (a flowStreams) ControlChanges(ctx context.Context, tx *gorm.DB, after, upTo uint64, limit int) ([]intake.ControlChange, error) {
	var out []intake.ControlChange
	_, err := a.records(ctx, tx, after, upTo, limit, func(r flow.ControlRecord) bool {
		if !shownControl(r.Control) {
			return false
		}
		out = append(out, intake.ControlChange{
			Pos: r.Pos, Kind: intake.ControlChangeKind(r.Kind), Key: string(r.ID), Conversation: r.Conversation,
			Project: r.Project, Control: string(r.Control), Target: r.Target, Outcome: intake.ControlOutcome(r.Outcome),
			Reason: r.Reason,
		})
		return true
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// shownControl reports whether the digest and the result feed show controls
// of kind k: tells have entries and answers of their own, and a conversation
// is discarded on the page, not by a control of a conversation.
func shownControl(k flow.ControlKind) bool {
	return k != flow.ControlTellSession && k != flow.ControlDiscardConversation
}

// scan runs records from the position after to the tail and returns the
// position of the last record scanned, after itself when there was none.
func (a flowStreams) scan(ctx context.Context, tx *gorm.DB, after string, limit int, keep func(flow.ControlRecord) bool) (string, error) {
	from, err := streamPos(after)
	if err != nil {
		return "", err
	}
	last, err := a.records(ctx, tx, from, math.MaxUint64, limit, keep)
	if err != nil || last == from {
		return after, err
	}
	return strconv.FormatUint(last, 10), nil
}

// records passes the control records positioned in (after, upTo] to keep,
// reading pages of limit records, until keep has taken limit of them or the
// records end. It returns the position of the last record passed.
func (a flowStreams) records(ctx context.Context, tx *gorm.DB, after, upTo uint64, limit int, keep func(flow.ControlRecord) bool) (uint64, error) {
	pos, kept := after, 0
	for kept < limit && pos < upTo {
		page, err := a.ctl.ControlRecords(ctx, tx, pos, limit)
		if err != nil {
			return after, failure("flow", "read control records", err)
		}
		start := pos
		for _, r := range page.Records {
			if r.Pos > upTo {
				return pos, nil
			}
			pos = r.Pos
			if keep(r) {
				if kept++; kept == limit {
					return pos, nil
				}
			}
		}
		if len(page.Records) < limit || pos == start {
			break
		}
	}
	return pos, nil
}

// streamPos parses a position of flow's streams as intake passes it: a
// decimal number, empty for the start.
func streamPos(s string) (uint64, error) {
	if s == "" {
		return 0, nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, &adapterError{text: "intake: flow: position " + strconv.Quote(s) + " is not a decimal number", errs: []error{err}}
	}
	return n, nil
}

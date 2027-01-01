package assembly

import (
	"context"
	"errors"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

type callerSource struct{ callers agent.Callers }

func newCallerSource(c agent.Callers) intake.CallerSource { return callerSource{callers: c} }

func (a callerSource) CallerOf(ctx context.Context) (intake.Caller, error) {
	c, err := a.callers.CallerOf(ctx)
	switch {
	case errors.Is(err, agent.ErrNoCaller):
		return intake.Caller{}, mapped(intake.ErrNoCaller, err)
	case err != nil:
		return intake.Caller{}, failure("agent", "identify caller", err)
	case !c.Live:
		return intake.Caller{}, errRunEnded
	}
	out := intake.Caller{Run: c.Run, Session: c.Session, Kind: intake.SessionKind(c.Kind), Project: c.Owner.Project, Tenant: c.Tenant}
	if c.Kind == agent.KindAssistant {
		out.Kind, out.Conversation = intake.SessionKindAssistant, c.Owner.Conversation
	}
	return out, nil
}

var errRunEnded = &adapterError{text: "intake: no caller: the run has ended", errs: []error{intake.ErrNoCaller}}

// assistantRuns takes agent's AssistantSessions, never Sessions: intake may
// start nothing but assistant sessions.
type assistantRuns struct {
	changeseq.Waiter
	sessions agent.AssistantSessions
	records  agent.RecordReads
}

func newAssistantRuns(s agent.AssistantSessions, r agent.RecordReads) intake.AssistantRuns {
	return assistantRuns{Waiter: r, sessions: s, records: r}
}

func assistantKinds() []string { return []string{string(kinds.KindAssistantReply)} }

func (a assistantRuns) Start(ctx context.Context, req intake.AssistantStart) (intake.AssistantStarted, error) {
	s, err := a.sessions.Start(ctx, agent.StartRequest{
		Key: req.Key, Kind: agent.KindAssistant, Owner: agent.Owner{Project: req.Project, Conversation: req.Conversation},
		Image: req.Image, Message: req.Message, AllowedKinds: assistantKinds(),
	})
	return startedOf(s), runError("start session", err)
}

func (a assistantRuns) Resume(ctx context.Context, req intake.AssistantResume) (intake.AssistantStarted, error) {
	s, err := a.sessions.Resume(ctx, agent.ResumeRequest{
		Key: req.Key, Session: req.Session, Message: req.Message, AllowedKinds: assistantKinds(),
	})
	return startedOf(s), runError("resume session", err)
}

func startedOf(s agent.Started) intake.AssistantStarted {
	return intake.AssistantStarted{Session: s.Session, Run: s.Run, Unknown: s.Unknown, UnknownReason: s.UnknownReason}
}

// runError maps agent's errors of a start or resume. A key conflict names
// the session and run agent reports as holding the key. An unknown session
// counts as ended: resuming it again cannot succeed.
func runError(op string, err error) error {
	var notStarted *agent.NotStartedError
	var conflict *agent.KeyConflictError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &notStarted):
		return mapped(&intake.AgentNotStartedError{
			Session: notStarted.Session, Run: notStarted.Run, Reason: notStartedReason(notStarted.Reason),
		}, err)
	case errors.As(err, &conflict):
		return mapped(&intake.AgentKeyConflictError{Session: conflict.Session, Run: conflict.Run}, err)
	case errors.Is(err, agent.ErrSessionRunning):
		return mapped(intake.ErrAgentSessionRunning, err)
	case errors.Is(err, agent.ErrSessionEnded), errors.Is(err, agent.ErrUnknownSession):
		return mapped(intake.ErrAgentSessionEnded, err)
	}
	return failure("agent", op, err)
}

func notStartedReason(r agent.NotStartedReason) intake.NotStartedReason {
	switch r {
	case agent.NotStartedNoCapacity:
		return intake.NotStartedNoCapacity
	case agent.NotStartedBackendUnreachable:
		return intake.NotStartedBackendUnreachable
	case agent.NotStartedImageUnusable:
		return intake.NotStartedImageUnusable
	case agent.NotStartedSandboxUnavailable:
		return intake.NotStartedSandboxUnavailable
	}
	return intake.NotStartedOther
}

func hyphenated(s string) string { return strings.ReplaceAll(s, "_", "-") }

func (a assistantRuns) Send(ctx context.Context, run ids.RunID, msg string, text string) (intake.MessageDelivery, error) {
	d, err := a.sessions.Send(ctx, run, agent.MessageID(msg), text)
	switch {
	case errors.Is(err, agent.ErrUnknownRun):
		return "", mapped(intake.ErrAgentUnknownRun, err)
	case err != nil:
		return "", failure("agent", "send message", err)
	}
	return intake.MessageDelivery(hyphenated(string(d))), nil
}

func (a assistantRuns) Changes(ctx context.Context, tx *gorm.DB, after uint64, limit int) ([]intake.AssistantChange, error) {
	list, err := a.records.RunChanges(ctx, tx, agent.AssistantStream, after, limit)
	if err != nil {
		return nil, failure("agent", "read run changes", err)
	}
	out := make([]intake.AssistantChange, 0, len(list))
	for _, c := range list {
		ch := intake.AssistantChange{Seq: c.Seq, Kind: intake.ChangeOther, At: c.At}
		switch c.Kind {
		case agent.ChangeOutcome:
			ch.Kind, ch.Run, ch.Session, ch.Outcome = intake.ChangeRunOutcome, c.Run, c.Session, outcomeOf(c.Outcome)
		case agent.ChangeMessageConfirmed:
			ch.Kind, ch.Run, ch.Session = intake.ChangeMessageConfirmed, c.Run, c.Session
			ch.Message, ch.FirstInput = string(c.Message), c.Purpose == agent.PurposeFirstInput
		case agent.ChangeSessionEnded:
			ch.Kind, ch.Session = intake.ChangeSessionEnded, c.Session
		}
		out = append(out, ch)
	}
	return out, nil
}

// outcomeOf keeps Replies nil when the outcome has no result: the dispatcher
// reads nil as no valid result.
func outcomeOf(o *agent.Outcome) *intake.AssistantOutcome {
	if o == nil {
		return nil
	}
	out := &intake.AssistantOutcome{
		Kind: intake.RunOutcome(hyphenated(string(o.Kind))), Problems: slices.Clone(o.Problems),
		NeverConfirmedStarted: o.NeverConfirmedStarted, SessionNotBegun: o.SessionNotBegun,
	}
	if o.Result != nil {
		out.Replies = make([]intake.AssistantReply, 0, len(o.Result.Replies))
		for _, r := range o.Result.Replies {
			out.Replies = append(out.Replies, intake.AssistantReply{To: r.To, Text: r.Text})
		}
	}
	for _, m := range o.UnconfirmedMessages {
		out.Unconfirmed = append(out.Unconfirmed, string(m))
	}
	return out
}

type liveOutputs struct{ reads agent.Reads }

func newLiveOutputs(r agent.Reads) intake.LiveOutputs { return liveOutputs{reads: r} }

func (a liveOutputs) LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (intake.LiveBatch, error) {
	c, err := a.reads.LiveOutput(ctx, run, from, wait)
	switch {
	case errors.Is(err, agent.ErrUnknownRun), errors.Is(err, agent.ErrKindNotAllowed):
		return intake.LiveBatch{}, mapped(intake.ErrLiveOutputGone, err)
	case err != nil && ctx.Err() != nil:
		return intake.LiveBatch{}, ctx.Err()
	case err != nil:
		return intake.LiveBatch{}, failure("agent", "read live output", err)
	}
	b := intake.LiveBatch{Next: c.Next, Ended: c.Ended}
	for _, it := range c.Items {
		b.Items = append(b.Items, intake.LiveItem{
			Kind: intake.LiveItemKind(it.Kind), Text: it.Text, Tool: it.Tool, Server: it.Server, Input: it.Input,
		})
	}
	return b, nil
}

type queryRunOutputs struct{ reads agent.Reads }

func newQueryRunOutputs(r agent.Reads) intake.QueryRunOutputs { return queryRunOutputs{reads: r} }

func (a queryRunOutputs) ReadRun(ctx context.Context, run ids.RunID, stream intake.QueryStream, from int64, limit int) (intake.QueryOutputChunk, error) {
	o, err := a.reads.RunOutput(ctx, run, agent.OutputStream(stream), from, limit)
	switch {
	case errors.Is(err, agent.ErrUnknownRun):
		return intake.QueryOutputChunk{}, mapped(intake.ErrQueryNoSuchTarget, err)
	case errors.Is(err, agent.ErrInvalidRequest):
		return intake.QueryOutputChunk{}, mapped(intake.ErrQueryBadOffset, err)
	case err != nil:
		return intake.QueryOutputChunk{}, failure("agent", "read run output", err)
	}
	chunk := intake.QueryOutputChunk{Next: o.Next, Ended: o.Ended}
	for _, it := range o.Items {
		item := intake.QueryOutputItem{Offset: it.Offset, Data: it.Data}
		if it.Gap != nil {
			item.Gap = &intake.QueryGap{From: it.Gap.From, To: it.Gap.To}
		}
		chunk.Items = append(chunk.Items, item)
	}
	return chunk, nil
}

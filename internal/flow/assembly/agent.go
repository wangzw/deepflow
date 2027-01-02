package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

type agentEnum[P, A ~string] struct {
	name    string
	toAgent map[P]A
	toPort  map[A]P
}

func newAgentEnum[P, A ~string](name string, m map[P]A) agentEnum[P, A] {
	e := agentEnum[P, A]{name: name, toAgent: m, toPort: make(map[A]P, len(m))}
	for p, a := range m {
		e.toPort[a] = p
	}
	return e
}

var (
	agentSessionKinds = newAgentEnum("session kind", map[port.SessionKind]agent.SessionKind{
		port.SessionKindArchitect:  agent.KindArchitect,
		port.SessionKindEngineer:   agent.KindEngineer,
		port.SessionKindReviewer:   agent.KindReviewer,
		port.SessionKindTriager:    agent.KindTriager,
		port.SessionKindDispatcher: agent.KindDispatcher,
		port.SessionKindAssistant:  agent.KindAssistant,
	})
	agentSessionStates = newAgentEnum("session state", map[port.SessionState]agent.SessionState{
		port.SessionStateIdle:    agent.SessionIdle,
		port.SessionStateRunning: agent.SessionRunning,
		port.SessionStateEnded:   agent.SessionEnded,
	})
	agentOutcomeKinds = newAgentEnum("outcome kind", map[port.OutcomeKind]agent.OutcomeKind{
		port.OutcomeNotStarted:    agent.OutcomeNotStarted,
		port.OutcomeStopped:       agent.OutcomeStopped,
		port.OutcomeLost:          agent.OutcomeLost,
		port.OutcomeLoginExpired:  agent.OutcomeLoginExpired,
		port.OutcomeRateLimited:   agent.OutcomeRateLimited,
		port.OutcomeServerError:   agent.OutcomeServerError,
		port.OutcomeNoResult:      agent.OutcomeNoResult,
		port.OutcomeInvalidResult: agent.OutcomeInvalidResult,
		port.OutcomeValidResult:   agent.OutcomeValidResult,
	})
	agentNotStartedReasons = newAgentEnum("not-started reason", map[port.NotStartedReason]agent.NotStartedReason{
		port.NotStartedCredentialsMissing: agent.NotStartedCredentialsMissing,
		port.NotStartedNoCapacity:         agent.NotStartedNoCapacity,
		port.NotStartedBackendUnreachable: agent.NotStartedBackendUnreachable,
		port.NotStartedImageUnusable:      agent.NotStartedImageUnusable,
		port.NotStartedSandboxUnavailable: agent.NotStartedSandboxUnavailable,
	})
	agentEndedModes = newAgentEnum("ended architect mode", map[port.EndedArchitectMode]agent.EndedArchitectMode{
		port.EndedArchitectReplyOnly: agent.EndedReplyOnly,
		port.EndedArchitectReopen:    agent.EndedReopen,
	})
	agentDeliveries = newAgentEnum("delivery", map[port.Delivery]agent.Delivery{
		port.DeliveryWritten:      agent.DeliveryWritten,
		port.DeliveryUnknown:      agent.DeliveryUnknown,
		port.DeliveryConfirmed:    agent.DeliveryConfirmed,
		port.DeliveryNotDelivered: agent.DeliveryNotDelivered,
	})
	agentAnswerSources = newAgentEnum("answer source", map[port.AnswerSource]agent.AnswerSource{
		port.AnswerSourceRun:    agent.AnswerFromRun,
		port.AnswerSourceEngine: agent.AnswerFromEngine,
		port.AnswerSourceUser:   agent.AnswerFromUser,
	})
	agentChangeKinds = newAgentEnum("run change kind", map[port.RunChangeKind]agent.ChangeKind{
		port.RunChangeOutcome:          agent.ChangeOutcome,
		port.RunChangeQuestionAsked:    agent.ChangeQuestionAsked,
		port.RunChangeQuestionAnswered: agent.ChangeQuestionAnswered,
		port.RunChangeMessageConfirmed: agent.ChangeMessageConfirmed,
		port.RunChangeSessionEnded:     agent.ChangeSessionEnded,
	})
)

func toAgentValue[P, A ~string](e agentEnum[P, A], p P) (A, error) {
	a, ok := e.toAgent[p]
	if !ok {
		return "", fmt.Errorf("%w: %s", port.ErrInvalidRequest, e.name)
	}
	return a, nil
}

// agentConv converts agent's records to the port's and keeps the first value
// the port has no counterpart for.
type agentConv struct{ err error }

func (c *agentConv) fail(name, value string) {
	if c.err == nil {
		c.err = fmt.Errorf("flow agent adapter: agent returned an unknown %s %q", name, value)
	}
}

func toPortValue[P, A ~string](c *agentConv, e agentEnum[P, A], a A) P {
	p, ok := e.toPort[a]
	if !ok {
		c.fail(e.name, string(a))
	}
	return p
}

func agentResult[T any](c *agentConv, v T) (T, error) {
	if c.err != nil {
		var zero T
		return zero, c.err
	}
	return v, nil
}

var agentErrors = []struct{ agent, port error }{
	{agent.ErrInvalidRequest, port.ErrInvalidRequest},
	{agent.ErrUnknownSession, port.ErrUnknownSession},
	{agent.ErrUnknownRun, port.ErrUnknownRun},
	{agent.ErrUnknownQuestion, port.ErrUnknownQuestion},
	{agent.ErrSessionRunning, port.ErrSessionRunning},
	{agent.ErrSessionEnded, port.ErrSessionEnded},
	{agent.ErrKindNotAllowed, port.ErrKindNotAllowed},
	{agent.ErrKeyConflict, port.ErrKeyConflict},
	{agent.ErrNotDelivered, port.ErrNotDelivered},
	{agent.ErrNotStarted, port.ErrNotStarted},
}

// agentError has a text of its own, none of agent's, and matches each of errs
// with errors.Is and errors.As.
type agentError struct {
	text string
	errs []error
}

func (e *agentError) Error() string { return e.text }

func (e *agentError) Unwrap() []error { return e.errs }

// agentErr returns the error err of agent's operation op as the port's error
// of the same meaning, or as a failure of op; err stays in the chain.
func agentErr(op string, err error) error {
	if err == nil {
		return nil
	}
	var notStarted *agent.NotStartedError
	if errors.As(err, &notStarted) {
		if reason, ok := agentNotStartedReasons.toPort[notStarted.Reason]; ok {
			e := &port.NotStartedError{
				Session: notStarted.Session, Run: notStarted.Run, Reason: reason,
				MissingCredentials: slices.Clone(notStarted.MissingCredentials), Detail: notStarted.Detail,
			}
			return &agentError{text: e.Error(), errs: []error{e, err}}
		}
	}
	for _, m := range agentErrors {
		if errors.Is(err, m.agent) {
			return &agentError{text: "agent " + op + ": " + m.port.Error(), errs: []error{m.port, err}}
		}
	}
	return &agentError{text: "agent " + op + " failed", errs: []error{err}}
}

type agentAdapter struct {
	changeseq.Waiter
	sessions agent.Sessions
	reads    agent.Reads
}

var _ port.Agent = (*agentAdapter)(nil)

// NewAgent returns flow's agent port over agent's Sessions and Reads, with the
// change sequence of r. Each error of agent comes back as the port's error of
// the same meaning, with a text that keeps none of agent's and agent's error
// kept for errors.Is; a request value outside agent's vocabulary is
// port.ErrInvalidRequest without a call to agent, and a value agent returns
// outside the port's fails the call.
func NewAgent(s agent.Sessions, r agent.Reads) port.Agent {
	return &agentAdapter{Waiter: r, sessions: s, reads: r}
}

func (a *agentAdapter) Start(ctx context.Context, req port.StartSession) (port.SessionStarted, error) {
	kind, err := toAgentValue(agentSessionKinds, req.Kind)
	if err != nil {
		return port.SessionStarted{}, err
	}
	s, err := a.sessions.Start(ctx, agent.StartRequest{
		Key: req.Key, Kind: kind, Owner: agentOwner(req.Owner), Image: req.Image, Message: req.Message,
		AllowedKinds: slices.Clone(req.AllowedKinds), Credentials: slices.Clone(req.Credentials),
	})
	return portStarted(s), agentErr("start", err)
}

func (a *agentAdapter) Resume(ctx context.Context, req port.ResumeSession) (port.SessionStarted, error) {
	var mode agent.EndedArchitectMode
	if req.EndedArchitect != "" {
		var err error
		if mode, err = toAgentValue(agentEndedModes, req.EndedArchitect); err != nil {
			return port.SessionStarted{}, err
		}
	}
	s, err := a.sessions.Resume(ctx, agent.ResumeRequest{
		Key: req.Key, Session: req.Session, Message: req.Message, AllowedKinds: slices.Clone(req.AllowedKinds),
		Credentials: slices.Clone(req.Credentials), EndedArchitect: mode,
	})
	return portStarted(s), agentErr("resume", err)
}

func (a *agentAdapter) Send(ctx context.Context, run ids.RunID, msg port.MessageID, text string) (port.Delivery, error) {
	d, err := a.sessions.Send(ctx, run, agent.MessageID(msg), text)
	if err != nil {
		return "", agentErr("send", err)
	}
	var c agentConv
	return agentResult(&c, toPortValue(&c, agentDeliveries, d))
}

func (a *agentAdapter) RequestStop(ctx context.Context, run ids.RunID) error {
	return agentErr("request stop", a.sessions.RequestStop(ctx, run))
}

func (a *agentAdapter) Interrupt(ctx context.Context, run ids.RunID) (*port.Outcome, error) {
	o, err := a.sessions.Interrupt(ctx, run)
	if err != nil {
		return nil, agentErr("interrupt", err)
	}
	var c agentConv
	return agentResult(&c, c.outcome(o))
}

func (a *agentAdapter) Terminate(ctx context.Context, run ids.RunID) (*port.Outcome, error) {
	o, err := a.sessions.Terminate(ctx, run)
	if err != nil {
		return nil, agentErr("terminate", err)
	}
	var c agentConv
	return agentResult(&c, c.outcome(o))
}

func (a *agentAdapter) End(ctx context.Context, session ids.SessionID) error {
	return agentErr("end", a.sessions.End(ctx, session))
}

func (a *agentAdapter) AnswerQuestion(ctx context.Context, q port.QuestionID, text string, source port.AnswerSource) (port.Answer, error) {
	src, err := toAgentValue(agentAnswerSources, source)
	if err != nil {
		return port.Answer{}, err
	}
	ans, err := a.sessions.AnswerQuestion(ctx, agent.QuestionID(q), text, src)
	if err != nil {
		return port.Answer{}, agentErr("answer question", err)
	}
	var c agentConv
	return agentResult(&c, c.answer(ans))
}

func (a *agentAdapter) RunChanges(ctx context.Context, tx *gorm.DB, stream port.ChangeStream, after uint64, limit int) ([]port.RunChange, error) {
	s, err := agent.ParseChangeStream(string(stream))
	if err != nil {
		return nil, agentErr("read run changes", err)
	}
	list, err := a.reads.RunChanges(ctx, tx, s, after, limit)
	if err != nil {
		return nil, agentErr("read run changes", err)
	}
	var c agentConv
	out := make([]port.RunChange, 0, len(list))
	for _, ch := range list {
		out = append(out, port.RunChange{
			Stream: c.stream(ch.Stream), Seq: ch.Seq, Kind: toPortValue(&c, agentChangeKinds, ch.Kind), At: ch.At,
			Run: ch.Run, Session: ch.Session, Outcome: c.outcome(ch.Outcome), Question: port.QuestionID(ch.Question),
		})
	}
	return agentResult(&c, out)
}

func (a *agentAdapter) Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (port.RunInfo, error) {
	r, err := a.reads.Run(ctx, tx, id)
	if err != nil {
		return port.RunInfo{}, agentErr("read run", err)
	}
	var c agentConv
	return agentResult(&c, c.run(r))
}

func (a *agentAdapter) Runs(ctx context.Context, tx *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
	var kinds []agent.SessionKind
	for _, k := range q.Kinds {
		kind, err := toAgentValue(agentSessionKinds, k)
		if err != nil {
			return nil, err
		}
		kinds = append(kinds, kind)
	}
	list, err := a.reads.Runs(ctx, tx, agent.RunQuery{
		Sessions: slices.Clone(q.Sessions), Items: slices.Clone(q.Items), Kinds: kinds,
		Running: q.Running, Ended: q.Ended, EndedFrom: q.EndedFrom, EndedTo: q.EndedTo,
	})
	if err != nil {
		return nil, agentErr("read runs", err)
	}
	var c agentConv
	out := make([]port.RunInfo, 0, len(list))
	for _, r := range list {
		out = append(out, c.run(r))
	}
	return agentResult(&c, out)
}

func (a *agentAdapter) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
	s, err := a.reads.Session(ctx, tx, id)
	if err != nil {
		return port.SessionInfo{}, agentErr("read session", err)
	}
	var c agentConv
	return agentResult(&c, port.SessionInfo{
		ID: s.ID, Kind: toPortValue(&c, agentSessionKinds, s.Kind), Owner: portOwner(s.Owner),
		State: toPortValue(&c, agentSessionStates, s.State), CreatedAt: s.CreatedAt, EndedAt: s.EndedAt,
		Runs: slices.Clone(s.Runs),
	})
}

func (a *agentAdapter) Question(ctx context.Context, tx *gorm.DB, id port.QuestionID) (port.QuestionRecord, error) {
	q, err := a.reads.Question(ctx, tx, agent.QuestionID(id))
	if err != nil {
		return port.QuestionRecord{}, agentErr("read question", err)
	}
	var c agentConv
	out := port.QuestionRecord{
		ID: port.QuestionID(q.ID), Run: q.Run, Session: q.Session, Target: q.Target, TargetProject: q.TargetProject,
		Text: q.Text, AskedAt: q.AskedAt,
	}
	if q.Answer != nil {
		ans := c.answer(*q.Answer)
		out.Answer = &ans
	}
	return agentResult(&c, out)
}

func agentOwner(o port.Owner) agent.Owner {
	return agent.Owner{Project: o.Project, Item: o.Item, Submission: o.Submission, Report: o.Report, Conversation: o.Conversation}
}

func portOwner(o agent.Owner) port.Owner {
	return port.Owner{Project: o.Project, Item: o.Item, Submission: o.Submission, Report: o.Report, Conversation: o.Conversation}
}

func portStarted(s agent.Started) port.SessionStarted {
	return port.SessionStarted{Session: s.Session, Run: s.Run, Unknown: s.Unknown, UnknownReason: s.UnknownReason}
}

func (c *agentConv) stream(s agent.ChangeStream) port.ChangeStream {
	if s == agent.AssistantStream {
		return port.AssistantStream
	}
	if p, ok := s.Project(); ok {
		return port.ProjectStream(p)
	}
	c.fail("change stream", string(s))
	return ""
}

func (c *agentConv) outcome(o *agent.Outcome) *port.Outcome {
	if o == nil {
		return nil
	}
	out := &port.Outcome{
		Kind: toPortValue(c, agentOutcomeKinds, o.Kind), Problems: slices.Clone(o.Problems), ResetAt: o.ResetAt,
		NeverConfirmedStarted: o.NeverConfirmedStarted, SessionNotBegun: o.SessionNotBegun,
		MissingCredentials: slices.Clone(o.MissingCredentials),
	}
	if o.NotStartedReason != "" {
		out.NotStartedReason = toPortValue(c, agentNotStartedReasons, o.NotStartedReason)
	}
	if o.Result != nil {
		out.Result = &port.Result{Kind: o.Result.Kind, Raw: slices.Clone(o.Result.Raw)}
		for _, r := range o.Result.Replies {
			out.Result.Replies = append(out.Result.Replies, port.Reply{To: r.To, Text: r.Text})
		}
	}
	for _, m := range o.UnconfirmedMessages {
		out.UnconfirmedMessages = append(out.UnconfirmedMessages, port.MessageID(m))
	}
	return out
}

func (c *agentConv) run(r agent.RunRecord) port.RunInfo {
	return port.RunInfo{
		ID: r.ID, Session: r.Session, Kind: toPortValue(c, agentSessionKinds, r.Kind), Owner: portOwner(r.Owner),
		AllowedKinds: slices.Clone(r.AllowedKinds), StartedAt: r.StartedAt, EndedAt: r.EndedAt,
		Outcome: c.outcome(r.Outcome), Interrupted: r.Interrupted, TerminatedByUser: r.TerminatedByUser,
	}
}

func (c *agentConv) answer(a agent.Answer) port.Answer {
	return port.Answer{Text: a.Text, Source: toPortValue(c, agentAnswerSources, a.Source), Run: a.Run, At: a.At}
}

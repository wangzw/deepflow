package agenttest

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// ScriptNotStarted makes the next Start or Resume fail with a
// *agent.NotStartedError carrying reason, missing credentials and detail. The
// run is recorded with outcome not_started and the key is released.
func (f *Fake) ScriptNotStarted(reason agent.NotStartedReason, missingCredentials []string, detail string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startQueue = append(f.startQueue, startScript{notStarted: &agent.NotStartedError{
		Reason: reason, MissingCredentials: slices.Clone(missingCredentials), Detail: detail,
	}})
}

// ScriptUnknownStart makes the next Start or Resume return a Started with
// Unknown set and the given reason.
func (f *Fake) ScriptUnknownStart(reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startQueue = append(f.startQueue, startScript{unknown: reason})
}

// SetSendResult sets what Send answers for a new message while the run has no
// outcome: written, unknown or not_delivered. A run that has ended always
// answers not_delivered.
func (f *Fake) SetSendResult(d agent.Delivery) error {
	if d != agent.DeliveryWritten && d != agent.DeliveryUnknown && d != agent.DeliveryNotDelivered {
		return fmt.Errorf("agenttest: send result %q is not written, unknown or not_delivered", string(d))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sendResult = d
	return nil
}

// FinishRun ends a running run with outcome o and optional usage u. It
// appends the outcome change, then a question_answered change for each reply
// of the result that answers a known, unanswered question, and sets the
// session idle, or ended for a reply-only architect run. Outcome kind
// not_started is scripted with ScriptNotStarted instead.
func (f *Fake) FinishRun(run ids.RunID, o agent.Outcome, u *agent.Usage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, err := f.runningRun(run)
	if err != nil {
		return err
	}
	if !o.Kind.Valid() || o.Kind == agent.OutcomeNotStarted {
		return fmt.Errorf("agenttest: outcome kind %q cannot finish a run", string(o.Kind))
	}
	s := f.sessions[r.rec.Session]
	r.rec.EndedAt = f.tick()
	r.rec.Outcome = cloneOutcome(&o)
	if u != nil {
		usage := *u
		usage.Models = slices.Clone(usage.Models)
		r.rec.Usage = &agent.RunUsage{Usage: usage, Source: agent.UsageSourceTotal}
	}
	s.rec.State = agent.SessionIdle
	if r.replyOnly {
		s.rec.State = agent.SessionEnded
		s.rec.EndedAt = r.rec.EndedAt
	}
	f.appendChange(streamOf(r.rec.Kind, r.rec.Owner), agent.RunChange{
		Kind: agent.ChangeOutcome, Run: run, Session: r.rec.Session, Outcome: cloneOutcome(&o),
	})
	if o.Result != nil {
		for _, reply := range o.Result.Replies {
			q, ok := f.questions[agent.QuestionID(reply.To)]
			if !ok || q.Answer != nil {
				continue
			}
			q.Answer = &agent.Answer{Text: reply.Text, Source: agent.AnswerFromRun, Run: run, At: f.tick()}
			f.appendChange(agent.ProjectStream(q.TargetProject), agent.RunChange{
				Kind: agent.ChangeQuestionAnswered, Run: run, Session: r.rec.Session, Question: q.ID,
			})
		}
	}
	f.bump()
	return nil
}

// Question describes a question that a run asks. TargetProject defaults to
// the asker's project.
type Question struct {
	ID            agent.QuestionID
	Target        ids.ItemID
	TargetProject ids.ProjectID
	Text          string
}

// AskQuestion records a question from a running run and appends a
// question_asked change to the stream of the target's project.
func (f *Fake) AskQuestion(run ids.RunID, q Question) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, err := f.runningRun(run)
	if err != nil {
		return err
	}
	if _, err := agent.ParseQuestionID(string(q.ID)); err != nil {
		return err
	}
	if _, dup := f.questions[q.ID]; dup {
		return fmt.Errorf("agenttest: question %q already exists", q.ID)
	}
	if q.TargetProject == "" {
		q.TargetProject = r.rec.Owner.Project
	}
	if q.TargetProject == "" {
		return fmt.Errorf("agenttest: question %q has no target project", q.ID)
	}
	f.questions[q.ID] = &agent.QuestionRecord{
		ID: q.ID, Run: run, Session: r.rec.Session, Target: q.Target, TargetProject: q.TargetProject,
		Text: q.Text, AskedAt: f.tick(),
	}
	f.appendChange(agent.ProjectStream(q.TargetProject), agent.RunChange{
		Kind: agent.ChangeQuestionAsked, Run: run, Session: r.rec.Session, Question: q.ID,
	})
	f.bump()
	return nil
}

// ConfirmMessage marks a message of the run as confirmed. For a first input
// or user message of an assistant run it also appends a message_confirmed
// change to the assistant stream. Confirming a confirmed message does nothing.
func (f *Fake) ConfirmMessage(run ids.RunID, msg agent.MessageID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[run]
	if !ok {
		return fmt.Errorf("agenttest: %w", agent.ErrUnknownRun)
	}
	m, ok := r.messages[msg]
	if !ok {
		return fmt.Errorf("agenttest: run %s has no message %q", run, msg)
	}
	if m.delivery == agent.DeliveryConfirmed {
		return nil
	}
	m.delivery = agent.DeliveryConfirmed
	if r.rec.Kind == agent.KindAssistant && m.purpose != agent.PurposeStop {
		f.appendChange(agent.AssistantStream, agent.RunChange{
			Kind: agent.ChangeMessageConfirmed, Run: run, Session: r.rec.Session, Message: msg, Purpose: m.purpose,
		})
	}
	f.bump()
	return nil
}

// EndAssistantSession registers an idle assistant session as ended and
// appends a session_ended change to the assistant stream.
func (f *Fake) EndAssistantSession(session ids.SessionID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[session]
	if !ok {
		return fmt.Errorf("agenttest: %w", agent.ErrUnknownSession)
	}
	if s.rec.Kind != agent.KindAssistant {
		return fmt.Errorf("agenttest: session %s is a %s session, not an assistant", session, s.rec.Kind)
	}
	return f.endSession(s)
}

// AppendLiveItems adds live items to an assistant run, after the ones it has.
func (f *Fake) AppendLiveItems(run ids.RunID, items ...agent.LiveItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[run]
	if !ok {
		return fmt.Errorf("agenttest: %w", agent.ErrUnknownRun)
	}
	if r.rec.Kind != agent.KindAssistant {
		return fmt.Errorf("agenttest: run %s is not an assistant run", run)
	}
	r.live = append(r.live, items...)
	f.bump()
	return nil
}

// SetRawOutput replaces the saved raw output of one stream of the run.
func (f *Fake) SetRawOutput(run ids.RunID, stream agent.OutputStream, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[run]
	if !ok {
		return fmt.Errorf("agenttest: %w", agent.ErrUnknownRun)
	}
	if !stream.Valid() {
		return fmt.Errorf("agenttest: output stream %q", string(stream))
	}
	r.raw[stream] = slices.Clone(data)
	f.bump()
	return nil
}

// SetTranscript sets what RunCommands returns for the run; its Run field is
// filled in.
func (f *Fake) SetTranscript(run ids.RunID, t agent.TranscriptCommands) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[run]
	if !ok {
		return fmt.Errorf("agenttest: %w", agent.ErrUnknownRun)
	}
	t.Run = run
	t.Commands = slices.Clone(t.Commands)
	r.transcript = t
	f.bump()
	return nil
}

func (f *Fake) runningRun(run ids.RunID) (*runState, error) {
	r, ok := f.runs[run]
	if !ok {
		return nil, fmt.Errorf("agenttest: %w", agent.ErrUnknownRun)
	}
	if r.rec.Outcome != nil {
		return nil, fmt.Errorf("agenttest: run %s has already ended", run)
	}
	return r, nil
}

func cloneOutcome(o *agent.Outcome) *agent.Outcome {
	if o == nil {
		return nil
	}
	c := *o
	c.Problems = slices.Clone(o.Problems)
	c.UnconfirmedMessages = slices.Clone(o.UnconfirmedMessages)
	c.MissingCredentials = slices.Clone(o.MissingCredentials)
	if o.Result != nil {
		res := *o.Result
		res.Replies = slices.Clone(res.Replies)
		res.Raw = slices.Clone(res.Raw)
		c.Result = &res
	}
	return &c
}

func cloneRun(r agent.RunRecord) agent.RunRecord {
	r.AllowedKinds = slices.Clone(r.AllowedKinds)
	r.Credentials = slices.Clone(r.Credentials)
	r.Outcome = cloneOutcome(r.Outcome)
	if r.Usage != nil {
		u := *r.Usage
		u.Models = slices.Clone(u.Models)
		r.Usage = &u
	}
	return r
}

func cloneSession(s agent.SessionRecord) agent.SessionRecord {
	s.Runs = slices.Clone(s.Runs)
	return s
}

func cloneQuestion(q agent.QuestionRecord) agent.QuestionRecord {
	if q.Answer != nil {
		a := *q.Answer
		q.Answer = &a
	}
	return q
}

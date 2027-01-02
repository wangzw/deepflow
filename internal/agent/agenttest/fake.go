// Package agenttest provides Fake, an in-memory double of the agent contract
// for the tests of the modules above agent and of agent units that call its
// public interfaces.
//
// Fake implements agent.Sessions, agent.Reads, agent.TelemetrySupport and
// agent.Callers. AssistantView returns an agent.AssistantSessions that
// refuses every other kind with agent.ErrKindNotAllowed. Requests go through
// their Validate methods. Fake does not check that ctx carries a tenant, and
// it keeps no database: the tx arguments are accepted and ignored. It is safe
// for concurrent use and starts no goroutine.
//
// Construct it with New. A test drives the runs through the script methods:
//
//   - ScriptNotStarted and ScriptUnknownStart: the next Start or Resume
//     returns a *agent.NotStartedError (the key is released) or an unknown
//     Started.
//   - SetSendResult: what Send answers while the run has no outcome.
//   - FinishRun: gives a run its outcome and optional usage, appends the
//     outcome change and then question_answered changes for its replies to
//     known questions, and sets the session idle (ended for a reply-only
//     architect run).
//   - AskQuestion, ConfirmMessage, EndAssistantSession: append the matching
//     change records.
//   - AppendLiveItems, SetRawOutput, SetTranscript: what LiveOutput,
//     RunOutput and RunCommands return.
//
// Every script method returns an error when it is misused, for example when
// the run is unknown or has already ended. Each stream of change records
// numbers its changes from 1 without gaps. The times of records come from an
// internal clock that advances one second per event. The change sequence is
// the fake's own counter, raised by every change to its state.
//
// Calls returns every call made through the contract interfaces, in order.
// Script methods are not calls.
package agenttest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ agent.Sessions          = (*Fake)(nil)
	_ agent.Reads             = (*Fake)(nil)
	_ agent.TelemetrySupport  = (*Fake)(nil)
	_ agent.Callers           = (*Fake)(nil)
	_ agent.AssistantSessions = assistantView{}
	_ changeseq.Waiter        = (*Fake)(nil)
)

// FirstInput is the identifier of the first-input message that the fake
// registers on every run of an assistant session.
const FirstInput agent.MessageID = "first-input"

// Call is one call made through a contract interface. Args holds the
// arguments except ctx and tx. Calls through AssistantView have their method
// name prefixed with "Assistant.".
type Call struct {
	Method string
	Args   []any
}

type messageState struct {
	purpose  agent.MessagePurpose
	delivery agent.Delivery
}

type runState struct {
	rec        agent.RunRecord
	messages   map[agent.MessageID]*messageState
	replyOnly  bool
	raw        map[agent.OutputStream][]byte
	live       []agent.LiveItem
	transcript agent.TranscriptCommands
}

type sessionState struct {
	rec agent.SessionRecord
}

type keyEntry struct {
	op      string
	session ids.SessionID
	started agent.Started
}

// conflict is the error for a call with key that e holds for another session
// or operation.
func (e keyEntry) conflict(key ids.IdempotencyKey) error {
	return &agent.KeyConflictError{Key: key, Session: e.started.Session, Run: e.started.Run}
}

type startScript struct {
	notStarted *agent.NotStartedError
	unknown    string
}

// Fake is the in-memory double of the agent contract.
type Fake struct {
	mu         sync.Mutex
	wake       chan struct{}
	seq        uint64
	clock      time.Time
	sessions   map[ids.SessionID]*sessionState
	runs       map[ids.RunID]*runState
	questions  map[agent.QuestionID]*agent.QuestionRecord
	streams    map[agent.ChangeStream][]agent.RunChange
	keys       map[ids.IdempotencyKey]keyEntry
	released   map[ids.IdempotencyKey]ids.SessionID
	startQueue []startScript
	sendResult agent.Delivery
	calls      []Call
}

// New returns an empty Fake.
func New() *Fake {
	return &Fake{
		wake:       make(chan struct{}),
		clock:      time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		sessions:   map[ids.SessionID]*sessionState{},
		runs:       map[ids.RunID]*runState{},
		questions:  map[agent.QuestionID]*agent.QuestionRecord{},
		streams:    map[agent.ChangeStream][]agent.RunChange{},
		keys:       map[ids.IdempotencyKey]keyEntry{},
		released:   map[ids.IdempotencyKey]ids.SessionID{},
		sendResult: agent.DeliveryWritten,
	}
}

// Calls returns a copy of the recorded calls, in order.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// AssistantView returns the view of f that accepts assistant sessions only.
func (f *Fake) AssistantView() agent.AssistantSessions { return assistantView{f} }

type assistantView struct{ f *Fake }

func (v assistantView) Start(_ context.Context, req agent.StartRequest) (agent.Started, error) {
	return v.f.start("Assistant.Start", req, true)
}

func (v assistantView) Resume(_ context.Context, req agent.ResumeRequest) (agent.Started, error) {
	return v.f.resume("Assistant.Resume", req, true)
}

func (v assistantView) Send(_ context.Context, run ids.RunID, msg agent.MessageID, text string) (agent.Delivery, error) {
	return v.f.send("Assistant.Send", run, msg, text, true)
}

func (f *Fake) record(method string, args ...any) { f.calls = append(f.calls, Call{method, args}) }

func (f *Fake) tick() time.Time {
	f.clock = f.clock.Add(time.Second)
	return f.clock
}

// bump raises the change sequence and wakes every waiter.
func (f *Fake) bump() {
	f.seq++
	close(f.wake)
	f.wake = make(chan struct{})
}

// ChangeSeq returns the current change sequence.
func (f *Fake) ChangeSeq() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("ChangeSeq")
	return f.seq
}

// WaitChange returns once the sequence is greater than seen, at once when it
// already is, and ctx.Err() when ctx ends first.
func (f *Fake) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	f.mu.Lock()
	f.record("WaitChange", seen)
	f.mu.Unlock()
	for {
		f.mu.Lock()
		seq, wake := f.seq, f.wake
		f.mu.Unlock()
		if seq > seen {
			return seq, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-wake:
		}
	}
}

func (f *Fake) appendChange(stream agent.ChangeStream, c agent.RunChange) {
	c.Stream = stream
	c.Seq = uint64(len(f.streams[stream])) + 1
	c.At = f.tick()
	f.streams[stream] = append(f.streams[stream], c)
}

func streamOf(kind agent.SessionKind, o agent.Owner) agent.ChangeStream {
	if kind == agent.KindAssistant {
		return agent.AssistantStream
	}
	return agent.ProjectStream(o.Project)
}

const (
	opStart  = "start"
	opResume = "resume"
)

func (f *Fake) Start(_ context.Context, req agent.StartRequest) (agent.Started, error) {
	return f.start("Start", req, false)
}

func (f *Fake) Resume(_ context.Context, req agent.ResumeRequest) (agent.Started, error) {
	return f.resume("Resume", req, false)
}

func (f *Fake) start(method string, req agent.StartRequest, assistantOnly bool) (agent.Started, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(method, req)
	if err := req.Validate(); err != nil {
		return agent.Started{}, err
	}
	if assistantOnly && req.Kind != agent.KindAssistant {
		return agent.Started{}, agent.ErrKindNotAllowed
	}
	if e, ok := f.keys[req.Key]; ok {
		if e.op != opStart {
			return agent.Started{}, e.conflict(req.Key)
		}
		return e.started, nil
	}
	s := f.sessions[f.released[req.Key]]
	if s == nil {
		s = &sessionState{rec: agent.SessionRecord{
			ID: ids.New[ids.SessionID](), Kind: req.Kind, Owner: req.Owner, State: agent.SessionIdle,
			SandboxID: ids.New[ids.SandboxID](), CreatedAt: f.tick(),
		}}
		f.sessions[s.rec.ID] = s
	}
	r := f.newRun(s, req.AllowedKinds, req.Credentials)
	return f.launch(req.Key, opStart, s, r, agent.SessionIdle)
}

func (f *Fake) resume(method string, req agent.ResumeRequest, assistantOnly bool) (agent.Started, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(method, req)
	if err := req.Validate(); err != nil {
		return agent.Started{}, err
	}
	s, ok := f.sessions[req.Session]
	if !ok {
		return agent.Started{}, agent.ErrUnknownSession
	}
	if assistantOnly && s.rec.Kind != agent.KindAssistant {
		return agent.Started{}, agent.ErrKindNotAllowed
	}
	if e, ok := f.keys[req.Key]; ok {
		if e.op != opResume || e.session != req.Session {
			return agent.Started{}, e.conflict(req.Key)
		}
		return e.started, nil
	}
	prev := s.rec.State
	switch {
	case prev == agent.SessionRunning:
		return agent.Started{}, agent.ErrSessionRunning
	case prev == agent.SessionEnded && s.rec.Kind != agent.KindArchitect:
		return agent.Started{}, agent.ErrSessionEnded
	case prev == agent.SessionEnded && req.EndedArchitect == "":
		return agent.Started{}, fmt.Errorf("%w: EndedArchitect is required for an ended architect session", agent.ErrInvalidRequest)
	}
	if len(req.Credentials) > 0 && s.rec.Kind != agent.KindEngineer {
		return agent.Started{}, fmt.Errorf("%w: Credentials are accepted only for engineer sessions, not %s", agent.ErrInvalidRequest, s.rec.Kind)
	}
	r := f.newRun(s, req.AllowedKinds, req.Credentials)
	r.replyOnly = prev == agent.SessionEnded && req.EndedArchitect == agent.EndedReplyOnly
	s.rec.EndedAt = time.Time{}
	return f.launch(req.Key, opResume, s, r, prev)
}

// newRun registers a running run on s.
func (f *Fake) newRun(s *sessionState, allowed, credentials []string) *runState {
	r := &runState{
		rec: agent.RunRecord{
			ID: ids.New[ids.RunID](), Session: s.rec.ID, Kind: s.rec.Kind, Owner: s.rec.Owner,
			Layer: agent.LayerOf(s.rec.Kind, s.rec.Owner), AllowedKinds: slices.Clone(allowed),
			Credentials: slices.Clone(credentials), CommandID: ids.New[ids.CommandID](), StartedAt: f.tick(),
		},
		messages: map[agent.MessageID]*messageState{},
		raw:      map[agent.OutputStream][]byte{},
	}
	r.transcript.Run = r.rec.ID
	if s.rec.Kind == agent.KindAssistant {
		r.messages[FirstInput] = &messageState{agent.PurposeFirstInput, agent.DeliveryWritten}
	}
	f.runs[r.rec.ID] = r
	s.rec.Runs = append(s.rec.Runs, r.rec.ID)
	s.rec.State = agent.SessionRunning
	return r
}

// launch applies the next start script to the new run. prev is the state the
// session returns to when the command did not start.
func (f *Fake) launch(key ids.IdempotencyKey, op string, s *sessionState, r *runState, prev agent.SessionState) (agent.Started, error) {
	var script startScript
	if len(f.startQueue) > 0 {
		script, f.startQueue = f.startQueue[0], f.startQueue[1:]
	}
	defer f.bump()
	if script.notStarted != nil {
		e := *script.notStarted
		e.Session, e.Run = s.rec.ID, r.rec.ID
		r.rec.EndedAt = f.tick()
		r.rec.Outcome = &agent.Outcome{
			Kind: agent.OutcomeNotStarted, NotStartedReason: e.Reason, MissingCredentials: slices.Clone(e.MissingCredentials),
		}
		s.rec.State = prev
		if prev == agent.SessionEnded {
			s.rec.EndedAt = r.rec.EndedAt
		}
		f.released[key] = s.rec.ID
		return agent.Started{}, &e
	}
	started := agent.Started{Session: s.rec.ID, Run: r.rec.ID, Unknown: script.unknown != "", UnknownReason: script.unknown}
	f.keys[key] = keyEntry{op, s.rec.ID, started}
	delete(f.released, key)
	return started, nil
}

func (f *Fake) Send(_ context.Context, run ids.RunID, msg agent.MessageID, text string) (agent.Delivery, error) {
	return f.send("Send", run, msg, text, false)
}

func (f *Fake) send(method string, run ids.RunID, msg agent.MessageID, text string, assistantOnly bool) (agent.Delivery, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(method, run, msg, text)
	if _, err := agent.ParseMessageID(string(msg)); err != nil {
		return "", err
	}
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("%w: text is blank", agent.ErrInvalidRequest)
	}
	r, ok := f.runs[run]
	if !ok {
		return "", agent.ErrUnknownRun
	}
	if assistantOnly && r.rec.Kind != agent.KindAssistant {
		return "", agent.ErrKindNotAllowed
	}
	if m, ok := r.messages[msg]; ok {
		return m.delivery, nil
	}
	d := f.sendResult
	if r.rec.Outcome != nil {
		d = agent.DeliveryNotDelivered
	}
	r.messages[msg] = &messageState{agent.PurposeUser, d}
	f.bump()
	return d, nil
}

func (f *Fake) RequestStop(_ context.Context, run ids.RunID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("RequestStop", run)
	r, ok := f.runs[run]
	if !ok {
		return agent.ErrUnknownRun
	}
	if r.rec.Outcome == nil && r.rec.StopRequestedAt.IsZero() {
		r.rec.StopRequestedAt = f.tick()
		f.bump()
	}
	return nil
}

func (f *Fake) Interrupt(_ context.Context, run ids.RunID) (*agent.Outcome, error) {
	return f.halt("Interrupt", run, func(r *agent.RunRecord) { r.Interrupted = true })
}

func (f *Fake) Terminate(_ context.Context, run ids.RunID) (*agent.Outcome, error) {
	return f.halt("Terminate", run, func(r *agent.RunRecord) { r.TerminatedByUser = true })
}

func (f *Fake) halt(method string, run ids.RunID, mark func(*agent.RunRecord)) (*agent.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(method, run)
	r, ok := f.runs[run]
	if !ok {
		return nil, agent.ErrUnknownRun
	}
	if r.rec.Outcome != nil {
		return cloneOutcome(r.rec.Outcome), nil
	}
	mark(&r.rec)
	f.bump()
	return nil, nil
}

func (f *Fake) End(_ context.Context, session ids.SessionID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("End", session)
	s, ok := f.sessions[session]
	if !ok {
		return agent.ErrUnknownSession
	}
	return f.endSession(s)
}

func (f *Fake) endSession(s *sessionState) error {
	switch s.rec.State {
	case agent.SessionEnded:
		return nil
	case agent.SessionRunning:
		return agent.ErrSessionRunning
	}
	s.rec.State = agent.SessionEnded
	s.rec.EndedAt = f.tick()
	if s.rec.Kind == agent.KindAssistant {
		f.appendChange(agent.AssistantStream, agent.RunChange{Kind: agent.ChangeSessionEnded, Session: s.rec.ID})
	}
	f.bump()
	return nil
}

func (f *Fake) AnswerQuestion(_ context.Context, q agent.QuestionID, text string, source agent.AnswerSource) (agent.Answer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("AnswerQuestion", q, text, source)
	if _, err := agent.ParseQuestionID(string(q)); err != nil {
		return agent.Answer{}, err
	}
	if source != agent.AnswerFromEngine && source != agent.AnswerFromUser {
		return agent.Answer{}, fmt.Errorf("%w: source %q", agent.ErrInvalidRequest, string(source))
	}
	rec, ok := f.questions[q]
	if !ok {
		return agent.Answer{}, agent.ErrUnknownQuestion
	}
	if rec.Answer != nil {
		return *rec.Answer, nil
	}
	rec.Answer = &agent.Answer{Text: text, Source: source, At: f.tick()}
	f.appendChange(agent.ProjectStream(rec.TargetProject), agent.RunChange{
		Kind: agent.ChangeQuestionAnswered, Question: q,
	})
	f.bump()
	return *rec.Answer, nil
}

func (f *Fake) RunChanges(_ context.Context, _ *gorm.DB, stream agent.ChangeStream, after uint64, limit int) ([]agent.RunChange, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("RunChanges", stream, after, limit)
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d is not positive", agent.ErrInvalidRequest, limit)
	}
	if _, err := agent.ParseChangeStream(string(stream)); err != nil {
		return nil, err
	}
	var out []agent.RunChange
	for _, c := range f.streams[stream] {
		if c.Seq > after && len(out) < limit {
			c.Outcome = cloneOutcome(c.Outcome)
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *Fake) Run(_ context.Context, _ *gorm.DB, id ids.RunID) (agent.RunRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("Run", id)
	r, ok := f.runs[id]
	if !ok {
		return agent.RunRecord{}, agent.ErrUnknownRun
	}
	return cloneRun(r.rec), nil
}

func (f *Fake) Runs(_ context.Context, _ *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("Runs", q)
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var out []agent.RunRecord
	for _, r := range f.runs {
		if q.Matches(r.rec) {
			out = append(out, cloneRun(r.rec))
		}
	}
	slices.SortFunc(out, func(a, b agent.RunRecord) int {
		if c := a.StartedAt.Compare(b.StartedAt); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return out, nil
}

func (f *Fake) Session(_ context.Context, _ *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("Session", id)
	s, ok := f.sessions[id]
	if !ok {
		return agent.SessionRecord{}, agent.ErrUnknownSession
	}
	return cloneSession(s.rec), nil
}

func (f *Fake) Sessions(_ context.Context, _ *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("Sessions", q)
	if err := q.Validate(); err != nil {
		return nil, err
	}
	var out []agent.SessionRecord
	for _, s := range f.sessions {
		if q.Matches(s.rec) {
			out = append(out, cloneSession(s.rec))
		}
	}
	slices.SortFunc(out, func(a, b agent.SessionRecord) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return out, nil
}

func (f *Fake) Question(_ context.Context, _ *gorm.DB, id agent.QuestionID) (agent.QuestionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("Question", id)
	q, ok := f.questions[id]
	if !ok {
		return agent.QuestionRecord{}, agent.ErrUnknownQuestion
	}
	return cloneQuestion(*q), nil
}

func (f *Fake) UnansweredQuestions(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]agent.UnansweredQuestion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("UnansweredQuestions", items)
	if len(items) == 0 {
		return nil, fmt.Errorf("%w: no item", agent.ErrInvalidRequest)
	}
	var out []agent.UnansweredQuestion
	for _, q := range f.questions {
		s := f.sessions[q.Session]
		if q.Answer == nil && s != nil && slices.Contains(items, s.rec.Owner.Item) {
			out = append(out, agent.UnansweredQuestion{
				ID: q.ID, Run: q.Run, Session: q.Session, Item: s.rec.Owner.Item, Kind: s.rec.Kind, AskedAt: q.AskedAt,
			})
		}
	}
	slices.SortFunc(out, func(a, b agent.UnansweredQuestion) int {
		if c := a.AskedAt.Compare(b.AskedAt); c != 0 {
			return c
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return out, nil
}

func (f *Fake) RunOutput(_ context.Context, run ids.RunID, stream agent.OutputStream, from int64, limit int) (agent.Output, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("RunOutput", run, stream, from, limit)
	if limit <= 0 || from < 0 || !stream.Valid() {
		return agent.Output{}, fmt.Errorf("%w: output stream %q, position %d, limit %d", agent.ErrInvalidRequest, string(stream), from, limit)
	}
	r, ok := f.runs[run]
	if !ok {
		return agent.Output{}, agent.ErrUnknownRun
	}
	data := r.raw[stream]
	out := agent.Output{Next: from}
	if from < int64(len(data)) {
		chunk := slices.Clone(data[from:min(int64(len(data)), from+int64(limit))])
		out.Items = []agent.OutputItem{{Offset: from, Data: chunk}}
		out.Next = from + int64(len(chunk))
	}
	out.Ended = r.rec.Outcome != nil && out.Next >= int64(len(data))
	return out, nil
}

func (f *Fake) LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (agent.LiveChunk, error) {
	f.mu.Lock()
	f.record("LiveOutput", run, from, wait)
	f.mu.Unlock()
	if from < 0 {
		return agent.LiveChunk{}, fmt.Errorf("%w: position %d is negative", agent.ErrInvalidRequest, from)
	}
	for {
		f.mu.Lock()
		r, ok := f.runs[run]
		if !ok {
			f.mu.Unlock()
			return agent.LiveChunk{}, agent.ErrUnknownRun
		}
		if r.rec.Kind != agent.KindAssistant {
			f.mu.Unlock()
			return agent.LiveChunk{}, agent.ErrKindNotAllowed
		}
		chunk := agent.LiveChunk{Next: from}
		if from < int64(len(r.live)) {
			chunk.Items = slices.Clone(r.live[from:])
			chunk.Next = int64(len(r.live))
		}
		chunk.Ended = r.rec.Outcome != nil
		wake := f.wake
		f.mu.Unlock()
		if len(chunk.Items) > 0 || chunk.Ended || !wait {
			return chunk, nil
		}
		select {
		case <-ctx.Done():
			return agent.LiveChunk{}, ctx.Err()
		case <-wake:
		}
	}
}

func (f *Fake) RunCommands(_ context.Context, run ids.RunID) (agent.TranscriptCommands, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("RunCommands", run)
	r, ok := f.runs[run]
	if !ok {
		return agent.TranscriptCommands{}, agent.ErrUnknownRun
	}
	t := r.transcript
	t.Commands = slices.Clone(t.Commands)
	return t, nil
}

func (f *Fake) BackfillUsage(_ context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("BackfillUsage", run, u)
	if tx == nil {
		return fmt.Errorf("%w: %w: tx is nil", dbtx.ErrNotTransaction, agent.ErrInvalidRequest)
	}
	r, ok := f.runs[run]
	if !ok {
		return agent.ErrUnknownRun
	}
	if r.rec.Outcome == nil || (r.rec.Usage != nil && r.rec.Usage.Source == agent.UsageSourceTotal) {
		return agent.ErrNotBackfillable
	}
	usage := u.Usage
	usage.Models = slices.Clone(usage.Models)
	r.rec.Usage = &agent.RunUsage{Usage: usage, Source: agent.UsageSourceBackfill, PossiblyLow: u.PossiblyLow}
	f.bump()
	return nil
}

type callerKey struct{}

// WithCaller returns a context whose CallerOf answer is c.
func WithCaller(ctx context.Context, c agent.Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, c)
}

func (f *Fake) CallerOf(ctx context.Context) (agent.Caller, error) {
	f.mu.Lock()
	f.record("CallerOf")
	f.mu.Unlock()
	if c, ok := ctx.Value(callerKey{}).(agent.Caller); ok {
		return c, nil
	}
	return agent.Caller{}, agent.ErrNoCaller
}

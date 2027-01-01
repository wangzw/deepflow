package runner

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type storeSession struct {
	rec      agent.SessionRecord
	launch   port.LaunchConfig
	brief    string
	startKey ids.IdempotencyKey
}

// storeRun is the fake's row of a run; messages are in registration order.
type storeRun struct {
	rec        agent.RunRecord
	key        ids.IdempotencyKey
	message    string
	cmdLine    []string
	fresh      bool
	ended      agent.EndedArchitectMode
	firstInput agent.MessageID
	digest     string
	unknown    string
	messages   []port.MessageState
	outcome    *port.OutcomeInput
}

// storeFake is an in-memory Store with the semantics of port.Store the
// runner relies on. Every method requires a tenant in ctx; the fake keeps one
// tenant's rows. Registration times come from the fake's own clock, one
// second per registration.
type storeFake struct {
	recorder
	now       time.Time
	sessions  map[ids.SessionID]*storeSession
	runs      map[ids.RunID]*storeRun
	keys      map[ids.IdempotencyKey]ids.RunID
	startKeys map[ids.IdempotencyKey]ids.SessionID
	questions map[agent.QuestionID]*agent.QuestionRecord
}

var _ Store = (*storeFake)(nil)

func newStoreFake() *storeFake {
	f := &storeFake{
		now:       time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		sessions:  map[ids.SessionID]*storeSession{},
		runs:      map[ids.RunID]*storeRun{},
		keys:      map[ids.IdempotencyKey]ids.RunID{},
		startKeys: map[ids.IdempotencyKey]ids.SessionID{},
		questions: map[agent.QuestionID]*agent.QuestionRecord{},
	}
	f.init()
	return f
}

// begin records a call and checks the tenant; mu is held.
func (f *storeFake) begin(ctx context.Context, method string, args ...any) error {
	if err := f.record(ctx, method, args...); err != nil {
		return err
	}
	return fakeRequireTenant(ctx)
}

func (f *storeFake) tick() time.Time {
	f.now = f.now.Add(time.Second)
	return f.now
}

func (f *storeFake) run(id ids.RunID) (*storeRun, error) {
	r, ok := f.runs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", agent.ErrUnknownRun, id)
	}
	return r, nil
}

func (f *storeFake) session(id ids.SessionID) (*storeSession, error) {
	s, ok := f.sessions[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", agent.ErrUnknownSession, id)
	}
	return s, nil
}

func fakeCloneRun(r agent.RunRecord) agent.RunRecord {
	r.AllowedKinds, r.Credentials = slices.Clone(r.AllowedKinds), slices.Clone(r.Credentials)
	if r.Outcome != nil {
		o := *r.Outcome
		r.Outcome = &o
	}
	return r
}

func fakeCloneSession(s agent.SessionRecord) agent.SessionRecord {
	s.Runs = slices.Clone(s.Runs)
	return s
}

func (f *storeFake) Run(ctx context.Context, _ *gorm.DB, id ids.RunID) (agent.RunRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Run", id); err != nil {
		return agent.RunRecord{}, err
	}
	r, err := f.run(id)
	if err != nil {
		return agent.RunRecord{}, err
	}
	return fakeCloneRun(r.rec), nil
}

func (f *storeFake) Session(ctx context.Context, _ *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Session", id); err != nil {
		return agent.SessionRecord{}, err
	}
	s, err := f.session(id)
	if err != nil {
		return agent.SessionRecord{}, err
	}
	return fakeCloneSession(s.rec), nil
}

// Sessions filters by q.States only.
func (f *storeFake) Sessions(ctx context.Context, _ *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Sessions", q); err != nil {
		return nil, err
	}
	var out []agent.SessionRecord
	for _, s := range f.sessions {
		if len(q.States) == 0 || slices.Contains(q.States, s.rec.State) {
			out = append(out, fakeCloneSession(s.rec))
		}
	}
	slices.SortFunc(out, func(a, b agent.SessionRecord) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), strings.Compare(string(a.ID), string(b.ID)))
	})
	return out, nil
}

func (f *storeFake) RunState(ctx context.Context, run ids.RunID) (port.RunState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "RunState", run); err != nil {
		return port.RunState{}, err
	}
	r, err := f.run(run)
	if err != nil {
		return port.RunState{}, err
	}
	return f.state(r), nil
}

// OpenRuns returns the runs without an outcome in registration order.
func (f *storeFake) OpenRuns(ctx context.Context) ([]port.RunState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "OpenRuns"); err != nil {
		return nil, err
	}
	var out []port.RunState
	for _, r := range f.runs {
		if r.rec.Outcome == nil {
			out = append(out, f.state(r))
		}
	}
	slices.SortFunc(out, func(a, b port.RunState) int { return a.Run.StartedAt.Compare(b.Run.StartedAt) })
	return out, nil
}

// state returns the runner's view of r; mu is held.
func (f *storeFake) state(r *storeRun) port.RunState {
	s := f.sessions[r.rec.Session]
	return port.RunState{
		Run: fakeCloneRun(r.rec), Session: fakeCloneSession(s.rec), Launch: s.launch, BriefVersion: s.brief,
		Message: r.message, CommandLine: slices.Clone(r.cmdLine), Messages: slices.Clone(r.messages),
		FreshTranscript: r.fresh, EndedArchitect: r.ended,
	}
}

// fakeRunnable refuses a run on s as port.Store.BeginRun does; mode is the
// caller's ended-architect mode.
func fakeRunnable(s *storeSession, mode agent.EndedArchitectMode) error {
	switch {
	case s.rec.State == agent.SessionRunning:
		return fmt.Errorf("%w: %s", agent.ErrSessionRunning, s.rec.ID)
	case s.rec.State != agent.SessionEnded:
		return nil
	case s.rec.Kind != agent.KindArchitect:
		return fmt.Errorf("%w: %s", agent.ErrSessionEnded, s.rec.ID)
	case mode == "":
		return fmt.Errorf("%w: %w: EndedArchitect is required", agent.ErrSessionEnded, agent.ErrInvalidRequest)
	}
	return nil
}

func fakeKeyConflict(key ids.IdempotencyKey, session ids.SessionID, run ids.RunID) error {
	return &agent.KeyConflictError{Key: key, Session: session, Run: run}
}

func (f *storeFake) BeginRun(ctx context.Context, in port.BeginRun) (port.BegunRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "BeginRun", in); err != nil {
		return port.BegunRun{}, err
	}
	if id, ok := f.keys[in.Key]; ok {
		r := f.runs[id]
		startKey := f.sessions[r.rec.Session].startKey == in.Key
		if startKey != (in.New != nil) || (!startKey && r.rec.Session != in.Session) {
			return port.BegunRun{}, fakeKeyConflict(in.Key, r.rec.Session, r.rec.ID)
		}
		return port.BegunRun{
			Session: r.rec.Session, Run: r.rec.ID, Existing: true,
			Message: r.message, CommandLine: slices.Clone(r.cmdLine), CommandID: r.rec.CommandID, UnknownReason: r.unknown,
		}, nil
	}
	if _, ok := f.runs[in.Run]; ok {
		return port.BegunRun{}, fmt.Errorf("%w: run %s exists", agent.ErrKeyConflict, in.Run)
	}
	created, hasCreated := f.startKeys[in.Key]
	var s *storeSession
	var mode agent.EndedArchitectMode
	switch {
	case in.New != nil && !hasCreated:
		if _, ok := f.sessions[in.Session]; ok {
			return port.BegunRun{}, fmt.Errorf("%w: session %s exists", agent.ErrKeyConflict, in.Session)
		}
		s = &storeSession{
			rec:    agent.SessionRecord{ID: in.Session, Kind: in.New.Kind, Owner: in.New.Owner, State: agent.SessionIdle, CreatedAt: f.tick()},
			launch: in.New.Launch, startKey: in.Key,
		}
		f.sessions[s.rec.ID] = s
		f.startKeys[in.Key] = s.rec.ID
	case in.New != nil:
		s = f.sessions[created]
		if err := fakeRunnable(s, ""); err != nil {
			return port.BegunRun{}, err
		}
	case hasCreated:
		return port.BegunRun{}, fakeKeyConflict(in.Key, created, "")
	default:
		var err error
		if s, err = f.session(in.Session); err != nil {
			return port.BegunRun{}, err
		}
		if err := fakeRunnable(s, in.EndedArchitect); err != nil {
			return port.BegunRun{}, err
		}
		if s.rec.State == agent.SessionEnded {
			mode = in.EndedArchitect
		}
	}
	r := &storeRun{
		rec: agent.RunRecord{
			ID: in.Run, Session: s.rec.ID, Kind: s.rec.Kind, Owner: s.rec.Owner, Layer: agent.LayerOf(s.rec.Kind, s.rec.Owner),
			AllowedKinds: slices.Clone(in.AllowedKinds), Credentials: slices.Clone(in.Credentials), StartedAt: f.tick(),
		},
		key: in.Key, message: in.Message, cmdLine: slices.Clone(in.CommandLine), fresh: in.FreshTranscript,
		ended: mode, firstInput: in.FirstInput, digest: in.TokenDigest,
	}
	if in.FirstInput != "" {
		r.messages = []port.MessageState{{Message: port.Message{ID: in.FirstInput, Purpose: agent.PurposeFirstInput}}}
	}
	f.runs[r.rec.ID] = r
	f.keys[in.Key] = r.rec.ID
	s.rec.Runs = append(s.rec.Runs, r.rec.ID)
	s.rec.State, s.rec.EndedAt = agent.SessionRunning, time.Time{}
	return port.BegunRun{Session: s.rec.ID, Run: r.rec.ID, Message: r.message, CommandLine: slices.Clone(r.cmdLine)}, nil
}

func (f *storeFake) SetRunToken(ctx context.Context, run ids.RunID, digest string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "SetRunToken", run, digest); err != nil {
		return err
	}
	r, err := f.run(run)
	if err != nil {
		return err
	}
	r.digest = digest
	return nil
}

func (f *storeFake) RecordCommand(ctx context.Context, run ids.RunID, cmd ids.CommandID, unknownReason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "RecordCommand", run, cmd, unknownReason); err != nil {
		return err
	}
	r, err := f.run(run)
	if err != nil {
		return err
	}
	if r.rec.CommandID != "" && r.rec.CommandID != cmd {
		return fmt.Errorf("%w: run %s has command %s", agent.ErrInvalidRequest, run, r.rec.CommandID)
	}
	r.rec.CommandID, r.unknown = cmd, unknownReason
	return nil
}

func (f *storeFake) RecordNotStarted(ctx context.Context, run ids.RunID, reason agent.NotStartedReason, missing []string, detail string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "RecordNotStarted", run, reason, slices.Clone(missing), detail); err != nil {
		return err
	}
	r, err := f.run(run)
	if err != nil || r.rec.Outcome != nil {
		return err
	}
	o := &agent.Outcome{Kind: agent.OutcomeNotStarted, NotStartedReason: reason, MissingCredentials: slices.Clone(missing)}
	if detail != "" {
		o.Problems = []string{detail}
	}
	r.rec.Outcome, r.rec.EndedAt = o, f.tick()
	delete(f.keys, r.key)
	s := f.sessions[r.rec.Session]
	s.rec.State = agent.SessionIdle
	if r.ended != "" {
		s.rec.State, s.rec.EndedAt = agent.SessionEnded, r.rec.EndedAt
	}
	return nil
}

func (f *storeFake) RecordMessage(ctx context.Context, run ids.RunID, m port.Message) (port.MessageState, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "RecordMessage", run, m); err != nil {
		return port.MessageState{}, false, err
	}
	if !m.Purpose.Valid() {
		return port.MessageState{}, false, fmt.Errorf("%w: message purpose %q", agent.ErrInvalidRequest, m.Purpose)
	}
	r, err := f.run(run)
	if err != nil {
		return port.MessageState{}, false, err
	}
	for _, ms := range r.messages {
		if ms.ID == m.ID {
			return ms, true, nil
		}
	}
	ms := port.MessageState{Message: m}
	r.messages = append(r.messages, ms)
	return ms, false, nil
}

// message returns a registered message of r; mu is held.
func (f *storeFake) message(r *storeRun, msg agent.MessageID) (*port.MessageState, error) {
	for i := range r.messages {
		if r.messages[i].ID == msg {
			return &r.messages[i], nil
		}
	}
	return nil, fmt.Errorf("%w: run %s has no message %q", agent.ErrInvalidRequest, r.rec.ID, msg)
}

func (f *storeFake) RecordMessageWritten(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error {
	return f.stampMessage(ctx, "RecordMessageWritten", run, msg, at, func(ms *port.MessageState) *time.Time { return &ms.WrittenAt })
}

func (f *storeFake) RecordMessageConfirmed(ctx context.Context, run ids.RunID, msg agent.MessageID, at time.Time) error {
	return f.stampMessage(ctx, "RecordMessageConfirmed", run, msg, at, func(ms *port.MessageState) *time.Time { return &ms.ConfirmedAt })
}

// stampMessage sets the time field picks unless it is already set.
func (f *storeFake) stampMessage(ctx context.Context, method string, run ids.RunID, msg agent.MessageID, at time.Time, pick func(*port.MessageState) *time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, method, run, msg, at); err != nil {
		return err
	}
	r, err := f.run(run)
	if err != nil {
		return err
	}
	ms, err := f.message(r, msg)
	if err != nil {
		return err
	}
	if t := pick(ms); t.IsZero() {
		*t = at.UTC()
	}
	return nil
}

func (f *storeFake) RecordStop(ctx context.Context, run ids.RunID, level port.StopLevel, at time.Time) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "RecordStop", run, level, at); err != nil {
		return false, err
	}
	if !level.Valid() {
		return false, fmt.Errorf("%w: stop level %q", agent.ErrInvalidRequest, level)
	}
	r, err := f.run(run)
	if err != nil {
		return false, err
	}
	switch level {
	case port.StopLevelStop:
		if !r.rec.StopRequestedAt.IsZero() {
			return false, nil
		}
		r.rec.StopRequestedAt = at.UTC()
	case port.StopLevelInterrupt:
		if r.rec.Interrupted {
			return false, nil
		}
		r.rec.Interrupted = true
	case port.StopLevelTerminate:
		if r.rec.TerminatedByUser {
			return false, nil
		}
		r.rec.TerminatedByUser = true
	}
	return true, nil
}

func (f *storeFake) RecordOutcome(ctx context.Context, in port.OutcomeInput) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "RecordOutcome", in); err != nil {
		return err
	}
	r, err := f.run(in.Run)
	if err != nil || r.rec.Outcome != nil {
		return err
	}
	o := in.Outcome
	r.rec.Outcome, r.rec.EndedAt, r.rec.Model, r.outcome = &o, in.EndedAt, in.Model, &in
	s := f.sessions[r.rec.Session]
	s.rec.State = in.SessionAfter
	if in.SessionAfter == agent.SessionEnded {
		s.rec.EndedAt = in.EndedAt
	}
	return nil
}

func (f *storeFake) EndSession(ctx context.Context, session ids.SessionID, at time.Time) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "EndSession", session, at); err != nil {
		return false, err
	}
	s, err := f.session(session)
	if err != nil {
		return false, err
	}
	switch s.rec.State {
	case agent.SessionRunning:
		return false, fmt.Errorf("%w: %s", agent.ErrSessionRunning, session)
	case agent.SessionEnded:
		return true, nil
	}
	s.rec.State, s.rec.EndedAt = agent.SessionEnded, at.UTC()
	return false, nil
}

func (f *storeFake) SetSandbox(ctx context.Context, session ids.SessionID, sandbox ids.SandboxID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "SetSandbox", session, sandbox); err != nil {
		return err
	}
	s, err := f.session(session)
	if err != nil {
		return err
	}
	s.rec.SandboxID = sandbox
	return nil
}

func (f *storeFake) SetBriefVersion(ctx context.Context, session ids.SessionID, version string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "SetBriefVersion", session, version); err != nil {
		return err
	}
	s, err := f.session(session)
	if err != nil {
		return err
	}
	s.brief = version
	return nil
}

func (f *storeFake) AnswerQuestion(ctx context.Context, q agent.QuestionID, a agent.Answer) (agent.Answer, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "AnswerQuestion", q, a); err != nil {
		return agent.Answer{}, false, err
	}
	rec, ok := f.questions[q]
	if !ok {
		return agent.Answer{}, false, fmt.Errorf("%w: %s", agent.ErrUnknownQuestion, q)
	}
	if rec.Answer != nil {
		return *rec.Answer, true, nil
	}
	rec.Answer = &a
	return a, false, nil
}

// addQuestion stores a question a run asked.
func (f *storeFake) addQuestion(q agent.QuestionRecord) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.questions[q.ID] = &q
	f.changed()
}

// runOf returns a copy of the fake's row of run.
func (f *storeFake) runOf(run ids.RunID) (storeRun, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[run]
	if !ok {
		return storeRun{}, false
	}
	c := *r
	c.rec, c.cmdLine, c.messages = fakeCloneRun(r.rec), slices.Clone(r.cmdLine), slices.Clone(r.messages)
	return c, true
}

// digestOf returns the token digest stored with run.
func (f *storeFake) digestOf(run ids.RunID) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.runs[run]; ok {
		return r.digest
	}
	return ""
}

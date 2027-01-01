package store

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// writeFixture is a fixture whose store reads speed's manual clock, starting
// at t0, and raises a change sequence made by changeseq.New.
type writeFixture struct {
	*fixture
	clock   *clocktest.Manual
	changes changeseq.Seq
}

func newWriteFixture(t *testing.T) *writeFixture {
	t.Helper()
	f := newFixture(t)
	w := &writeFixture{fixture: f, clock: clocktest.New(t0), changes: changeseq.New()}
	f.store = New(f.handle, w.changes, f.exec, w.clock)
	return w
}

func newKey() ids.IdempotencyKey { return ids.IdempotencyKey(ids.New[ids.RunID]()) }

func engineerOwner() agent.Owner {
	return agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()}
}

func launchConfig() port.LaunchConfig {
	return port.LaunchConfig{
		Image: "image:1", Mounts: []port.Mount{{Host: "/h", Sandbox: "/s", ReadOnly: true}},
		WorkDir: "/s", MemoryDir: "/m", Env: map[string]string{"A": "1"},
	}
}

// startInput is a start of a session of kind for owner under key, with fresh
// session and run identifiers.
func startInput(key ids.IdempotencyKey, kind agent.SessionKind, owner agent.Owner) port.BeginRun {
	return port.BeginRun{
		Key: key, Session: ids.New[ids.SessionID](), Run: ids.New[ids.RunID](),
		New:          &port.NewSession{Kind: kind, Owner: owner, Launch: launchConfig()},
		AllowedKinds: []string{"submit"}, Credentials: []string{"github"}, Message: "do the work",
		CommandLine: []string{"claude", "--session-id", "x"}, FirstInput: "first-1", FreshTranscript: true,
	}
}

// resumeInput is a resume of session under key, with a fresh run identifier.
func resumeInput(key ids.IdempotencyKey, session ids.SessionID) port.BeginRun {
	return port.BeginRun{
		Key: key, Session: session, Run: ids.New[ids.RunID](), AllowedKinds: []string{"submit"},
		Message: "go on", CommandLine: []string{"claude", "--resume", "x"}, FirstInput: "first-2",
	}
}

func (f *writeFixture) begin(t *testing.T, ctx context.Context, in port.BeginRun) port.BegunRun {
	t.Helper()
	got, err := f.store.BeginRun(ctx, in)
	if err != nil {
		t.Fatalf("BeginRun: %v", err)
	}
	return got
}

// finish gives the run an outcome and sets its session idle, as RecordOutcome
// does.
func (f *writeFixture) finish(t *testing.T, ctx context.Context, run ids.RunID, session ids.SessionID) {
	t.Helper()
	h := f.handle.WithContext(ctx)
	kind := agent.OutcomeValidResult
	end := f.clock.Now().UTC()
	ended := RunRow{OutcomeKind: &kind, Outcome: &agent.Outcome{Kind: kind}, EndedAt: &end}
	if err := updateRun(h, run, ended, "outcome_kind", "outcome", "ended_at"); err != nil {
		t.Fatal(err)
	}
	if err := updateSession(h, session, SessionRow{State: agent.SessionIdle}, "state"); err != nil {
		t.Fatal(err)
	}
}

func (f *writeFixture) sessionRow(t *testing.T, ctx context.Context, id ids.SessionID) SessionRow {
	t.Helper()
	r, err := sessionByID(f.handle.WithContext(ctx), id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (f *writeFixture) runRow(t *testing.T, ctx context.Context, id ids.RunID) RunRow {
	t.Helper()
	r, err := runByID(f.handle.WithContext(ctx), id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// count returns the rows of model's table in the tenant of ctx that match where.
func (f *writeFixture) count(t *testing.T, ctx context.Context, model any, where string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := f.handle.WithContext(ctx).Model(model).Where(where, args...).Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	return n
}

// streamChanges returns every change of stream in the tenant of ctx.
func (f *writeFixture) streamChanges(t *testing.T, ctx context.Context, stream agent.ChangeStream) []agent.RunChange {
	t.Helper()
	got, err := f.store.RunChanges(ctx, nil, stream, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestBeginRunNewAndExisting checks what a start, a resume and RecordCommand
// record, and that the same key in the same tenant returns the recorded run.
func TestBeginRunNewAndExisting(t *testing.T) {
	f := newWriteFixture(t)
	owner := engineerOwner()
	key := newKey()
	in := startInput(key, agent.KindEngineer, owner)
	got := f.begin(t, f.ctxA, in)
	want := port.BegunRun{Session: in.Session, Run: in.Run, Message: in.Message, CommandLine: in.CommandLine}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("BeginRun = %+v, want %+v", got, want)
	}
	s := f.sessionRow(t, f.ctxA, in.Session)
	if s.StartKey != key || s.Kind != agent.KindEngineer || s.owner() != owner || s.State != agent.SessionRunning ||
		s.Launch == nil || !reflect.DeepEqual(*s.Launch, launchConfig()) || !s.CreatedAt.Equal(t0) || s.EndedAt != nil {
		t.Errorf("session row %+v", s)
	}
	r := f.runRow(t, f.ctxA, in.Run)
	if r.SessionID != in.Session || r.IdempotencyKey != key || r.Message != in.Message ||
		!slices.Equal(r.CommandLine, in.CommandLine) || !slices.Equal(r.AllowedKinds, in.AllowedKinds) ||
		!slices.Equal(r.Credentials, in.Credentials) || !r.FreshTranscript || r.EndedArchitect != "" ||
		!r.StartedAt.Equal(t0) || r.OutcomeKind != nil || r.CommandID != "" {
		t.Errorf("run row %+v", r)
	}
	state, err := f.store.RunState(f.ctxA, in.Run)
	if err != nil {
		t.Fatal(err)
	}
	first := []port.MessageState{{Message: port.Message{ID: "first-1", Purpose: agent.PurposeFirstInput}}}
	if !reflect.DeepEqual(state.Messages, first) || state.Session.State != agent.SessionRunning ||
		!slices.Equal(state.Session.Runs, []ids.RunID{in.Run}) || !state.FreshTranscript {
		t.Errorf("RunState %+v", state)
	}

	if err = f.store.RecordCommand(f.ctxA, in.Run, "", "backend unreachable"); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("RecordCommand without a command: err = %v, want ErrInvalidRequest", err)
	}
	if r := f.runRow(t, f.ctxA, in.Run); r.CommandID != "" || r.UnknownReason != "" {
		t.Errorf("RecordCommand without a command stored %q, %q", r.CommandID, r.UnknownReason)
	}
	if err = f.store.RecordCommand(f.ctxA, in.Run, "cmd-1", "backend unreachable"); err != nil {
		t.Fatal(err)
	}
	if err = f.store.RecordCommand(f.ctxA, in.Run, "cmd-1", ""); err != nil {
		t.Errorf("RecordCommand again: %v", err)
	}
	if r := f.runRow(t, f.ctxA, in.Run); r.CommandID != "cmd-1" || r.UnknownReason != "backend unreachable" {
		t.Errorf("command after a repeat: %q, %q", r.CommandID, r.UnknownReason)
	}
	if err = f.store.RecordCommand(f.ctxA, in.Run, "cmd-2", ""); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("RecordCommand with another command: err = %v, want ErrInvalidRequest", err)
	}
	if err = f.store.RecordCommand(f.ctxB, in.Run, "cmd-1", ""); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("RecordCommand in the other tenant: err = %v, want ErrUnknownRun", err)
	}

	retry := startInput(key, agent.KindEngineer, owner)
	retry.Message = "other"
	got = f.begin(t, f.ctxA, retry)
	want = port.BegunRun{
		Session: in.Session, Run: in.Run, Existing: true, Message: in.Message, CommandLine: in.CommandLine,
		CommandID: "cmd-1", UnknownReason: "backend unreachable",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("retried start = %+v, want %+v", got, want)
	}
	if n := f.count(t, f.ctxA, &SessionRow{}, "id = ?", string(retry.Session)); n != 0 {
		t.Errorf("the retried start created its session")
	}
	if n := f.count(t, f.ctxA, &RunRow{}, "1 = 1"); n != 1 {
		t.Errorf("%d runs after the retried start, want 1", n)
	}
	inB := startInput(key, agent.KindEngineer, owner)
	if gotB := f.begin(t, f.ctxB, inB); gotB.Existing || gotB.Session != inB.Session {
		t.Errorf("the same key in the other tenant = %+v, want a new session", gotB)
	}

	f.finish(t, f.ctxA, in.Run, in.Session)
	f.clock.Advance(time.Minute)
	resume := resumeInput(newKey(), in.Session)
	got = f.begin(t, f.ctxA, resume)
	want = port.BegunRun{Session: in.Session, Run: resume.Run, Message: resume.Message, CommandLine: resume.CommandLine}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("resume = %+v, want %+v", got, want)
	}
	if r := f.runRow(t, f.ctxA, resume.Run); !r.StartedAt.Equal(t0.Add(time.Minute)) || r.FreshTranscript {
		t.Errorf("resumed run row %+v", r)
	}
	again := resumeInput(resume.Key, in.Session)
	if got = f.begin(t, f.ctxA, again); !got.Existing || got.Run != resume.Run {
		t.Errorf("repeated resume = %+v, want the recorded run", got)
	}
	rec, err := f.store.Session(f.ctxA, nil, in.Session)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != agent.SessionRunning || !slices.Equal(rec.Runs, []ids.RunID{in.Run, resume.Run}) {
		t.Errorf("session record %+v", rec)
	}
}

// TestBeginRunTokenDigest checks that BeginRun stores the token digest with
// the run, so that IdentifyToken finds the run without SetRunToken, and that a
// repeated call keeps the digest stored first.
func TestBeginRunTokenDigest(t *testing.T) {
	f := newWriteFixture(t)
	in := startInput(newKey(), agent.KindEngineer, engineerOwner())
	in.TokenDigest = "digest-1"
	f.begin(t, f.ctxA, in)
	got, err := f.store.IdentifyToken(context.Background(), "digest-1")
	if err != nil || got.Run != in.Run || got.Tenant != tenantA || !got.Live {
		t.Fatalf("IdentifyToken after BeginRun = %+v, %v; want the live run %s of tenant A", got, err, in.Run)
	}
	again := in
	again.TokenDigest = "digest-2"
	if rerun := f.begin(t, f.ctxA, again); !rerun.Existing || rerun.Run != in.Run {
		t.Errorf("repeated BeginRun = %+v, want the recorded run", rerun)
	}
	if r := f.runRow(t, f.ctxA, in.Run); r.TokenDigest != "digest-1" {
		t.Errorf("digest after the repeated call %q, want digest-1", r.TokenDigest)
	}
	if _, err := f.store.IdentifyToken(f.ctxA, "digest-2"); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("the repeated call's digest: err = %v, want ErrUnknownRun", err)
	}
}

// TestRunStateEndedArchitect checks that RunState and OpenRuns give the mode
// of a run resuming an ended architect, and no mode for another run.
func TestRunStateEndedArchitect(t *testing.T) {
	f := newWriteFixture(t)
	arch := startInput(newKey(), agent.KindArchitect, engineerOwner())
	f.begin(t, f.ctxA, arch)
	f.finish(t, f.ctxA, arch.Run, arch.Session)
	if _, err := f.store.EndSession(f.ctxA, arch.Session, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(time.Minute)
	reply := resumeInput(newKey(), arch.Session)
	reply.EndedArchitect = agent.EndedReplyOnly
	f.begin(t, f.ctxA, reply)
	f.clock.Advance(time.Minute)
	other := startInput(newKey(), agent.KindEngineer, engineerOwner())
	other.EndedArchitect = agent.EndedReopen
	f.begin(t, f.ctxA, other)

	want := map[ids.RunID]agent.EndedArchitectMode{reply.Run: agent.EndedReplyOnly, other.Run: ""}
	for run, mode := range want {
		state, err := f.store.RunState(f.ctxA, run)
		if err != nil {
			t.Fatal(err)
		}
		if state.EndedArchitect != mode {
			t.Errorf("RunState of run %s: EndedArchitect %q, want %q", run, state.EndedArchitect, mode)
		}
	}
	open, err := f.store.OpenRuns(f.ctxA)
	if err != nil {
		t.Fatal(err)
	}
	if len(open) != len(want) {
		t.Fatalf("OpenRuns returned %d runs, want %d", len(open), len(want))
	}
	for _, state := range open {
		if mode, ok := want[state.Run.ID]; !ok || state.EndedArchitect != mode {
			t.Errorf("OpenRuns, run %s: EndedArchitect %q, want %q", state.Run.ID, state.EndedArchitect, mode)
		}
	}
}

// TestBeginRunKeyConflict checks that keys and session identifiers recorded
// for another session or operation are refused and change nothing.
func TestBeginRunKeyConflict(t *testing.T) {
	f := newWriteFixture(t)
	start := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, start)
	f.finish(t, f.ctxA, start.Run, start.Session)
	other := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, other)
	f.finish(t, f.ctxA, other.Run, other.Session)
	resume := resumeInput(newKey(), start.Session)
	f.begin(t, f.ctxA, resume)
	f.finish(t, f.ctxA, resume.Run, start.Session)
	released := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, released)
	if err := f.store.RecordNotStarted(f.ctxA, released.Run, agent.NotStartedNoCapacity, nil, ""); err != nil {
		t.Fatal(err)
	}
	taken := startInput(newKey(), agent.KindEngineer, engineerOwner())
	taken.Session = other.Session

	for _, c := range []struct {
		name string
		in   port.BeginRun
	}{
		{"start key resuming its session", resumeInput(start.Key, start.Session)},
		{"resume key starting", startInput(resume.Key, agent.KindEngineer, engineerOwner())},
		{"resume key on another session", resumeInput(resume.Key, other.Session)},
		{"released start key resuming", resumeInput(released.Key, other.Session)},
		{"new session that exists", taken},
	} {
		t.Run(c.name, func(t *testing.T) {
			runs := f.count(t, f.ctxA, &RunRow{}, "1 = 1")
			seq := f.changes.ChangeSeq()
			if _, err := f.store.BeginRun(f.ctxA, c.in); !errors.Is(err, agent.ErrKeyConflict) {
				t.Fatalf("err = %v, want ErrKeyConflict", err)
			}
			if n := f.count(t, f.ctxA, &RunRow{}, "1 = 1"); n != runs || f.changes.ChangeSeq() != seq {
				t.Errorf("runs %d -> %d, sequence %d -> %d; want both unchanged", runs, n, seq, f.changes.ChangeSeq())
			}
			if s := f.sessionRow(t, f.ctxA, other.Session); s.State != agent.SessionIdle {
				t.Errorf("session state %s, want idle", s.State)
			}
		})
	}
}

// TestBeginRunKeyConflictNamesHolder checks that a key conflict the store
// decides names the key and the session and run that hold it.
func TestBeginRunKeyConflictNamesHolder(t *testing.T) {
	f := newWriteFixture(t)
	start := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, start)
	f.finish(t, f.ctxA, start.Run, start.Session)
	resume := resumeInput(newKey(), start.Session)
	f.begin(t, f.ctxA, resume)
	f.finish(t, f.ctxA, resume.Run, start.Session)
	other := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, other)
	f.finish(t, f.ctxA, other.Run, other.Session)
	released := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, released)
	if err := f.store.RecordNotStarted(f.ctxA, released.Run, agent.NotStartedNoCapacity, nil, ""); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		name string
		in   port.BeginRun
		want agent.KeyConflictError
	}{
		{
			"start key resuming its session", resumeInput(start.Key, start.Session),
			agent.KeyConflictError{Key: start.Key, Session: start.Session, Run: start.Run},
		},
		{
			"resume key on another session", resumeInput(resume.Key, other.Session),
			agent.KeyConflictError{Key: resume.Key, Session: start.Session, Run: resume.Run},
		},
		{
			"resume key starting", startInput(resume.Key, agent.KindEngineer, engineerOwner()),
			agent.KeyConflictError{Key: resume.Key, Session: start.Session, Run: resume.Run},
		},
		{
			"released start key resuming", resumeInput(released.Key, other.Session),
			agent.KeyConflictError{Key: released.Key, Session: released.Session},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := f.store.BeginRun(f.ctxA, c.in)
			var kce *agent.KeyConflictError
			if !errors.As(err, &kce) || *kce != c.want {
				t.Fatalf("err = %v, want %+v", err, c.want)
			}
			if !errors.Is(err, agent.ErrKeyConflict) {
				t.Errorf("errors.Is(%v, ErrKeyConflict) is false", err)
			}
		})
	}
}

// TestBeginRunSessionStates checks which session states a resume accepts and
// the error for each it refuses.
func TestBeginRunSessionStates(t *testing.T) {
	f := newWriteFixture(t)
	if _, err := f.store.BeginRun(f.ctxA, resumeInput(newKey(), ids.New[ids.SessionID]())); !errors.Is(err, agent.ErrUnknownSession) {
		t.Errorf("unknown session: err = %v, want ErrUnknownSession", err)
	}
	eng := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, eng)
	if _, err := f.store.BeginRun(f.ctxB, resumeInput(newKey(), eng.Session)); !errors.Is(err, agent.ErrUnknownSession) {
		t.Errorf("the other tenant's session: err = %v, want ErrUnknownSession", err)
	}
	if _, err := f.store.BeginRun(f.ctxA, resumeInput(newKey(), eng.Session)); !errors.Is(err, agent.ErrSessionRunning) {
		t.Errorf("running session: err = %v, want ErrSessionRunning", err)
	}

	f.finish(t, f.ctxA, eng.Run, eng.Session)
	idle := resumeInput(newKey(), eng.Session)
	idle.EndedArchitect = agent.EndedReopen
	f.begin(t, f.ctxA, idle)
	if r := f.runRow(t, f.ctxA, idle.Run); r.EndedArchitect != "" {
		t.Errorf("EndedArchitect on an idle session kept as %q", r.EndedArchitect)
	}
	f.finish(t, f.ctxA, idle.Run, eng.Session)
	if _, err := f.store.EndSession(f.ctxA, eng.Session, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	endedEng := resumeInput(newKey(), eng.Session)
	endedEng.EndedArchitect = agent.EndedReopen
	if _, err := f.store.BeginRun(f.ctxA, endedEng); !errors.Is(err, agent.ErrSessionEnded) {
		t.Errorf("ended engineer: err = %v, want ErrSessionEnded", err)
	}

	arch := startInput(newKey(), agent.KindArchitect, engineerOwner())
	f.begin(t, f.ctxA, arch)
	f.finish(t, f.ctxA, arch.Run, arch.Session)
	if _, err := f.store.EndSession(f.ctxA, arch.Session, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	_, err := f.store.BeginRun(f.ctxA, resumeInput(newKey(), arch.Session))
	if !errors.Is(err, agent.ErrSessionEnded) || !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("ended architect without EndedArchitect: err = %v, want ErrSessionEnded and ErrInvalidRequest", err)
	}
	reply := resumeInput(newKey(), arch.Session)
	reply.EndedArchitect = agent.EndedReplyOnly
	f.begin(t, f.ctxA, reply)
	if s := f.sessionRow(t, f.ctxA, arch.Session); s.State != agent.SessionRunning || s.EndedAt != nil {
		t.Errorf("resumed ended architect: state %s, ended %v", s.State, s.EndedAt)
	}
	if r := f.runRow(t, f.ctxA, reply.Run); r.EndedArchitect != agent.EndedReplyOnly {
		t.Errorf("run's ended-architect mode %q, want reply_only", r.EndedArchitect)
	}
}

// TestNotStartedReleasesKey checks that a run that did not start records its
// outcome, restores its session's state and lets its key register a new run on
// the same session.
func TestNotStartedReleasesKey(t *testing.T) {
	f := newWriteFixture(t)
	owner := engineerOwner()
	key := newKey()
	first := startInput(key, agent.KindEngineer, owner)
	f.begin(t, f.ctxA, first)
	f.clock.Advance(time.Minute)
	if err := f.store.RecordNotStarted(f.ctxA, first.Run, agent.NotStartedCredentialsMissing, []string{"github"}, "github is not in the catalog"); err != nil {
		t.Fatal(err)
	}
	wantOutcome := &agent.Outcome{
		Kind: agent.OutcomeNotStarted, NotStartedReason: agent.NotStartedCredentialsMissing,
		MissingCredentials: []string{"github"}, Problems: []string{"github is not in the catalog"},
	}
	r := f.runRow(t, f.ctxA, first.Run)
	if r.IdempotencyKey != "" || r.OutcomeKind == nil || *r.OutcomeKind != agent.OutcomeNotStarted ||
		!reflect.DeepEqual(r.Outcome, wantOutcome) || r.EndedAt == nil || !r.EndedAt.Equal(t0.Add(time.Minute)) {
		t.Errorf("not-started run row %+v, outcome %+v", r, r.Outcome)
	}
	if s := f.sessionRow(t, f.ctxA, first.Session); s.State != agent.SessionIdle || s.EndedAt != nil {
		t.Errorf("session after a first run did not start: %s, %v", s.State, s.EndedAt)
	}
	if err := f.store.RecordNotStarted(f.ctxA, first.Run, agent.NotStartedNoCapacity, nil, ""); err != nil {
		t.Errorf("repeat: %v", err)
	}
	if r := f.runRow(t, f.ctxA, first.Run); !reflect.DeepEqual(r.Outcome, wantOutcome) {
		t.Errorf("a repeat changed the outcome to %+v", r.Outcome)
	}
	if err := f.store.RecordNotStarted(f.ctxA, ids.New[ids.RunID](), agent.NotStartedNoCapacity, nil, ""); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("unknown run: err = %v, want ErrUnknownRun", err)
	}

	retry := startInput(key, agent.KindEngineer, owner)
	got := f.begin(t, f.ctxA, retry)
	if got.Existing || got.Session != first.Session || got.Run != retry.Run {
		t.Errorf("start after release = %+v, want a new run on session %s", got, first.Session)
	}
	if n := f.count(t, f.ctxA, &SessionRow{}, "id = ?", string(retry.Session)); n != 0 {
		t.Errorf("the retried start created its session")
	}
	if got := f.begin(t, f.ctxA, startInput(key, agent.KindEngineer, owner)); !got.Existing || got.Run != retry.Run {
		t.Errorf("start with the key held again = %+v, want the new run", got)
	}

	arch := startInput(newKey(), agent.KindArchitect, engineerOwner())
	f.begin(t, f.ctxA, arch)
	f.finish(t, f.ctxA, arch.Run, arch.Session)
	if _, err := f.store.EndSession(f.ctxA, arch.Session, t0); err != nil {
		t.Fatal(err)
	}
	reopen := resumeInput(newKey(), arch.Session)
	reopen.EndedArchitect = agent.EndedReopen
	f.begin(t, f.ctxA, reopen)
	f.clock.Advance(time.Minute)
	if err := f.store.RecordNotStarted(f.ctxA, reopen.Run, agent.NotStartedSandboxUnavailable, nil, ""); err != nil {
		t.Fatal(err)
	}
	if r := f.runRow(t, f.ctxA, reopen.Run); r.Outcome == nil || r.Outcome.Problems != nil {
		t.Errorf("outcome without detail %+v", r.Outcome)
	}
	if s := f.sessionRow(t, f.ctxA, arch.Session); s.State != agent.SessionEnded || s.EndedAt == nil || !s.EndedAt.Equal(t0.Add(2*time.Minute)) {
		t.Errorf("ended architect after the resume did not start: %s, %v", s.State, s.EndedAt)
	}
	again := resumeInput(reopen.Key, arch.Session)
	again.EndedArchitect = agent.EndedReopen
	if got := f.begin(t, f.ctxA, again); got.Existing || got.Session != arch.Session || got.Run != again.Run {
		t.Errorf("resume after release = %+v, want a new run", got)
	}

	for _, stream := range []agent.ChangeStream{agent.AssistantStream, agent.ProjectStream(owner.Project)} {
		if got := f.streamChanges(t, f.ctxA, stream); len(got) != 0 {
			t.Errorf("stream %s has changes %+v, want none", stream, got)
		}
	}
}

// TestConcurrentBeginRunOneWins checks that of runs begun at once on one
// session, or started at once under one key, exactly one is registered.
func TestConcurrentBeginRunOneWins(t *testing.T) {
	f := newWriteFixture(t)
	const n = 8
	base := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, base)
	f.finish(t, f.ctxA, base.Run, base.Session)

	race := func(input func() port.BeginRun) ([]port.BegunRun, []error) {
		got, errs := make([]port.BegunRun, n), make([]error, n)
		inputs := make([]port.BeginRun, n)
		for i := range inputs {
			inputs[i] = input()
		}
		var wg sync.WaitGroup
		gate := make(chan struct{})
		for i := range n {
			wg.Go(func() {
				<-gate
				got[i], errs[i] = f.store.BeginRun(f.ctxA, inputs[i])
			})
		}
		close(gate)
		wg.Wait()
		return got, errs
	}

	got, errs := race(func() port.BeginRun { return resumeInput(newKey(), base.Session) })
	var winner ids.RunID
	for i, err := range errs {
		switch {
		case err == nil && winner == "":
			winner = got[i].Run
		case err == nil:
			t.Errorf("a second resume won: %+v", got[i])
		case !errors.Is(err, agent.ErrSessionRunning):
			t.Errorf("losing resume: err = %v, want ErrSessionRunning", err)
		}
	}
	if winner == "" {
		t.Fatal("no resume won")
	}
	if n := f.count(t, f.ctxA, &RunRow{}, "session_id = ?", string(base.Session)); n != 2 {
		t.Errorf("%d runs on the session, want 2", n)
	}

	f.finish(t, f.ctxA, winner, base.Session)
	key := newKey()
	got, errs = race(func() port.BeginRun { return resumeInput(key, base.Session) })
	checkOneRun(t, got, errs)

	key = newKey()
	owner := engineerOwner()
	got, errs = race(func() port.BeginRun { return startInput(key, agent.KindEngineer, owner) })
	checkOneRun(t, got, errs)
	if n := f.count(t, f.ctxA, &SessionRow{}, "start_key = ?", string(key)); n != 1 {
		t.Errorf("%d sessions for one start key, want 1", n)
	}
}

// checkOneRun checks that every call succeeded with the same session and run
// and that exactly one registered it.
func checkOneRun(t *testing.T, got []port.BegunRun, errs []error) {
	t.Helper()
	fresh := 0
	for i, err := range errs {
		if err != nil {
			t.Errorf("call %d: %v", i, err)
			continue
		}
		if got[i].Run != got[0].Run || got[i].Session != got[0].Session {
			t.Errorf("call %d got %+v, call 0 %+v", i, got[i], got[0])
		}
		if !got[i].Existing {
			fresh++
		}
	}
	if fresh != 1 {
		t.Errorf("%d calls registered a run, want 1", fresh)
	}
}

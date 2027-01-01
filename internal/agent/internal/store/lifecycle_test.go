package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// checkPositions checks that changes hold positions 1..n in order and that key
// gives each change a different value.
func checkPositions[K comparable](t *testing.T, changes []agent.RunChange, n int, key func(agent.RunChange) K) {
	t.Helper()
	if len(changes) != n {
		t.Fatalf("%d changes, want %d", len(changes), n)
	}
	seen := make(map[K]bool)
	for i, c := range changes {
		if c.Seq != uint64(i+1) {
			t.Errorf("change %d at position %d", i, c.Seq)
		}
		if seen[key(c)] {
			t.Errorf("change %v recorded twice", key(c))
		}
		seen[key(c)] = true
	}
}

// TestChangePositionsNoGaps checks that concurrent appends leave each stream of
// each tenant at positions 1..n without gaps or repeats.
func TestChangePositionsNoGaps(t *testing.T) {
	f := newWriteFixture(t)
	const n = 12
	sessions := make([]ids.SessionID, n)
	for i := range sessions {
		s := newSession(agent.KindAssistant, "", "", t0)
		s.ConversationID = ids.New[ids.ConversationID]()
		f.put(t, f.ctxA, s)
		sessions[i] = s.ID
	}
	project := ids.New[ids.ProjectID]()
	var wg sync.WaitGroup
	gate := make(chan struct{})
	errs := make([]error, 2*n)
	for i := range n {
		wg.Go(func() {
			<-gate
			_, errs[i] = f.store.EndSession(f.ctxA, sessions[i], t0)
		})
		wg.Go(func() {
			<-gate
			errs[n+i] = f.store.write(f.ctxA, func(_ context.Context, tx *gorm.DB) error {
				c := agent.RunChange{Kind: agent.ChangeQuestionAsked, At: t0, Question: agent.QuestionID(fmt.Sprint(i))}
				_, err := appendChange(tx, questionStream(project), c)
				return err
			})
		})
	}
	close(gate)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("append %d: %v", i, err)
		}
	}
	assistant := f.streamChanges(t, f.ctxA, agent.AssistantStream)
	checkPositions(t, assistant, n, func(c agent.RunChange) ids.SessionID { return c.Session })
	questions := f.streamChanges(t, f.ctxA, agent.ProjectStream(project))
	checkPositions(t, questions, n, func(c agent.RunChange) agent.QuestionID { return c.Question })

	b := newSession(agent.KindAssistant, "", "", t0)
	b.ConversationID = ids.New[ids.ConversationID]()
	f.put(t, f.ctxB, b)
	if _, err := f.store.EndSession(f.ctxB, b.ID, t0); err != nil {
		t.Fatal(err)
	}
	if got := f.streamChanges(t, f.ctxB, agent.AssistantStream); len(got) != 1 || got[0].Seq != 1 || got[0].Session != b.ID {
		t.Errorf("the other tenant's assistant stream: %+v, want one change at position 1", got)
	}

	err := f.store.write(f.ctxA, func(_ context.Context, tx *gorm.DB) error {
		c := agent.RunChange{Kind: agent.ChangeOutcome, At: t0, Outcome: &agent.Outcome{Kind: agent.OutcomeNotStarted}}
		_, err := appendChange(tx, agent.AssistantStream, c)
		return err
	})
	if !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("not_started outcome change: err = %v, want ErrInvalidRequest", err)
	}
}

// TestWritesBumpAfterCommit checks that a write raises the change sequence by
// one after its commit, not inside the transaction or after a rollback.
func TestWritesBumpAfterCommit(t *testing.T) {
	f := newWriteFixture(t)
	before := f.changes.ChangeSeq()
	s := newSession(agent.KindDispatcher, ids.New[ids.ProjectID](), "", t0)
	err := f.store.write(f.ctxA, func(_ context.Context, tx *gorm.DB) error {
		if got := f.changes.ChangeSeq(); got != before {
			t.Errorf("sequence inside the transaction %d, want %d", got, before)
		}
		return tx.Create(s).Error
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := f.changes.ChangeSeq(); got != before+1 {
		t.Errorf("sequence after the commit %d, want %d", got, before+1)
	}

	errRollback := errors.New("roll back")
	lost := newSession(agent.KindDispatcher, ids.New[ids.ProjectID](), "", t0)
	err = f.store.write(f.ctxA, func(_ context.Context, tx *gorm.DB) error {
		if cerr := tx.Create(lost).Error; cerr != nil {
			return cerr
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("rolled back write: err = %v", err)
	}
	if got := f.changes.ChangeSeq(); got != before+1 {
		t.Errorf("sequence after the rollback %d, want %d", got, before+1)
	}
	if n := f.count(t, f.ctxA, &SessionRow{}, "id = ?", string(lost.ID)); n != 0 {
		t.Errorf("the rolled back row was kept")
	}

	seq := f.changes.ChangeSeq()
	in := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, in)
	if err := f.store.SetSandbox(f.ctxA, in.Session, "sb"); err != nil {
		t.Fatal(err)
	}
	if got := f.changes.ChangeSeq(); got != seq+2 {
		t.Errorf("sequence after two writes %d, want %d", got, seq+2)
	}
	if err := f.store.SetSandbox(f.ctxA, ids.New[ids.SessionID](), "sb"); !errors.Is(err, agent.ErrUnknownSession) {
		t.Errorf("SetSandbox of an unknown session: err = %v", err)
	}
	if _, err := f.store.BeginRun(f.ctxA, resumeInput(newKey(), in.Session)); !errors.Is(err, agent.ErrSessionRunning) {
		t.Errorf("BeginRun on a running session: err = %v", err)
	}
	if got := f.changes.ChangeSeq(); got != seq+2 {
		t.Errorf("sequence after two refused writes %d, want %d", got, seq+2)
	}
}

// TestEndSessionAssistantChange checks that EndSession ends an idle session
// once and appends session_ended only for an assistant session.
func TestEndSessionAssistantChange(t *testing.T) {
	f := newWriteFixture(t)
	in := startInput(newKey(), agent.KindAssistant, agent.Owner{Conversation: ids.New[ids.ConversationID]()})
	f.begin(t, f.ctxA, in)
	at := t0.Add(3 * time.Hour).In(time.FixedZone("east", 3600))
	if _, err := f.store.EndSession(f.ctxA, in.Session, at); !errors.Is(err, agent.ErrSessionRunning) {
		t.Errorf("running session: err = %v, want ErrSessionRunning", err)
	}
	f.finish(t, f.ctxA, in.Run, in.Session)

	already, err := f.store.EndSession(f.ctxA, in.Session, at)
	if err != nil || already {
		t.Fatalf("EndSession = %v, %v; want false, nil", already, err)
	}
	if s := f.sessionRow(t, f.ctxA, in.Session); s.State != agent.SessionEnded || s.EndedAt == nil || !s.EndedAt.Equal(at) {
		t.Errorf("ended session %s at %v", s.State, s.EndedAt)
	}
	got := f.streamChanges(t, f.ctxA, agent.AssistantStream)
	if len(got) != 1 || got[0].Seq != 1 || got[0].Kind != agent.ChangeSessionEnded || !got[0].At.Equal(at) ||
		got[0].Session != in.Session || got[0].Run != "" || got[0].Outcome != nil {
		t.Errorf("assistant stream %+v, want one session_ended", got)
	}

	already, err = f.store.EndSession(f.ctxA, in.Session, at.Add(time.Hour))
	if err != nil || !already {
		t.Errorf("repeat = %v, %v; want true, nil", already, err)
	}
	if got := f.streamChanges(t, f.ctxA, agent.AssistantStream); len(got) != 1 {
		t.Errorf("a repeat appended: %+v", got)
	}
	if s := f.sessionRow(t, f.ctxA, in.Session); !s.EndedAt.Equal(at) {
		t.Errorf("a repeat moved the end time to %v", s.EndedAt)
	}

	project := ids.New[ids.ProjectID]()
	d := startInput(newKey(), agent.KindDispatcher, agent.Owner{Project: project})
	f.begin(t, f.ctxA, d)
	f.finish(t, f.ctxA, d.Run, d.Session)
	if already, err := f.store.EndSession(f.ctxA, d.Session, at); err != nil || already {
		t.Errorf("dispatcher EndSession = %v, %v", already, err)
	}
	if got := f.streamChanges(t, f.ctxA, agent.ProjectStream(project)); len(got) != 0 {
		t.Errorf("a dispatcher's end appended %+v", got)
	}
	if _, err := f.store.EndSession(f.ctxB, in.Session, at); !errors.Is(err, agent.ErrUnknownSession) {
		t.Errorf("the other tenant's session: err = %v, want ErrUnknownSession", err)
	}
}

// TestSetRunTokenReplaces checks that SetRunToken, SetSandbox and
// SetBriefVersion replace the earlier value and refuse what the tenant lacks.
func TestSetRunTokenReplaces(t *testing.T) {
	f := newWriteFixture(t)
	in := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxA, in)

	if err := f.store.SetRunToken(f.ctxA, in.Run, "digest-1"); err != nil {
		t.Fatal(err)
	}
	if c, err := f.store.IdentifyToken(context.Background(), "digest-1"); err != nil || c.Run != in.Run || c.Tenant != tenantA {
		t.Errorf("IdentifyToken(digest-1) = %+v, %v", c, err)
	}
	if err := f.store.SetRunToken(f.ctxA, in.Run, "digest-2"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.IdentifyToken(context.Background(), "digest-1"); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("the replaced digest: err = %v, want ErrUnknownRun", err)
	}
	if c, err := f.store.IdentifyToken(context.Background(), "digest-2"); err != nil || c.Run != in.Run {
		t.Errorf("IdentifyToken(digest-2) = %+v, %v", c, err)
	}
	for _, c := range []struct {
		ctx context.Context
		run ids.RunID
	}{{f.ctxB, in.Run}, {f.ctxA, ids.New[ids.RunID]()}} {
		if err := f.store.SetRunToken(c.ctx, c.run, "digest-3"); !errors.Is(err, agent.ErrUnknownRun) {
			t.Errorf("SetRunToken(%s): err = %v, want ErrUnknownRun", c.run, err)
		}
	}

	for _, v := range []string{"1", "2"} {
		if err := f.store.SetSandbox(f.ctxA, in.Session, ids.SandboxID("sb-"+v)); err != nil {
			t.Fatal(err)
		}
		if err := f.store.SetBriefVersion(f.ctxA, in.Session, "v"+v); err != nil {
			t.Fatal(err)
		}
	}
	state, err := f.store.RunState(f.ctxA, in.Run)
	if err != nil {
		t.Fatal(err)
	}
	if state.Session.SandboxID != "sb-2" || state.BriefVersion != "v2" {
		t.Errorf("sandbox %q, brief version %q; want sb-2, v2", state.Session.SandboxID, state.BriefVersion)
	}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		session := in.Session
		if ctx == f.ctxA {
			session = ids.New[ids.SessionID]()
		}
		errs := []error{f.store.SetSandbox(ctx, session, "sb"), f.store.SetBriefVersion(ctx, session, "v")}
		if slices.ContainsFunc(errs, func(err error) bool { return !errors.Is(err, agent.ErrUnknownSession) }) {
			t.Errorf("setting session %s: %v, want ErrUnknownSession", session, errs)
		}
	}
}

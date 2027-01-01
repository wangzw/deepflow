package runner

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// errHostPath is a failure whose text holds a host path.
var errHostPath = errors.New("write failed: /var/lib/deepflow/db is locked")

// idleSession registers, in the store fake, an engineer session whose only
// run has ended in after.
func idleSession(t *testing.T, g *rig, after agent.SessionState) ids.SessionID {
	t.Helper()
	b := g.beginRun(t)
	err := g.store.RecordOutcome(g.ctx, port.OutcomeInput{
		Run: b.Run, Outcome: agent.Outcome{Kind: agent.OutcomeValidResult}, SessionAfter: after,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b.Session
}

// withSandbox creates a running sandbox in the exec fake and records it as
// session's in the store fake.
func withSandbox(t *testing.T, g *rig, session ids.SessionID) ids.SandboxID {
	t.Helper()
	id, err := g.exec.CreateSandbox(g.ctx, port.SandboxSpec{Key: ids.IdempotencyKey("sandbox-" + string(session)), Session: session})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.store.SetSandbox(g.ctx, session, id); err != nil {
		t.Fatal(err)
	}
	return id
}

func sessionOf(t *testing.T, g *rig, session ids.SessionID) agent.SessionRecord {
	t.Helper()
	s, err := g.store.Session(g.ctx, nil, session)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkNoRawText(t *testing.T, err error) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), "/var/lib") {
		t.Errorf("error %q holds the store's text", err)
	}
}

// TestEndRejectsRunning checks that End refuses a running session, an
// unknown one and a failing store without the store's text and touches no
// sandbox.
func TestEndRejectsRunning(t *testing.T) {
	for _, tc := range []struct {
		name    string
		running bool
		fail    error
		want    error
	}{
		{"running", true, nil, agent.ErrSessionRunning},
		{"running, reported with a host path", false, fmt.Errorf("%w: %w", agent.ErrSessionRunning, errHostPath), agent.ErrSessionRunning},
		{"store failure", false, errHostPath, errHostPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newRig(t)
			var session ids.SessionID
			state := agent.SessionIdle
			if tc.running {
				session, state = g.beginRun(t).Session, agent.SessionRunning
			} else {
				session = idleSession(t, g, agent.SessionIdle)
			}
			sandbox := withSandbox(t, g, session)
			if tc.fail != nil {
				g.store.fail("EndSession", tc.fail)
			}
			err := g.r.End(g.ctx, session)
			if !errors.Is(err, tc.want) {
				t.Errorf("End: %v, want %v", err, tc.want)
			}
			checkNoRawText(t, err)
			if s := sessionOf(t, g, session); s.State != state {
				t.Errorf("session %s, want %s", s.State, state)
			}
			if n := len(g.exec.callsOf("DestroySandbox")); n != 0 || g.exec.sandboxStateOf(sandbox) != sandboxRunning {
				t.Errorf("%d DestroySandbox calls, sandbox %s", n, g.exec.sandboxStateOf(sandbox))
			}
		})
	}
	t.Run("unknown session", func(t *testing.T) {
		g := newRig(t)
		if err := g.r.End(g.ctx, ids.New[ids.SessionID]()); !errors.Is(err, agent.ErrUnknownSession) {
			t.Errorf("End: %v, want %v", err, agent.ErrUnknownSession)
		}
	})
}

// TestEndDestroysSandbox checks that End ends an idle session at the clock's
// time and destroys its sandbox at the session's sandbox turn, that a failed
// destruction is logged by class and still returns nil, and that a session
// without a sandbox needs no exec call.
func TestEndDestroysSandbox(t *testing.T) {
	t.Run("at the sandbox turn", func(t *testing.T) {
		g := newRig(t)
		session := idleSession(t, g, agent.SessionIdle)
		sandbox := withSandbox(t, g, session)
		release, err := g.r.sandboxTurn(g.ctx, session)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- g.r.End(g.ctx, session) }()
		g.store.await(t, "EndSession", func() bool { return countLocked(&g.store.recorder, "EndSession") > 0 })
		select {
		case err := <-done:
			t.Fatalf("End returned %v while the sandbox turn was held", err)
		default:
		}
		if n := len(g.exec.callsOf("DestroySandbox")); n != 0 {
			t.Errorf("%d DestroySandbox calls while the sandbox turn was held", n)
		}
		release()
		if err := receive(t, "End", done); err != nil {
			t.Fatalf("End: %v", err)
		}
		if st := g.exec.sandboxStateOf(sandbox); st != sandboxDestroyed {
			t.Errorf("sandbox %s, want destroyed", st)
		}
		if s := sessionOf(t, g, session); s.State != agent.SessionEnded || !s.EndedAt.Equal(g.clock.Now()) {
			t.Errorf("session %s ended at %v, want ended at %v", s.State, s.EndedAt, g.clock.Now())
		}
	})
	t.Run("destroy failure", func(t *testing.T) {
		g := newRig(t)
		session := idleSession(t, g, agent.SessionIdle)
		withSandbox(t, g, session)
		g.exec.fail("DestroySandbox", errHostPath)
		if err := g.r.End(g.ctx, session); err != nil {
			t.Fatalf("End: %v", err)
		}
		if s := sessionOf(t, g, session); s.State != agent.SessionEnded {
			t.Errorf("session %s, want ended", s.State)
		}
		logs := g.logs.String()
		if !strings.Contains(logs, "destroy the sandbox") || !strings.Contains(logs, errorClass(errHostPath)) || !strings.Contains(logs, string(session)) {
			t.Errorf("no log line naming the session and the error's class:\n%s", logs)
		}
		if strings.Contains(logs, "/var/lib") {
			t.Errorf("the log holds the error text:\n%s", logs)
		}
	})
	t.Run("no sandbox", func(t *testing.T) {
		g := newRig(t)
		session := idleSession(t, g, agent.SessionIdle)
		if err := g.r.End(g.ctx, session); err != nil {
			t.Fatalf("End: %v", err)
		}
		if s := sessionOf(t, g, session); s.State != agent.SessionEnded {
			t.Errorf("session %s, want ended", s.State)
		}
		if n := len(g.exec.callsOf("DestroySandbox")); n != 0 {
			t.Errorf("%d DestroySandbox calls, want none", n)
		}
	})
}

// TestEndIdempotent checks that ending an ended session returns nil and
// changes nothing, whether End or the session's last run ended it.
func TestEndIdempotent(t *testing.T) {
	t.Run("ended by End", func(t *testing.T) {
		g := newRig(t)
		session := idleSession(t, g, agent.SessionIdle)
		withSandbox(t, g, session)
		if err := g.r.End(g.ctx, session); err != nil {
			t.Fatalf("End: %v", err)
		}
		first := sessionOf(t, g, session)
		g.clock.Advance(time.Minute)
		if err := g.r.End(g.ctx, session); err != nil {
			t.Fatalf("End again: %v", err)
		}
		if n := len(g.exec.callsOf("DestroySandbox")); n != 1 {
			t.Errorf("%d DestroySandbox calls, want 1", n)
		}
		if s := sessionOf(t, g, session); s.State != agent.SessionEnded || !s.EndedAt.Equal(first.EndedAt) {
			t.Errorf("session %s ended at %v, want ended at %v", s.State, s.EndedAt, first.EndedAt)
		}
	})
	t.Run("ended by its run", func(t *testing.T) {
		g := newRig(t)
		session := idleSession(t, g, agent.SessionEnded)
		sandbox := withSandbox(t, g, session)
		if err := g.r.End(g.ctx, session); err != nil {
			t.Fatalf("End: %v", err)
		}
		if len(g.store.callsOf("EndSession")) != 1 || len(g.exec.callsOf("DestroySandbox")) != 0 || g.exec.sandboxStateOf(sandbox) != sandboxRunning {
			t.Errorf("store calls %v, exec calls %v", g.store.methods(), g.exec.methods())
		}
	})
}

// TestEndStopsSuspendRetry checks that ending a session whose suspension
// after the outcome waits to be retried destroys the sandbox and ends the
// retry without another suspension.
func TestEndStopsSuspendRetry(t *testing.T) {
	g := newOutcomeRig(t, agent.KindEngineer)
	g.exec.fail("SuspendSandbox", errBoom)
	g.start(t)
	g.out(t, g.done()...)
	g.exec.endCommand(t, g.cmd, port.EndExited, exitCode(0))
	g.timers(t, 1)
	if err := g.r.End(g.ctx, g.run.Session); err != nil {
		t.Fatalf("End: %v", err)
	}
	g.clock.Advance(g.r.cfg.Settings.RetryInterval)
	receive(t, "the end procedure", g.ended)
	checkSteps(t, g, "RecordOutcome", "DeleteCredential", "SuspendSandbox", "DestroySandbox")
	if st := g.exec.sandboxStateOf(g.sandbox); st != sandboxDestroyed {
		t.Errorf("sandbox %s, want destroyed", st)
	}
	if n := len(g.exec.callsOf("NewTimer")); n != 1 {
		t.Errorf("%d timers, want 1", n)
	}
}

func sameAnswer(a, b agent.Answer) bool {
	return a.Text == b.Text && a.Source == b.Source && a.Run == b.Run && a.At.Equal(b.At)
}

// TestAnswerQuestionKeepsExisting checks that an answer is stored with its
// source and the clock's time and that a later answer gets the first back.
func TestAnswerQuestionKeepsExisting(t *testing.T) {
	g := newRig(t)
	q := agent.QuestionID("q-withdrawn")
	g.store.addQuestion(agent.QuestionRecord{ID: q, Run: g.beginRun(t).Run})
	want := agent.Answer{Text: "The requirement was withdrawn.", Source: agent.AnswerFromEngine, At: g.clock.Now()}
	got, err := g.r.AnswerQuestion(g.ctx, q, want.Text, want.Source)
	if err != nil || !sameAnswer(got, want) {
		t.Fatalf("AnswerQuestion: %+v, %v, want %+v", got, err, want)
	}
	g.clock.Advance(time.Minute)
	got, err = g.r.AnswerQuestion(g.ctx, q, "The session has ended.", agent.AnswerFromUser)
	if err != nil || !sameAnswer(got, want) {
		t.Errorf("AnswerQuestion again: %+v, %v, want %+v", got, err, want)
	}
	if calls := g.store.callsOf("AnswerQuestion"); len(calls) != 2 || !sameAnswer(calls[0].Args[1].(agent.Answer), want) {
		t.Errorf("store calls %+v", calls)
	}
}

// TestAnswerQuestionRejects checks that a source other than the engine or the
// user and a blank or invalid text are refused before the store, and that an
// unknown question and a failing store come back without the store's text.
func TestAnswerQuestionRejects(t *testing.T) {
	g := newRig(t)
	q := agent.QuestionID("q-open")
	g.store.addQuestion(agent.QuestionRecord{ID: q, Run: g.beginRun(t).Run})
	unknownWithPath := fmt.Errorf("%w: %w", agent.ErrUnknownQuestion, errHostPath)
	for _, tc := range []struct {
		name   string
		q      agent.QuestionID
		text   string
		source agent.AnswerSource
		fail   error
		want   error
		store  bool
	}{
		{"source run", q, "yes", agent.AnswerFromRun, nil, agent.ErrInvalidRequest, false},
		{"no source", q, "yes", "", nil, agent.ErrInvalidRequest, false},
		{"unknown source", q, "yes", "bot", nil, agent.ErrInvalidRequest, false},
		{"blank text", q, " \n\t", agent.AnswerFromEngine, nil, agent.ErrInvalidRequest, false},
		{"invalid UTF-8", q, "yes \xff", agent.AnswerFromUser, nil, agent.ErrInvalidRequest, false},
		{"unknown question", "q-missing", "yes", agent.AnswerFromEngine, nil, agent.ErrUnknownQuestion, true},
		{"unknown question, reported with a host path", q, "yes", agent.AnswerFromEngine, unknownWithPath, agent.ErrUnknownQuestion, true},
		{"store failure", q, "yes", agent.AnswerFromUser, errHostPath, errHostPath, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(g.store.callsOf("AnswerQuestion"))
			if tc.fail != nil {
				g.store.fail("AnswerQuestion", tc.fail)
			}
			a, err := g.r.AnswerQuestion(g.ctx, tc.q, tc.text, tc.source)
			if !errors.Is(err, tc.want) || a != (agent.Answer{}) {
				t.Errorf("AnswerQuestion: %+v, %v, want %v", a, err, tc.want)
			}
			checkNoRawText(t, err)
			if called := len(g.store.callsOf("AnswerQuestion")) > before; called != tc.store {
				t.Errorf("store called: %v, want %v", called, tc.store)
			}
		})
	}
	g.store.mu.Lock()
	defer g.store.mu.Unlock()
	if a := g.store.questions[q].Answer; a != nil {
		t.Errorf("question answered: %+v", a)
	}
}

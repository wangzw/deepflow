package intake_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// newDispatchLineRig returns a rig whose dispatcher newDispatcher built and
// start started, after adjust changed its configuration.
func newDispatchLineRig(t *testing.T, adjust ...func(*intake.DispatchConfig)) *dispatchRig {
	t.Helper()
	r := newDispatchRig(t)
	r.d = r.startDispatcher(t, adjust...)
	return r
}

// startDispatcher builds a dispatcher over r's doubles, starts it, lets the
// start pass run as far as it can and stops the dispatcher at cleanup. It
// runs inside a synctest bubble, whose waits every helper of a started
// dispatcher relies on.
func (r *dispatchRig) startDispatcher(t *testing.T, adjust ...func(*intake.DispatchConfig)) *intake.Dispatcher {
	t.Helper()
	c := intake.DispatchConfig{
		DB: r.h, Agent: r.agent, Flow: r.flow,
		Tenants: &dispatchFakeRoster{T: t, Tenants: []tenant.Tenant{{ID: tenantA}, {ID: tenantB}}},
		Digest:  r.digest, Live: r.live, Relay: r.relay, Seq: r.seq, Clock: r.clock, GlobalLimit: 3,
	}
	for _, f := range adjust {
		f(&c)
	}
	d, err := intake.NewDispatcher(c)
	if err != nil {
		t.Fatalf("new dispatcher: %v", err)
	}
	ctx := context.Background()
	if r.logs != nil {
		ctx = log.WithLogger(ctx, slog.New(slog.NewJSONHandler(r.logs, nil)))
	}
	if err := intake.DispatchStart(ctx, d); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { r.stopDispatcher(t, d) })
	synctest.Wait()
	return d
}

// dispatchLogs collects JSON log records; safe for concurrent use.
type dispatchLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *dispatchLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// String returns every record collected.
func (l *dispatchLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// Records returns the records at level that contain every one of parts.
func (l *dispatchLogs) Records(level slog.Level, parts ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		if !strings.Contains(line, `"level":"`+level.String()+`"`) {
			continue
		}
		matched := true
		for _, p := range parts {
			matched = matched && strings.Contains(line, p)
		}
		if matched {
			out = append(out, line)
		}
	}
	return out
}

func (r *dispatchRig) stopDispatcher(t *testing.T, d *intake.Dispatcher) {
	t.Helper()
	if err := intake.DispatchStop(context.Background(), d); err != nil {
		t.Errorf("stop: %v", err)
	}
}

// talking returns a conversation of tenant A whose first words are said.
func (r *dispatchRig) talking(t *testing.T, text string) (context.Context, ids.ConversationID) {
	t.Helper()
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	r.say(t, ctx, conv, text)
	return ctx, conv
}

// wake wakes conv and waits until no line is busy.
func (r *dispatchRig) wake(t *testing.T, conv ids.ConversationID) {
	t.Helper()
	intake.DispatchWake(r.d, conv)
	r.settle(t)
}

// settle waits until every goroutine of the bubble is blocked and fails
// unless no line is passing over its conversation.
func (r *dispatchRig) settle(t *testing.T) {
	t.Helper()
	dispatchSettled(t, "idle lines", func() bool { return intake.DispatchIdle(r.d) })
}

// retryLater checks that one retry is armed and that nothing reaches agent
// before the retry interval has passed, then lets it pass and checks agent
// call number want.
func (r *dispatchRig) retryLater(t *testing.T, want int) {
	t.Helper()
	due := r.clock.Now().Add(intake.DefaultRetryAfter)
	dispatchSettled(t, "a retry timer", func() bool { return intake.DispatchIdle(r.d) && dispatchTimersDue(r.clock, due) == 1 })
	before := len(r.agent.Calls())
	r.clock.Advance(intake.DefaultRetryAfter - time.Second)
	synctest.Wait()
	if n := dispatchTimersDue(r.clock, due); n != 1 {
		t.Fatalf("retries armed before the interval = %d, want 1", n)
	}
	if n := len(r.agent.Calls()); n != before {
		t.Fatalf("agent calls before the interval = %d, want %d", n, before)
	}
	r.clock.Advance(time.Second)
	dispatchSettled(t, fmt.Sprintf("agent call %d", want), func() bool { return len(r.agent.Calls()) >= want })
	r.settle(t)
}

// retryArmed reports whether no line is busy and one timer is due after the
// retry interval from now.
func (r *dispatchRig) retryArmed() bool {
	return intake.DispatchIdle(r.d) && dispatchTimersDue(r.clock, r.clock.Now().Add(intake.DefaultRetryAfter)) == 1
}

// dispatchTimersDue counts the timers of c due at at.
func dispatchTimersDue(c *clocktest.Manual, at time.Time) int {
	n := 0
	for _, d := range c.Deadlines() {
		if d.Equal(at) {
			n++
		}
	}
	return n
}

// dispatchSettled waits until every goroutine of the bubble is blocked and
// fails unless cond holds then.
func dispatchSettled(t *testing.T, what string, cond func() bool) {
	t.Helper()
	synctest.Wait()
	if !cond() {
		t.Fatalf("once every goroutine is blocked: not %s", what)
	}
}

func dispatchKeyOf(t *testing.T, conv ids.ConversationID, n int) ids.IdempotencyKey {
	t.Helper()
	key, err := intake.RunKey(conv, n)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// dispatchHold holds agent calls of one kind until it is opened.
type dispatchHold struct {
	entered chan ids.ConversationID
	release chan struct{}
	once    sync.Once
}

// hold makes r's agent calls of kind op wait until the hold is opened, which
// happens at the latest at cleanup.
func (r *dispatchRig) hold(t *testing.T, op string) *dispatchHold {
	h := &dispatchHold{entered: make(chan ids.ConversationID, 8), release: make(chan struct{})}
	r.agent.Hook = func(c dispatchAgentCall) {
		if c.Op == op {
			h.entered <- c.Conversation
			<-h.release
		}
	}
	t.Cleanup(h.open)
	return h
}

func (h *dispatchHold) open() { h.once.Do(func() { close(h.release) }) }

// next waits until every goroutine of the bubble is blocked and returns the
// conversation of the next held call.
func (h *dispatchHold) next(t *testing.T) ids.ConversationID {
	t.Helper()
	synctest.Wait()
	select {
	case conv := <-h.entered:
		return conv
	default:
		t.Fatal("no agent call is held")
		return ""
	}
}

// TestNewDispatcherChecksConfig checks that a missing dependency or a global
// limit that is not positive is refused.
func TestNewDispatcherChecksConfig(t *testing.T) {
	r := newDispatchRig(t)
	valid := func() intake.DispatchConfig {
		return intake.DispatchConfig{
			DB: r.h, Agent: r.agent, Flow: r.flow, Tenants: &dispatchFakeRoster{T: t},
			Digest: r.digest, Live: r.live, Relay: r.relay, Seq: r.seq, Clock: r.clock, GlobalLimit: 1,
		}
	}
	if _, err := intake.NewDispatcher(valid()); err != nil {
		t.Fatalf("complete configuration: %v", err)
	}
	for name, change := range map[string]func(*intake.DispatchConfig){
		"DB":          func(c *intake.DispatchConfig) { c.DB = nil },
		"Agent":       func(c *intake.DispatchConfig) { c.Agent = nil },
		"Flow":        func(c *intake.DispatchConfig) { c.Flow = nil },
		"Tenants":     func(c *intake.DispatchConfig) { c.Tenants = nil },
		"Digest":      func(c *intake.DispatchConfig) { c.Digest = nil },
		"Live":        func(c *intake.DispatchConfig) { c.Live = nil },
		"Relay":       func(c *intake.DispatchConfig) { c.Relay = nil },
		"Seq":         func(c *intake.DispatchConfig) { c.Seq = nil },
		"Clock":       func(c *intake.DispatchConfig) { c.Clock = nil },
		"GlobalLimit": func(c *intake.DispatchConfig) { c.GlobalLimit = 0 },
	} {
		c := valid()
		change(&c)
		if _, err := intake.NewDispatcher(c); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: %v, want an error naming it", name, err)
		}
	}
}

// TestDispatchStartsThenResumesSameSession checks that a conversation's first
// row starts a session with its project and image, that the session is stored,
// and that the next row resumes it under its own key.
func TestDispatchStartsThenResumesSameSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		r.flow.Policies = map[ids.ProjectID]intake.AssistantPolicy{"p-1": {Limit: 3, Image: "image-1"}}
		ctx := inTenant(t, tenantA)
		conv := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, conv)
		dispatchSet(t, ctx, r.h, conv, map[string]any{"project_id": "p-1"})

		first, _ := r.say(t, ctx, conv, "hello")
		r.wake(t, conv)
		starts := r.agent.Ops("start")
		if len(starts) != 1 {
			t.Fatalf("starts = %d, want 1", len(starts))
		}
		got := starts[0].Start
		if want := (intake.AssistantStart{Key: dispatchKeyOf(t, conv, 1), Conversation: conv, Project: "p-1", Image: "image-1", Message: got.Message}); got != want {
			t.Errorf("start = %+v, want %+v", got, want)
		}
		for _, part := range []string{"`" + intake.MessageID(first) + "`", "hello", "digest"} {
			if !strings.Contains(got.Message, part) {
				t.Errorf("start message lacks %q:\n%s", part, got.Message)
			}
		}
		if renders := intake.DigesterRenders(r.digest); len(renders) != 1 || renders[0].Req.Conversation != conv ||
			renders[0].Req.Project != "p-1" || renders[0].Req.From != "" || renders[0].Req.To != dispatchTail {
			t.Errorf("renders = %+v, want one of %s from the start to %q", renders, conv, dispatchTail)
		}
		if row := dispatchOpenRun(t, ctx, r.h, conv); row.SessionID != "session-1" || row.RunID != "run-1" || row.DispatchedAt == nil {
			t.Errorf("row = %+v, want marked and recorded as session-1, run-1", row.RunRow)
		}
		if c := dispatchConversationRow(t, ctx, r.h, conv); c.SessionID != "session-1" {
			t.Errorf("conversation session = %q, want session-1", c.SessionID)
		}
		if e := storedRow(t, ctx, r.h, conv, first); e.RunID != "run-1" {
			t.Errorf("words given to run %q, want run-1", e.RunID)
		}

		r.apply(t, ctx, dispatchOutcome("run-1", dispatchValid()))
		r.say(t, ctx, conv, "again")
		r.wake(t, conv)
		resumes := r.agent.Ops("resume")
		if len(resumes) != 1 || len(r.agent.Ops("start")) != 1 {
			t.Fatalf("calls = %+v, want one start and one resume", r.agent.Calls())
		}
		if res := resumes[0].Resume; res.Key != dispatchKeyOf(t, conv, 2) || res.Session != "session-1" || !strings.Contains(res.Message, "again") {
			t.Errorf("resume = %+v, want key 2 in session-1 with the new words", res)
		}
		if renders := intake.DigesterRenders(r.digest); len(renders) != 2 || renders[1].Req.From != dispatchTail {
			t.Errorf("renders = %+v, want the second from %q", renders, dispatchTail)
		}
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 2 || runs[1].SessionID != "session-1" || runs[1].RunID != "run-2" {
			t.Errorf("rows = %+v, want the second recorded as session-1, run-2", runs)
		}

		global := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, global)
		r.say(t, ctx, global, "hi")
		r.wake(t, global)
		if starts = r.agent.Ops("start"); len(starts) != 2 || starts[1].Start.Conversation != global ||
			starts[1].Start.Project != "" || starts[1].Start.Image != "" {
			t.Errorf("starts = %+v, want a second for %s with no project or image", starts, global)
		}
	})
}

// TestDispatchResendsWithSameKeyAfterRestart checks that a row marked and not
// recorded, because agent's answer was lost, is sent again with the same key
// by a new dispatcher's start, and that agent runs it once.
func TestDispatchResendsWithSameKeyAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		ctx, conv := r.talking(t, "hello")
		key := dispatchKeyOf(t, conv, 1)
		r.agent.LoseAnswers = map[ids.IdempotencyKey]int{key: 1}
		intake.DispatchWake(r.d, conv)
		dispatchSettled(t, "a retry timer", r.retryArmed)
		if row := dispatchOpenRun(t, ctx, r.h, conv); row.DispatchedAt == nil || row.RunID != "" {
			t.Fatalf("row = %+v, want marked and not recorded", row.RunRow)
		}
		r.stopDispatcher(t, r.d)

		r.d = r.startDispatcher(t)
		dispatchSettled(t, "the resent start recorded", func() bool { return dispatchOpenRun(t, ctx, r.h, conv).RunID != "" })
		r.settle(t)
		if starts := r.agent.Ops("start"); len(starts) != 2 || starts[0].Key != key || starts[1].Key != key {
			t.Errorf("starts = %+v, want two with key %s", starts, key)
		}
		if n := r.agent.RunCount(); n != 1 {
			t.Errorf("runs agent created = %d, want 1", n)
		}
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].SessionID != "session-1" || runs[0].RunID != "run-1" {
			t.Errorf("rows = %+v, want the one row recorded as session-1, run-1", runs)
		}
	})
}

// TestDispatchSendsWordsOnceRunKnown checks that words accepted while a start
// is in flight are sent once the run is recorded, once, under the entry's
// identifier.
func TestDispatchSendsWordsOnceRunKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		h := r.hold(t, "start")
		ctx, conv := r.talking(t, "hello")
		intake.DispatchWake(r.d, conv)
		h.next(t)

		second, got := r.say(t, ctx, conv, "said while starting")
		if got != intake.AcceptDeliver {
			t.Fatalf("accept = %v, want AcceptDeliver", got)
		}
		intake.DispatchWake(r.d, conv)
		if sends := r.agent.Ops("send"); len(sends) != 0 {
			t.Fatalf("sends while starting = %+v, want none", sends)
		}
		h.open()
		r.settle(t)

		sends := r.agent.Ops("send")
		if len(sends) != 1 || sends[0].Run != "run-1" || sends[0].Message != intake.MessageID(second) ||
			!strings.Contains(sends[0].Text, "said while starting") || !strings.Contains(sends[0].Text, "`"+intake.MessageID(second)+"`") {
			t.Fatalf("sends = %+v, want the words once to run-1 under %s", sends, intake.MessageID(second))
		}
		if strings.Contains(r.agent.Ops("start")[0].Message, intake.MessageID(second)) {
			t.Errorf("the start message hands the words said while starting")
		}
		if e := storedRow(t, ctx, r.h, conv, second); e.RunID != "run-1" || e.Delivery != string(intake.DeliveryReceived) {
			t.Errorf("words: run %q delivery %q, want run-1 and received", e.RunID, e.Delivery)
		}
		r.wake(t, conv)
		if n := len(r.agent.Ops("send")); n != 1 {
			t.Errorf("sends after another wake = %d, want 1", n)
		}
	})
}

// TestDispatchNotDeliveredBecomesNextReply checks that words a run did not
// take, or sent to a run agent does not know, wait for the next run, and that
// the resume after the run's outcome hands them over.
func TestDispatchNotDeliveredBecomesNextReply(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer dispatchSendAnswer
	}{
		{"not delivered", dispatchSendAnswer{Delivery: intake.MessageNotDelivered}},
		{"unknown run", dispatchSendAnswer{Err: intake.ErrAgentUnknownRun}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newDispatchLineRig(t)
				ctx, conv := r.talking(t, "hello")
				r.wake(t, conv)
				more, _ := r.say(t, ctx, conv, "more")
				r.agent.SendAnswers = map[string]dispatchSendAnswer{intake.MessageID(more): tc.answer}
				r.wake(t, conv)
				if e := storedRow(t, ctx, r.h, conv, more); e.Delivery != string(intake.DeliveryNextReply) || e.RunID != "" || e.Settled {
					t.Fatalf("words: delivery %q run %q settled %v, want next-reply, no run, not settled", e.Delivery, e.RunID, e.Settled)
				}

				if a, _ := r.apply(t, ctx, dispatchOutcome("run-1", dispatchValid())); !a.Dispatch {
					t.Fatalf("applied = %+v, want a resume planned", a)
				}
				r.wake(t, conv)
				resumes := r.agent.Ops("resume")
				if len(resumes) != 1 || resumes[0].Key != dispatchKeyOf(t, conv, 2) {
					t.Fatalf("resumes = %+v, want one with key 2", resumes)
				}
				if msg := resumes[0].Message; !strings.Contains(msg, "`"+intake.MessageID(more)+"`") || strings.Contains(msg, "`"+intake.MessageID(1)+"`") {
					t.Errorf("resume message hands the wrong words:\n%s", msg)
				}
			})
		})
	}
}

// TestDispatchRetriesLaterWithoutCounting checks that a start without
// capacity, a run ended on a server error and a failed call are tried again
// only after the retry interval, without counting.
func TestDispatchRetriesLaterWithoutCounting(t *testing.T) {
	t.Run("no capacity", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchLineRig(t)
			ctx, conv := r.talking(t, "hello")
			r.agent.StartAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{
				dispatchKeyOf(t, conv, 1): {Err: &intake.AgentNotStartedError{Reason: intake.NotStartedNoCapacity}},
			}
			intake.DispatchWake(r.d, conv)
			r.retryLater(t, 2)
			runs := dispatchRuns(t, ctx, r.h, conv)
			if len(runs) != 2 || runs[0].Outcome != string(intake.OutcomeNotStarted) || runs[0].OutcomeReason != string(intake.NotStartedNoCapacity) ||
				!runs[1].PlannedAt.Equal(dispatchNow.Add(intake.DefaultRetryAfter)) {
				t.Errorf("rows = %+v, want the first not started for no capacity and the second due after the interval", runs)
			}
			if starts := r.agent.Ops("start"); len(starts) != 2 || starts[1].Key != dispatchKeyOf(t, conv, 2) {
				t.Errorf("starts = %+v, want the second with key 2", starts)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
		})
	})
	t.Run("server error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchLineRig(t)
			ctx, conv := r.talking(t, "hello")
			r.wake(t, conv)
			if a, _ := r.apply(t, ctx, dispatchOutcome("run-1", intake.AssistantOutcome{Kind: intake.OutcomeServerError})); !a.Dispatch {
				t.Fatalf("applied = %+v, want a resume planned", a)
			}
			intake.DispatchWake(r.d, conv)
			r.retryLater(t, 2)
			if resumes := r.agent.Ops("resume"); len(resumes) != 1 || resumes[0].Key != dispatchKeyOf(t, conv, 2) || resumes[0].Session != "session-1" {
				t.Errorf("resumes = %+v, want one of session-1 with key 2", resumes)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
		})
	})
	t.Run("call failed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchLineRig(t)
			ctx, conv := r.talking(t, "hello")
			key := dispatchKeyOf(t, conv, 1)
			r.agent.StartAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{key: {Err: errors.New("connection reset")}}
			intake.DispatchWake(r.d, conv)
			r.retryLater(t, 2)
			if starts := r.agent.Ops("start"); len(starts) != 2 || starts[0].Key != key || starts[1].Key != key {
				t.Errorf("starts = %+v, want two with key %s", starts, key)
			}
			if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].Outcome != "" || runs[0].DispatchedAt == nil {
				t.Errorf("rows = %+v, want the one row marked and open", runs)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
		})
	})
}

// TestDispatchCountsPersistentNotStarted checks that a start that did not
// start for a reason waiting rarely cures, or whose key agent holds for a
// different request without naming the run, counts and is tried again after
// the interval.
func TestDispatchCountsPersistentNotStarted(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		reason intake.NotStartedReason
	}{
		{"image unusable", &intake.AgentNotStartedError{Reason: intake.NotStartedImageUnusable}, intake.NotStartedImageUnusable},
		{"sandbox unavailable", &intake.AgentNotStartedError{Reason: intake.NotStartedSandboxUnavailable}, intake.NotStartedSandboxUnavailable},
		{"other", &intake.AgentNotStartedError{Reason: intake.NotStartedOther}, intake.NotStartedOther},
		{"key conflict naming no run", intake.ErrAgentKeyConflict, intake.NotStartedOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newDispatchLineRig(t)
				ctx, conv := r.talking(t, "hello")
				r.agent.StartAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{dispatchKeyOf(t, conv, 1): {Err: tc.err}}
				intake.DispatchWake(r.d, conv)
				r.retryLater(t, 2)
				runs := dispatchRuns(t, ctx, r.h, conv)
				if len(runs) != 2 || runs[0].Outcome != string(intake.OutcomeNotStarted) || runs[0].OutcomeReason != string(tc.reason) ||
					!runs[1].PlannedAt.Equal(dispatchNow.Add(intake.DefaultRetryAfter)) || runs[1].Note.Kind != intake.NoteFirstStart {
					t.Errorf("rows = %+v, want the first not started for %s and a first start due after the interval", runs, tc.reason)
				}
				if starts := r.agent.Ops("start"); len(starts) != 2 || starts[1].Key != dispatchKeyOf(t, conv, 2) {
					t.Errorf("starts = %+v, want the second with key 2", starts)
				}
				dispatchCheckStuck(t, ctx, r.h, conv, 1, false, "")
			})
		})
	}
}

// TestDispatchAdoptsRunHoldingKey checks that a start sent again whose key
// agent holds for a different request takes the run the conflict names as
// its row's run, logged as a defect: no other session is started, and at the
// limit that run is reported.
func TestDispatchAdoptsRunHoldingKey(t *testing.T) {
	// conflicting lets the first start of a conversation take effect with
	// its answer lost and the start sent again conflict, naming session-1 and
	// run-1.
	conflicting := func(t *testing.T, adjust ...func(*intake.DispatchConfig)) (*dispatchRig, context.Context, ids.ConversationID, intake.EntryNo) {
		t.Helper()
		r := newDispatchRig(t)
		r.logs = &dispatchLogs{}
		r.d = r.startDispatcher(t, adjust...)
		ctx := inTenant(t, tenantA)
		conv := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, conv)
		words, _ := r.say(t, ctx, conv, "hello")
		key := dispatchKeyOf(t, conv, 1)
		r.agent.LoseAnswers = map[ids.IdempotencyKey]int{key: 1}
		intake.DispatchWake(r.d, conv)
		dispatchSettled(t, "a retry timer", r.retryArmed)
		r.agent.StartAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{
			key: {Err: &intake.AgentKeyConflictError{Session: "session-1", Run: "run-1"}},
		}
		r.retryLater(t, 2)
		return r, ctx, conv, words
	}
	t.Run("sent again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ctx, conv, words := conflicting(t)
			r.clock.Advance(intake.DefaultRetryAfter)
			r.settle(t)
			key := dispatchKeyOf(t, conv, 1)
			if starts := r.agent.Ops("start"); len(starts) != 2 || starts[0].Key != key || starts[1].Key != key {
				t.Errorf("starts = %+v, want two with key %s", starts, key)
			}
			if n := r.agent.RunCount(); n != 1 {
				t.Errorf("runs agent created = %d, want 1", n)
			}
			if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].SessionID != "session-1" || runs[0].RunID != "run-1" || runs[0].Outcome != "" {
				t.Errorf("rows = %+v, want the one row open and recorded as session-1, run-1", runs)
			}
			if c := dispatchConversationRow(t, ctx, r.h, conv); c.SessionID != "session-1" {
				t.Errorf("conversation session = %q, want session-1", c.SessionID)
			}
			if e := storedRow(t, ctx, r.h, conv, words); e.RunID != "run-1" {
				t.Errorf("words given to run %q, want run-1", e.RunID)
			}
			if w := intake.LiveWatches(r.live); !slices.Contains(w, intake.FakeLiveWatch{Conv: string(conv), Run: "run-1"}) {
				t.Errorf("watches = %+v, want run-1 followed", w)
			}
			if defects := r.logs.Records(slog.LevelError, "defect", `"run":"run-1"`, `"session":"session-1"`); len(defects) != 1 {
				t.Errorf("defects logged = %q, want one naming session-1 and run-1", defects)
			}
		})
	})
	t.Run("limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ctx, conv, _ := conflicting(t, dispatchLimitOne)
			r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchInvalid())))
			want := intake.StuckAssistant{Run: "run-1", Session: "session-1", Conversation: conv}
			if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want}) {
				t.Errorf("proposals = %+v, want %+v", got, want)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 1, true, "run-1")
		})
	})
}

// TestDispatchCountsEndedSession checks that a resume refused because the
// session has ended, in a conversation not being discarded, is logged as a
// defect, counts and is tried again after the retry interval, that the limit
// reports the session's most recently recorded run, and that each later user
// message still resumes once; in a conversation being discarded it only ends
// the row.
func TestDispatchCountsEndedSession(t *testing.T) {
	// ended has run-1 of session-1 answer validly, the session end, and the
	// user speak again.
	ended := func(t *testing.T, adjust ...func(*intake.DispatchConfig)) (*dispatchRig, context.Context, ids.ConversationID) {
		t.Helper()
		r := newDispatchRig(t)
		r.logs = &dispatchLogs{}
		r.d = r.startDispatcher(t, adjust...)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		r.readUpTo(t, ctx, r.agent.Publish(tenantA, dispatchOutcome("run-1", dispatchValid())))
		r.agent.Ended = map[ids.SessionID]bool{"session-1": true}
		r.say(t, ctx, conv, "again")
		return r, ctx, conv
	}
	t.Run("not discarding", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ctx, conv := ended(t, func(c *intake.DispatchConfig) { c.GlobalLimit = 2 })
			r.wake(t, conv)
			runs := dispatchRuns(t, ctx, r.h, conv)
			if len(runs) != 3 || runs[1].Outcome != string(intake.OutcomeNotStarted) || runs[1].OutcomeReason == "" ||
				runs[2].Outcome != "" || !runs[2].PlannedAt.Equal(dispatchNow.Add(intake.DefaultRetryAfter)) {
				t.Fatalf("rows = %+v, want the resume not started and the next due after the interval", runs)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 1, false, "")
			if defects := r.logs.Records(slog.LevelError, "defect", `"session":"session-1"`); len(defects) != 1 {
				t.Errorf("defects logged = %q, want one naming session-1", defects)
			}

			r.retryLater(t, 3)
			want := intake.StuckAssistant{Run: "run-1", Session: "session-1", Conversation: conv}
			if got := r.flow.Proposals(); !slices.Equal(got, []intake.StuckAssistant{want}) {
				t.Errorf("proposals at the limit = %+v, want %+v", got, want)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 2, true, "run-1")
			if runs = dispatchRuns(t, ctx, r.h, conv); len(runs) != 3 || runs[2].Outcome != string(intake.OutcomeNotStarted) {
				t.Errorf("rows at the limit = %+v, want the third not started and none planned", runs)
			}

			r.say(t, ctx, conv, "still there?")
			r.wake(t, conv)
			var keys []ids.IdempotencyKey
			for _, c := range r.agent.Ops("resume") {
				keys = append(keys, c.Key)
			}
			if want := []ids.IdempotencyKey{dispatchKeyOf(t, conv, 2), dispatchKeyOf(t, conv, 3), dispatchKeyOf(t, conv, 4)}; !slices.Equal(keys, want) {
				t.Errorf("resumes = %v, want %v", keys, want)
			}
			if got := r.flow.Proposals(); len(got) != 1 {
				t.Errorf("proposals after the limit = %+v, want only the first", got)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 3, true, "run-1")
			if runs = dispatchRuns(t, ctx, r.h, conv); len(runs) != 4 || runs[3].Outcome != string(intake.OutcomeNotStarted) {
				t.Errorf("rows after the limit = %+v, want the fourth not started and none planned", runs)
			}
		})
	})
	t.Run("being discarded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ctx, conv := ended(t)
			h := r.hold(t, "resume")
			intake.DispatchWake(r.d, conv)
			h.next(t)
			dispatchSet(t, ctx, r.h, conv, map[string]any{"discard_requested_at": dispatchNow, "discard_key": "discard-1"})
			h.open()
			r.settle(t)
			if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 2 || runs[1].Outcome != string(intake.OutcomeAbandoned) {
				t.Errorf("rows = %+v, want the resume abandoned and none planned", runs)
			}
			dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "")
			if defects := r.logs.Records(slog.LevelError, "defect"); len(defects) != 0 {
				t.Errorf("defects logged = %q, want none", defects)
			}
		})
	})
}

// TestDispatchSerialPerConversation checks that agent calls for one
// conversation never overlap, however often it is woken, while calls for two
// conversations run at the same time.
func TestDispatchSerialPerConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		h := r.hold(t, "start")
		ctx, a := r.talking(t, "to a")
		_, b := r.talking(t, "to b")
		intake.DispatchWake(r.d, a)
		intake.DispatchWake(r.d, b)
		inFlight := map[ids.ConversationID]bool{h.next(t): true, h.next(t): true}
		if !inFlight[a] || !inFlight[b] {
			t.Fatalf("starts in flight together = %v, want %s and %s", inFlight, a, b)
		}

		more, _ := r.say(t, ctx, a, "more to a")
		var wakes sync.WaitGroup
		for range 20 {
			wakes.Go(func() { intake.DispatchWake(r.d, a) })
		}
		wakes.Wait()
		h.open()
		r.settle(t)

		if n := r.agent.Overlaps(); n != 0 {
			t.Errorf("overlapping calls for one conversation = %d, want 0", n)
		}
		var ofA []string
		for _, c := range r.agent.Calls() {
			if c.Conversation == a {
				ofA = append(ofA, c.Op+" "+c.Message)
			}
		}
		if len(ofA) != 2 || !strings.HasPrefix(ofA[0], "start ") || ofA[1] != "send "+intake.MessageID(more) {
			t.Errorf("calls for a = %q, want a start and one send of %s", ofA, intake.MessageID(more))
		}
	})
}

// TestDispatchSkipsDiscarding checks that a planned row of a conversation
// being discarded ends abandoned without calling agent.
func TestDispatchSkipsDiscarding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		ctx, conv := r.talking(t, "hello")
		dispatchSet(t, ctx, r.h, conv, map[string]any{"discard_requested_at": dispatchNow, "discard_key": "discard-1"})
		r.wake(t, conv)
		if calls := r.agent.Calls(); len(calls) != 0 {
			t.Errorf("agent calls = %+v, want none", calls)
		}
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].Outcome != string(intake.OutcomeAbandoned) ||
			runs[0].OutcomeReason == "" || runs[0].DispatchedAt != nil || runs[0].EndedAt == nil {
			t.Errorf("rows = %+v, want the one row abandoned without being marked", runs)
		}
		if n := intake.SeqBumps(r.seq); n != 1 {
			t.Errorf("bumps = %d, want 1", n)
		}
		if d := r.flow.Discards(); len(d) != 0 {
			t.Errorf("discards = %+v, want none", d)
		}
	})
}

// TestDispatchDiscardsStartRecordedLate checks that a first start recorded
// after its conversation became discarding has flow discard the session with
// the conversation's discard key, that a resume does not, and that the
// request is made again at start.
func TestDispatchDiscardsStartRecordedLate(t *testing.T) {
	discarding := map[string]any{"discard_requested_at": dispatchNow, "discard_key": "discard-1"}
	t.Run("first start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchLineRig(t)
			h := r.hold(t, "start")
			ctx, conv := r.talking(t, "hello")
			intake.DispatchWake(r.d, conv)
			h.next(t)
			dispatchSet(t, ctx, r.h, conv, discarding)
			h.open()
			r.settle(t)
			if d := r.flow.Discards(); len(d) != 1 || d[0].Conv != conv || d[0].Sess != "session-1" || d[0].Key != "discard-1" {
				t.Errorf("discards = %+v, want session-1 of %s with discard-1", d, conv)
			}
			if row := dispatchOpenRun(t, ctx, r.h, conv); row.RunID != "run-1" {
				t.Errorf("row = %+v, want recorded as run-1", row.RunRow)
			}
		})
	})
	t.Run("resume", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchLineRig(t)
			ctx, conv := r.talking(t, "hello")
			r.wake(t, conv)
			r.apply(t, ctx, dispatchOutcome("run-1", dispatchValid()))
			r.say(t, ctx, conv, "again")
			h := r.hold(t, "resume")
			intake.DispatchWake(r.d, conv)
			h.next(t)
			dispatchSet(t, ctx, r.h, conv, discarding)
			h.open()
			r.settle(t)
			if d := r.flow.Discards(); len(d) != 0 {
				t.Errorf("discards = %+v, want none", d)
			}
			if row := dispatchOpenRun(t, ctx, r.h, conv); row.RunID != "run-2" {
				t.Errorf("row = %+v, want recorded as run-2", row.RunRow)
			}
		})
	})
	t.Run("at start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchLineRig(t)
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, conv)
			dispatchSet(t, ctx, r.h, conv, map[string]any{"session_id": "session-9", "discard_requested_at": dispatchNow, "discard_key": "discard-9"})
			r.stopDispatcher(t, r.d)
			r.d = r.startDispatcher(t)
			dispatchSettled(t, "the discard", func() bool { return len(r.flow.Discards()) > 0 })
			r.settle(t)
			if d := r.flow.Discards(); len(d) != 1 || d[0].Conv != conv || d[0].Sess != "session-9" || d[0].Key != "discard-9" {
				t.Errorf("discards = %+v, want session-9 of %s with discard-9", d, conv)
			}
		})
	})
}

// dispatchBumpProbe is a sequence that notes, at every bump, what read
// reports through a connection of its own.
type dispatchBumpProbe struct {
	read func() string
	mu   sync.Mutex
	seen []string
}

func (p *dispatchBumpProbe) Bump() {
	s := p.read()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen = append(p.seen, s)
}

func (p *dispatchBumpProbe) Seen() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.seen)
}

// TestDispatchBumpsAfterCommit checks that every committed write of the line
// bumps once, with its change already visible, and that a write rolled back
// bumps nothing.
func TestDispatchBumpsAfterCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchRig(t)
		ctx := inTenant(t, tenantA)
		conv := ids.New[ids.ConversationID]()
		probe := &dispatchBumpProbe{read: func() string {
			var rows []intake.RunRow
			if err := r.h.WithContext(ctx).Where("conversation_id = ?", string(conv)).Find(&rows).Error; err != nil || len(rows) != 1 {
				return fmt.Sprintf("%d rows, %v", len(rows), err)
			}
			return fmt.Sprintf("marked %v, run %q", rows[0].DispatchedAt != nil, rows[0].RunID)
		}}
		r.d = r.startDispatcher(t, func(c *intake.DispatchConfig) { c.Seq = probe })
		r.conversation(t, ctx, conv)
		r.say(t, ctx, conv, "hello")
		r.wake(t, conv)
		if got, want := probe.Seen(), []string{`marked true, run ""`, `marked true, run "run-1"`}; !slices.Equal(got, want) {
			t.Errorf("state at each bump = %q, want %q", got, want)
		}

		other := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, other)
		dispatchSet(t, ctx, r.h, other, map[string]any{"project_id": "p-1", "session_id": "session-9"})
		r.say(t, ctx, other, "hello")
		r.flow.PolicyErr = errors.New("policy unavailable")
		r.agent.ResumeAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{
			dispatchKeyOf(t, other, 1): {Err: &intake.AgentNotStartedError{Reason: intake.NotStartedImageUnusable}},
		}
		intake.DispatchWake(r.d, other)
		dispatchSettled(t, "a retry timer", r.retryArmed)
		if n := len(probe.Seen()); n != 3 {
			t.Errorf("bumps = %d, want 3: the failed write rolled back bumps nothing", n)
		}
		if runs := dispatchRuns(t, ctx, r.h, other); len(runs) != 1 || runs[0].Outcome != "" || runs[0].DispatchedAt == nil {
			t.Errorf("rows = %+v, want the one row marked and open", runs)
		}
		dispatchCheckStuck(t, ctx, r.h, other, 0, false, "")
	})
}

// TestDispatchWatchesLiveOutput checks that the output of a run is followed
// once the run is recorded, and again at start for every recorded run without
// an outcome.
func TestDispatchWatchesLiveOutput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchLineRig(t)
		ctx, conv := r.talking(t, "hello")
		r.wake(t, conv)
		want := []intake.FakeLiveWatch{{Conv: string(conv), Run: "run-1"}}
		if got := intake.LiveWatches(r.live); !slices.Equal(got, want) {
			t.Fatalf("watches = %+v, want %+v", got, want)
		}
		_, ended := r.talking(t, "hello")
		r.wake(t, ended)
		r.apply(t, ctx, dispatchOutcome("run-2", dispatchValid()))
		want = append(want, intake.FakeLiveWatch{Conv: string(ended), Run: "run-2"})
		calls := len(r.agent.Calls())

		r.stopDispatcher(t, r.d)
		r.d = r.startDispatcher(t)
		dispatchSettled(t, "the watch at start", func() bool { return len(intake.LiveWatches(r.live)) > len(want) })
		r.settle(t)
		want = append(want, intake.FakeLiveWatch{Conv: string(conv), Run: "run-1"})
		if got := intake.LiveWatches(r.live); !slices.Equal(got, want) {
			t.Errorf("watches = %+v, want %+v", got, want)
		}
		if n := len(r.agent.Calls()); n != calls {
			t.Errorf("agent calls after start = %d, want %d", n, calls)
		}
	})
}

// dispatchLeakPath is a path a lower error holds and no record may carry.
const dispatchLeakPath = "/var/lib/deepflow/leak.db"

// dispatchNoLeak fails unless logs holds a record at level with msg, and
// every such record has the class and not the path of a lower error.
func dispatchNoLeak(t *testing.T, logs *dispatchLogs, level slog.Level, msg, class string) {
	t.Helper()
	records := logs.Records(level, msg)
	if len(records) == 0 {
		t.Errorf("log lacks a %s record %q:\n%s", level, msg, logs)
	}
	for _, rec := range records {
		if strings.Contains(rec, dispatchLeakPath) || !strings.Contains(rec, `"error_class":"`+class+`"`) {
			t.Errorf("record = %s, want class %s and no path of a lower error", rec, class)
		}
	}
}

// TestDispatchRestartLogsClassOfError checks that the records of a failed
// start pass carry the class of the error and not its text.
func TestDispatchRestartLogsClassOfError(t *testing.T) {
	lower := fmt.Errorf("open %s: disk I/O error", dispatchLeakPath)
	failQuery := func(t *testing.T, r *dispatchRig, sql string) {
		t.Helper()
		err := r.h.Callback().Query().After("gorm:query").Register("test:fail-"+sql, func(tx *gorm.DB) {
			if strings.Contains(tx.Statement.SQL.String(), sql) {
				_ = tx.AddError(lower)
			}
		})
		if err != nil {
			t.Fatalf("register callback: %v", err)
		}
	}
	t.Run("tenant list", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			r.logs = &dispatchLogs{}
			r.d = r.startDispatcher(t, func(c *intake.DispatchConfig) {
				c.Tenants = &dispatchFakeRoster{T: t, ListErr: lower}
			})
			dispatchNoLeak(t, r.logs, slog.LevelWarn, "cannot list the tenants", "failed")
		})
	})
	t.Run("tenant work", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			r.logs = &dispatchLogs{}
			failQuery(t, r, "outcome = ''")
			r.d = r.startDispatcher(t)
			dispatchNoLeak(t, r.logs, slog.LevelWarn, "cannot read a tenant's dispatch work", "failed")
		})
	})
	t.Run("stuck reports", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newDispatchRig(t)
			r.logs = &dispatchLogs{}
			failQuery(t, r, "stuck_run_id <> ''")
			r.d = r.startDispatcher(t)
			dispatchNoLeak(t, r.logs, slog.LevelWarn, "cannot make a tenant's owed stuck reports", "failed")
		})
	})
}

// TestDispatchLineLogsClassOfError checks that a record of a line about a
// failing agent call carries the class of the error and not its text.
func TestDispatchLineLogsClassOfError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDispatchRig(t)
		r.logs = &dispatchLogs{}
		r.d = r.startDispatcher(t)
		_, conv := r.talking(t, "hello")
		key := dispatchKeyOf(t, conv, 1)
		r.agent.StartAnswers = map[ids.IdempotencyKey]dispatchStartAnswer{
			key: {Err: fmt.Errorf("dial unix %s: connection refused", dispatchLeakPath)},
		}
		intake.DispatchWake(r.d, conv)
		dispatchSettled(t, "a retry timer", r.retryArmed)
		dispatchNoLeak(t, r.logs, slog.LevelWarn, "starting or resuming an assistant session failed", "failed")
	})
}

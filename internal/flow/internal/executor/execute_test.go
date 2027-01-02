package executor_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

var rigDone = core.ActionOutcome{Status: core.StatusDone}

// sortedKeys returns keys sorted, as the order of concurrent executions is
// not fixed.
func sortedKeys(keys ...ids.IdempotencyKey) []ids.IdempotencyKey {
	return slices.Sorted(slices.Values(keys))
}

// TestExecuteDoneWritesRecordAndInput checks that an execution marks the
// record started while the handler runs, records the outcome on the record
// and its input in one transaction, and wakes the project's line after the
// commit.
func TestExecuteDoneWritesRecordAndInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		started := r.clock.Now()
		r.start()

		if got := r.get(a.Key); got.StartedAt == nil || !got.StartedAt.Equal(started) || got.Tries != 0 {
			t.Errorf("record while the handler runs: StartedAt %v, Tries %d; want %v and 0", got.StartedAt, got.Tries, started)
		}
		r.clock.Advance(time.Second)
		h.gate <- core.ActionOutcome{Status: core.StatusDone, Data: json.RawMessage(`{"closed":true}`)}
		synctest.Wait()
		got := r.get(a.Key)
		if got.Status != "done" || got.Tries != 1 || got.StartedAt != nil || got.NextTryAt != nil ||
			got.FinishedAt != nil || string(got.Result) != `{"closed":true}` {
			t.Errorf("record after the outcome: %+v; want done, Tries 1 and Result, not started, no retry, unfinished", got)
		}
		r.wantResults(string(a.Key) + "#1 done")
		if got := r.lines.got(); !slices.Equal(got, []string{rigWake(1)}) {
			t.Errorf("wakes: %q, want one after the input is committed", got)
		}

		b := rigAction(core.ActionCloseUnitIssue, "unit-2")
		r.record(r.ctx, b)
		r.repo.Fail("AddInput", errors.New("disk I/O error"), 1)
		r.exec.Wake()
		synctest.Wait()
		h.gate <- rigDone
		synctest.Wait()
		if got := r.get(b.Key); got.Status != "pending" || got.Tries != 0 || got.StartedAt == nil {
			t.Errorf("record after a failed AddInput: %+v; want it as started, with no outcome", got)
		}
		r.wantResults(string(a.Key) + "#1 done")
		if got := r.lines.got(); len(got) != 1 {
			t.Errorf("wakes after a failed AddInput: %q, want none more", got)
		}
	})
}

// TestRecheckNotExecuted checks that a session start found no longer due by
// its re-check is recorded as not executed, with its input, without calling
// Execute.
func TestRecheckNotExecuted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionStartEngineer)
		h.notDue = true
		a := rigAction(core.ActionStartEngineer, "unit-1")
		r.record(r.ctx, a)
		r.start()

		got := r.get(a.Key)
		if got.Status != "not-executed" || got.Tries != 1 || got.StartedAt != nil || got.NextTryAt != nil || got.FinishedAt != nil {
			t.Errorf("record: %+v; want not-executed, Tries 1, not started, no retry, unfinished", got)
		}
		if calls, re, loads := h.called(), h.rechecked(), r.loader.loaded(); len(calls) != 0 ||
			!slices.Equal(re, []ids.IdempotencyKey{a.Key}) || !slices.Equal(loads, re) {
			t.Errorf("calls %v, rechecks %v, snapshots %v; want no call and one re-check on a snapshot", calls, re, loads)
		}
		r.wantResults(string(a.Key) + "#1 not-executed")
		if got := r.lines.got(); !slices.Equal(got, []string{rigWake(1)}) {
			t.Errorf("wakes: %q, want one", got)
		}
	})
}

// TestNonSessionKindsNotRechecked checks that actions that start no session
// are executed without a re-check.
func TestNonSessionKindsNotRechecked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		var hs []*rigHandler
		for _, kind := range []core.ActionKind{core.ActionHoldOnTrain, core.ActionCloseUnitIssue, core.ActionCheckSubmission} {
			hs = append(hs, r.handler(kind))
			r.record(r.ctx, rigAction(kind, "unit-1"))
		}
		r.start()

		for _, h := range hs {
			if calls, re := h.called(), h.rechecked(); len(calls) != 1 || len(re) != 0 {
				t.Errorf("%s: %d calls, re-checks %v; want one call and no re-check", h.kind, len(calls), re)
			}
		}
		if loads := r.loader.loaded(); len(loads) != 0 {
			t.Errorf("snapshots loaded for %v, want none", loads)
		}
	})
}

// TestRecheckSkippedOnResend checks that a session start under way at a
// crash, or whose start is unknown, is executed again without a re-check.
func TestRecheckSkippedOnResend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionStartEngineer)
		crashed := rigAction(core.ActionStartEngineer, "unit-1")
		unknown := rigAction(core.ActionStartEngineer, "unit-2")
		fresh := rigAction(core.ActionStartEngineer, "unit-3")
		r.record(r.ctx, crashed, unknown, fresh)
		now := r.clock.Now()
		earlier := now.Add(-time.Minute)
		r.put(crashed.Key, func(s *store.Action) { s.StartedAt = &earlier })
		r.put(unknown.Key, func(s *store.Action) { s.Status, s.Tries, s.NextTryAt = string(core.StatusStartUnknown), 1, &now })
		r.start()

		if got, want := sortedKeys(h.keys()...), sortedKeys(crashed.Key, unknown.Key, fresh.Key); !slices.Equal(got, want) {
			t.Errorf("executed %v, want %v", got, want)
		}
		if re, loads := h.rechecked(), r.loader.loaded(); !slices.Equal(re, []ids.IdempotencyKey{fresh.Key}) || !slices.Equal(loads, re) {
			t.Errorf("re-checks %v on snapshots %v, want only %s", re, loads, fresh.Key)
		}
	})
}

// TestExecKeyAcrossCrashAndFailure checks that the key a handler gets is
// the same after a crash and after a wait, and new after each recorded
// failure, counted or not.
func TestExecKeyAcrossCrashAndFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.outcomes = []core.ActionOutcome{
			{Status: core.StatusCredentialsMissing}, {Status: core.StatusFailed}, {Status: core.StatusFailed, Uncounted: true}, rigDone,
		}
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		earlier := r.clock.Now().Add(-time.Minute)
		r.put(a.Key, func(s *store.Action) { s.StartedAt = &earlier })
		r.start()
		r.at(a.Key)
		r.at(a.Key)
		r.at(a.Key)

		var got []string
		for _, c := range h.called() {
			got = append(got, c.execKey)
		}
		k := func(failures int) string { return string(executor.ExecKey(a.Key, failures)) }
		if want := []string{k(0), k(0), k(1), k(2)}; !slices.Equal(got, want) {
			t.Errorf("execution keys %q, want %q", got, want)
		}
		key := string(a.Key)
		r.wantResults(key+"#1 credentials-missing", key+"#2 failed", key+"#3 failed", key+"#4 done")
		if s := r.get(a.Key); s.Failures != 2 || s.Counted != 1 {
			t.Errorf("Failures %d, Counted %d; want 2 and 1", s.Failures, s.Counted)
		}
	})
}

// TestAttemptPerExecution checks that every execution a handler gets is
// numbered one more than the last one begun, while the key stays: after an
// outcome that was never recorded, as at a crash, after a wait for a place
// and after a failure that started nothing.
func TestAttemptPerExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionStartEngineer)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionStartEngineer, "unit-1")
		r.record(r.ctx, a)
		r.start()
		r.repo.Fail("PutAction", errors.New("database is locked"), 1)
		h.gate <- rigDone
		synctest.Wait()
		r.clock.Advance(rigRetryMin)
		synctest.Wait()
		h.gate <- core.ActionOutcome{Status: core.StatusNoSandboxPlace}
		synctest.Wait()
		r.at(a.Key)
		h.gate <- core.ActionOutcome{Status: core.StatusFailed, NothingStarted: true}
		synctest.Wait()
		r.at(a.Key)
		h.gate <- rigDone
		synctest.Wait()

		k := string(executor.ExecKey(a.Key, 0))
		var keys []string
		var attempts []int
		for _, c := range h.called() {
			keys, attempts = append(keys, c.execKey), append(attempts, c.attempt)
		}
		if want := []string{k, k, k, k}; !slices.Equal(keys, want) {
			t.Errorf("execution keys %q, want %q", keys, want)
		}
		if want := []int{1, 2, 3, 4}; !slices.Equal(attempts, want) {
			t.Errorf("attempts %v, want %v", attempts, want)
		}
		key := string(a.Key)
		r.wantResults(key+"#1 no-sandbox-place", key+"#2 failed", key+"#3 done")
	})
}

// TestFailureThatStartedNothingKeepsKey checks that a session start whose
// failures started nothing, such as a material read that fails, is executed
// again under the same key, each failure counted, until the stall at the
// limit, and that a failure after something started moves to a new key.
func TestFailureThatStartedNothingKeepsKey(t *testing.T) {
	readFailed := core.ActionOutcome{Status: core.StatusFailed, Detail: "reading the grants failed", NothingStarted: true}
	execKeys := func(h *rigHandler) []string {
		var got []string
		for _, c := range h.called() {
			got = append(got, c.execKey)
		}
		return got
	}
	t.Run("stall at the limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t)
			err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
				return r.store.PutPolicy(ctx, tx, store.Policy{Project: rigProject, Document: json.RawMessage(`{"Loops":{"ActionRetries":2}}`)})
			})
			if err != nil {
				t.Fatalf("PutPolicy: %v", err)
			}
			h := r.handler(core.ActionStartEngineer)
			h.outcomes = []core.ActionOutcome{readFailed}
			a := rigAction(core.ActionStartEngineer, "unit-1")
			r.record(r.ctx, a)
			r.start()
			r.at(a.Key)
			r.at(a.Key)

			k := string(executor.ExecKey(a.Key, 0))
			if got, want := execKeys(h), []string{k, k, k}; !slices.Equal(got, want) {
				t.Errorf("execution keys %q, want %q", got, want)
			}
			if s := r.get(a.Key); s.Status != "retry-limit" || s.Failures != 3 || s.Counted != 3 || s.NextTryAt != nil {
				t.Errorf("record: %+v; want retry-limit, Failures 3, Counted 3, no retry", s)
			}
			key := string(a.Key)
			r.wantResults(key+"#1 failed "+readFailed.Detail, key+"#2 failed "+readFailed.Detail, key+"#3 retry-limit "+readFailed.Detail)
		})
	})
	t.Run("started", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t)
			h := r.handler(core.ActionStartEngineer)
			h.outcomes = []core.ActionOutcome{readFailed, {Status: core.StatusFailed, Detail: "the run failed"}, rigDone}
			a := rigAction(core.ActionStartEngineer, "unit-1")
			r.record(r.ctx, a)
			r.start()
			r.at(a.Key)
			r.at(a.Key)

			k := func(started int) string { return string(executor.ExecKey(a.Key, started)) }
			if got, want := execKeys(h), []string{k(0), k(0), k(1)}; !slices.Equal(got, want) {
				t.Errorf("execution keys %q, want %q", got, want)
			}
			if s := r.get(a.Key); s.Failures != 2 || s.StartedFailures != 1 || s.Counted != 2 {
				t.Errorf("Failures %d, StartedFailures %d, Counted %d; want 2, 1 and 2", s.Failures, s.StartedFailures, s.Counted)
			}
		})
	})
}

// TestResendMarkedForHandler checks that the handler is told of a resend:
// an execution under way at a crash and one whose start is unknown are
// marked, a first execution and a retry after a failure are not.
func TestResendMarkedForHandler(t *testing.T) {
	resends := func(h *rigHandler) []bool {
		var got []bool
		for _, c := range h.called() {
			got = append(got, c.resend)
		}
		return got
	}
	t.Run("crash, unknown start and failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t)
			h := r.handler(core.ActionStartEngineer)
			h.outcomes = []core.ActionOutcome{{Status: core.StatusStartUnknown}, {Status: core.StatusFailed}, rigDone}
			a := rigAction(core.ActionStartEngineer, "unit-1")
			r.record(r.ctx, a)
			earlier := r.clock.Now().Add(-time.Minute)
			r.put(a.Key, func(s *store.Action) { s.StartedAt = &earlier })
			r.start()
			r.at(a.Key)
			r.at(a.Key)

			if got, want := resends(h), []bool{true, true, false}; !slices.Equal(got, want) {
				t.Errorf("resend marks %v, want %v", got, want)
			}
		})
	})
	t.Run("first execution", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t)
			h := r.handler(core.ActionStartEngineer)
			r.record(r.ctx, rigAction(core.ActionStartEngineer, "unit-1"))
			r.start()

			if got, want := resends(h), []bool{false}; !slices.Equal(got, want) {
				t.Errorf("resend marks %v, want %v", got, want)
			}
		})
	})
}

// TestHandlerDefects checks that a handler error, a re-check error, a panic,
// a missing handler and an invalid outcome each become a counted failure
// with a fixed detail, logged with its class and nothing of the handler's
// text.
func TestHandlerDefects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.handler(core.ActionCloseUnitIssue).err = errors.New("open /home/someone/secret: permission denied")
		r.handler(core.ActionReopenUnitIssue).panics = true
		r.handler(core.ActionStartEngineer).recheckErr = errors.New("read /home/someone/secret: no such file")
		r.handler(core.ActionUnlinkUnitIssue).outcomes = []core.ActionOutcome{{Status: core.StatusRetryLimit, Detail: "/home/someone/secret"}}
		classes := map[ids.IdempotencyKey]string{}
		for kind, class := range map[core.ActionKind]string{
			core.ActionCloseUnitIssue: "handler-error", core.ActionStartEngineer: "handler-error", core.ActionReopenUnitIssue: "panic",
			core.ActionLinkUnitIssue: "no-handler", core.ActionUnlinkUnitIssue: "invalid-outcome",
		} {
			a := rigAction(kind, "unit-1")
			r.record(r.ctx, a)
			classes[a.Key] = class
		}
		r.start()

		var want []string
		for key, class := range classes {
			s := r.get(key)
			if s.Status != "failed" || s.Failures != 1 || s.Counted != 1 || s.LastError != "handler defect: "+class {
				t.Errorf("record of %s: %+v; want failed, counted, LastError naming %s", key, s, class)
			}
			want = append(want, string(key)+"#1 failed handler defect: "+class)
		}
		if got := r.results(); !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))) {
			t.Errorf("results %q, want %q", got, want)
		}
		logged := map[ids.IdempotencyKey]string{}
		for _, rec := range r.logs.records(t, "flow executor: recorded an action outcome") {
			logged[ids.IdempotencyKey(rec["key"].(string))], _ = rec["class"].(string)
		}
		if len(logged) != len(classes) {
			t.Errorf("classes logged %v, want %v", logged, classes)
		}
		for key, class := range classes {
			if logged[key] != class {
				t.Errorf("class logged for %s: %q, want %q", key, logged[key], class)
			}
		}
		if logs := r.logs.String(); strings.Contains(logs, "/home/someone") {
			t.Errorf("the log carries the handler's text:\n%s", logs)
		}
	})
}

// TestOwnTransactionFailureRetried checks that a failed transaction recording
// an outcome leaves the record and adds no input, and that the action runs
// again RetryMin later under the same key.
func TestOwnTransactionFailureRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		r.start()
		const injected = "write /var/lib/deepflow/flow.db: no space left on device"
		r.repo.Fail("PutAction", errors.New(injected), 1)
		h.gate <- rigDone
		synctest.Wait()

		r.wantResults()
		if s := r.get(a.Key); s.Status != "pending" || s.Tries != 0 || s.StartedAt == nil {
			t.Errorf("record after the failed transaction: %+v; want it as started, with no outcome", s)
		}
		recs := r.logs.records(t, "flow executor: an execution failed; it is tried again later")
		if len(recs) != 1 || recs[0]["class"] != "failed" || recs[0]["key"] != string(a.Key) {
			t.Errorf("failure records %v, want one with class failed and the key", recs)
		}
		if logs := r.logs.String(); strings.Contains(logs, "/var/lib") {
			t.Errorf("the log carries the store's text:\n%s", logs)
		}
		r.clock.Advance(rigRetryMin - time.Nanosecond)
		synctest.Wait()
		if n := len(h.called()); n != 1 {
			t.Fatalf("executions before RetryMin passed: %d, want 1", n)
		}
		r.clock.Advance(time.Nanosecond)
		synctest.Wait()
		h.gate <- rigDone
		synctest.Wait()
		if calls := h.called(); len(calls) != 2 || calls[1].execKey != calls[0].execKey {
			t.Errorf("executions %+v, want a second one under the same key", calls)
		}
		r.wantResults(string(a.Key) + "#1 done")
	})
}

// TestStopRecordsNothing checks that an execution cancelled by Stop records
// nothing and leaves the record marked as started.
func TestStopRecordsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		r.start()

		if err := r.exec.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if s := r.get(a.Key); s.Status != "pending" || s.Tries != 0 || s.StartedAt == nil {
			t.Errorf("record after Stop: %+v; want it as started, with no outcome", s)
		}
		r.wantResults()
		if n, wakes := len(h.called()), r.lines.got(); n != 1 || len(wakes) != 0 {
			t.Errorf("%d executions, wakes %q; want one execution and no wake", n, wakes)
		}
	})
}

// staleActions is a store.Repository whose Actions call number skip+1
// returns the list it holds, when set, as a run of the loop reads it before
// an execution of the same action commits; every other call is the store's.
type staleActions struct {
	store.Repository
	skip  int
	calls int
	list  []store.Action
}

func (s *staleActions) Actions(ctx context.Context, tx *gorm.DB, f store.ActionFilter) ([]store.Action, error) {
	s.calls++
	if list := s.list; list != nil && s.calls > s.skip {
		s.list = nil
		return list, nil
	}
	return s.Repository.Actions(ctx, tx, f)
}

// TestStaleRecordNotExecutedAgain checks that a run that read an action's
// record before an execution recorded its failure, and launches it after that
// execution ended, does not execute it again before its NextTryAt.
func TestStaleRecordNotExecutedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stale := &staleActions{}
		r := newRig(t, func(c *executor.Config) { stale.Repository, c.Repo = c.Repo, stale })
		h := r.handler(core.ActionCloseUnitIssue)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		stale.list = []store.Action{r.get(a.Key)}
		later := r.clock.Now().Add(time.Hour)
		r.put(a.Key, func(s *store.Action) {
			s.Status, s.Tries, s.Failures, s.Counted, s.NextTryAt = string(core.StatusFailed), 1, 1, 1, &later
		})
		r.start()

		if got := h.called(); len(got) != 0 {
			t.Errorf("handler called %d times before NextTryAt, want none: %v", len(got), got)
		}
		if s := r.get(a.Key); s.Tries != 1 || s.Failures != 1 {
			t.Errorf("record %+v, want the failure recorded once", s)
		}
	})
}

// TestStaleWaiterNotStartedAgain checks that a run that read a session
// start as pending and due, when it has since recorded no-sandbox-place with
// its next try ahead, does not start it again: only a release may start a
// waiter before then.
func TestStaleWaiterNotStartedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stale := &staleActions{}
		r := newRig(t, func(c *executor.Config) { stale.Repository, c.Repo = c.Repo, stale })
		h := r.handler(core.ActionCloseUnitIssue)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		stale.list = []store.Action{r.get(a.Key)}
		later := r.clock.Now().Add(time.Hour)
		r.put(a.Key, func(s *store.Action) {
			s.Status, s.Tries, s.NextTryAt = string(core.StatusNoSandboxPlace), 1, &later
		})
		r.start()

		if got := h.called(); len(got) != 0 {
			t.Errorf("handler called %d times with no release pending, want none: %v", len(got), got)
		}
		if s := r.get(a.Key); s.Tries != 1 {
			t.Errorf("Tries %d, want 1", s.Tries)
		}
	})
}

// TestReleaseGivenBack checks that a release spent on a head that is no
// longer there is given back, so that the next waiter starts with it.
func TestReleaseGivenBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stale := &staleActions{skip: 1}
		r := newRig(t, func(c *executor.Config) { stale.Repository, c.Repo = c.Repo, stale })
		r.handler(core.ActionEndSession)
		starts := r.handler(core.ActionStartEngineer)
		now := r.clock.Now()
		later := now.Add(time.Hour)
		var waiters []store.Action
		for i, unit := range []string{"unit-1", "unit-2"} {
			a := rigAction(core.ActionStartEngineer, unit)
			r.record(r.ctx, a)
			since := now.Add(-time.Duration(2-i) * time.Minute)
			r.put(a.Key, func(s *store.Action) {
				s.Status, s.Tries, s.NextTryAt, s.FirstFailureAt = string(core.StatusNoSandboxPlace), 1, &later, &since
			})
			waiters = append(waiters, r.get(a.Key))
		}
		stale.list = waiters
		r.put(waiters[0].Key, func(s *store.Action) { s.FinishedAt = &now })
		r.record(r.ctx, rigAction(core.ActionEndSession, "session-1"))
		r.start()

		want := []ids.IdempotencyKey{waiters[1].Key}
		if got := starts.keys(); !slices.Equal(got, want) {
			t.Errorf("session starts %v, want %v", got, want)
		}
	})
}

// TestResultInputTaken checks that an outcome whose result input already
// exists is not dropped silently: the record takes the next ordinal with a
// counted defect of its own class, and the line reads that one.
func TestResultInputTaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.handler(core.ActionCloseUnitIssue)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		taken := core.ActionResultInput{Action: a.Ref(), Outcome: rigDone, Try: 1}
		payload, err := json.Marshal(taken)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		err = r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
			_, _, addErr := r.store.AddInput(ctx, tx, store.Input{
				Project: rigProject, Kind: string(core.InputActionResult), Identity: taken.Identity(), Payload: payload, At: r.clock.Now(),
			})
			return addErr
		})
		if err != nil {
			t.Fatalf("AddInput: %v", err)
		}
		r.start()

		key := string(a.Key)
		r.wantResults(key+"#1 done", key+"#2 failed handler defect: duplicate-input")
		s := r.get(a.Key)
		if s.Status != "failed" || s.Tries != 2 || s.Failures != 1 || s.Counted != 1 || s.LastError != "handler defect: duplicate-input" {
			t.Errorf("record %+v; want failed at try 2, one counted failure, LastError naming duplicate-input", s)
		}
		recs := r.logs.records(t, "flow executor: recorded an action outcome")
		if len(recs) != 1 || recs[0]["class"] != "duplicate-input" {
			t.Errorf("records %v, want one with class duplicate-input", recs)
		}
	})
}

// TestRetryEntryDroppedWhenRecordEnds checks that the entry of an action
// whose own transaction failed leaves the retry table when the line finishes
// the record, not only when the action is launched again.
func TestRetryEntryDroppedWhenRecordEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		r.start()
		r.repo.Fail("PutAction", errors.New("disk I/O error"), 1)
		h.gate <- rigDone
		synctest.Wait()
		if n := r.exec.RetryEntries(); n != 1 {
			t.Fatalf("retry entries after the failed transaction: %d, want 1", n)
		}

		err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
			return r.exec.Update(ctx, tx, core.ActionWrite{Action: a.Ref()}, r.clock.Now())
		})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		r.exec.Wake()
		synctest.Wait()
		if n := r.exec.RetryEntries(); n != 0 {
			t.Errorf("retry entries after the record ended: %d, want 0", n)
		}
	})
}

// TestPruneActionsDropsRetryEntries checks that PruneActions prunes through
// the store in the caller's transaction and that the retry entries of the
// records it pruned leave the table after the commit, a rolled-back prune
// leaving them.
func TestPruneActionsDropsRetryEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		r.start()
		r.repo.Fail("PutAction", errors.New("disk I/O error"), 1)
		h.gate <- rigDone
		synctest.Wait()
		now := r.clock.Now()
		err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
			if err := r.exec.Update(ctx, tx, core.ActionWrite{Action: a.Ref()}, now); err != nil {
				return err
			}
			return r.exec.Record(ctx, tx, []core.Action{rigAction(core.ActionCloseUnitIssue, "unit-2")}, now)
		})
		if err != nil {
			t.Fatalf("finishing the action: %v", err)
		}
		before := now.Add(time.Minute)

		rolledBack := errors.New("rolled back")
		err = recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
			if n, pruneErr := r.exec.PruneActions(ctx, tx, rigProject, before); pruneErr != nil || n != 1 {
				t.Errorf("PruneActions = %d, %v; want 1, nil", n, pruneErr)
			}
			return rolledBack
		})
		if !errors.Is(err, rolledBack) {
			t.Fatalf("transaction: %v", err)
		}
		if n := r.exec.RetryEntries(); n != 1 {
			t.Errorf("retry entries after a rolled-back prune: %d, want 1", n)
		}

		var pruned int
		err = recordIn(r, func(ctx context.Context, tx *gorm.DB) (err error) {
			pruned, err = r.exec.PruneActions(ctx, tx, rigProject, before)
			return err
		})
		if err != nil || pruned != 1 {
			t.Fatalf("PruneActions = %d, %v; want 1, nil", pruned, err)
		}
		if n := r.exec.RetryEntries(); n != 0 {
			t.Errorf("retry entries after the prune: %d, want 0", n)
		}
	})
}

// TestResendStaysUntilReached checks that a session start under way at a
// crash stays a resend for its next executions while each ends before the
// downstream call (no sandbox place, backend unreachable, a failure that
// started nothing): none is re-checked, even when the action is no longer
// due, and the last, a failure after the call started, ends the resends.
func TestResendStaysUntilReached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionStartEngineer)
		h.notDue = true
		h.outcomes = []core.ActionOutcome{
			{Status: core.StatusNoSandboxPlace},
			{Status: core.StatusSandboxBackendUnreachable},
			{Status: core.StatusFailed, NothingStarted: true},
			{Status: core.StatusFailed},
			rigDone,
		}
		a := rigAction(core.ActionStartEngineer, "unit-1")
		r.record(r.ctx, a)
		earlier := r.clock.Now().Add(-time.Minute)
		r.put(a.Key, func(s *store.Action) { s.StartedAt = &earlier })
		r.start()
		for range 3 {
			r.at(a.Key)
		}

		var got []bool
		for _, c := range h.called() {
			got = append(got, c.resend)
		}
		if want := []bool{true, true, true, true}; !slices.Equal(got, want) {
			t.Errorf("resend marks %v, want %v", got, want)
		}
		if re := h.rechecked(); len(re) != 0 {
			t.Errorf("re-checks %v, want none", re)
		}
		if s := r.get(a.Key); s.StartedAt != nil || s.Status != string(core.StatusFailed) {
			t.Errorf("record %+v, want failed and not started after the call was reached", s)
		}
	})
}

// TestResendStaysAfterLimit checks that a session start under way at a crash
// whose executions fail before the downstream call until the retry limit is
// still a resend after the user's retry: it is executed without a re-check,
// even when the action is no longer due, under the same key.
func TestResendStaysAfterLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
			return r.store.PutPolicy(ctx, tx, store.Policy{Project: rigProject, Document: json.RawMessage(`{"Loops":{"ActionRetries":1}}`)})
		})
		if err != nil {
			t.Fatalf("PutPolicy: %v", err)
		}
		h := r.handler(core.ActionStartEngineer)
		h.notDue = true
		readFailed := core.ActionOutcome{Status: core.StatusFailed, Detail: "reading the grants failed", NothingStarted: true}
		h.outcomes = []core.ActionOutcome{readFailed, readFailed, rigDone}
		a := rigAction(core.ActionStartEngineer, "unit-1")
		r.record(r.ctx, a)
		earlier := r.clock.Now().Add(-time.Minute)
		r.put(a.Key, func(s *store.Action) { s.StartedAt = &earlier })
		r.start()
		r.at(a.Key)
		if s := r.get(a.Key); s.Status != string(core.StatusRetryLimit) || s.StartedAt == nil {
			t.Errorf("record %+v, want retry-limit and still started", s)
		}
		err = recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
			return r.exec.Update(ctx, tx, core.ActionWrite{Action: a.Ref(), Restart: true}, r.clock.Now())
		})
		if err != nil {
			t.Fatalf("Update restart: %v", err)
		}
		r.exec.Wake()
		synctest.Wait()

		k := string(executor.ExecKey(a.Key, 0))
		var want []rigCall
		for attempt := 1; attempt <= 3; attempt++ {
			want = append(want, rigCall{tenant: rigTenant, key: a.Key, execKey: k, resend: true, attempt: attempt})
		}
		if got := h.called(); !slices.Equal(got, want) {
			t.Errorf("executions %+v, want three resends under %s", got, k)
		}
		if re := h.rechecked(); len(re) != 0 {
			t.Errorf("re-checks %v, want none", re)
		}
		if s := r.get(a.Key); s.Status != string(core.StatusDone) {
			t.Errorf("record %+v, want done", s)
		}
	})
}

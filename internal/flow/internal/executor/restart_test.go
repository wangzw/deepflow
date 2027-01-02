package executor_test

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestRestartResendsUnfinished checks what a start does with the records a
// previous process left: it resends the execution under way at the crash
// under its key without a re-check, re-checks and runs a pending session
// start, runs a waiting action at its time, and leaves the finished records
// and those at done, not-executed or retry-limit.
func TestRestartResendsUnfinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		starts := r.handler(core.ActionStartEngineer)
		closes := r.handler(core.ActionCloseUnitIssue)
		crashed := rigAction(core.ActionStartEngineer, "unit-1")
		pending := rigAction(core.ActionStartEngineer, "unit-2")
		waiting := rigAction(core.ActionCloseUnitIssue, "unit-3")
		finished := rigAction(core.ActionCloseUnitIssue, "unit-4")
		unread := rigAction(core.ActionCloseUnitIssue, "unit-5")
		skipped := rigAction(core.ActionStartEngineer, "unit-6")
		limit := rigAction(core.ActionCloseUnitIssue, "unit-7")
		r.record(r.ctx, crashed, pending, waiting, finished, unread, skipped, limit)
		now := r.clock.Now()
		earlier, later := now.Add(-time.Minute), now.Add(time.Hour)
		failed := string(core.StatusFailed)
		r.put(crashed.Key, func(s *store.Action) {
			s.Status, s.Tries, s.Failures, s.StartedFailures, s.Counted, s.StartedAt = failed, 1, 1, 1, 1, &earlier
		})
		r.put(waiting.Key, func(s *store.Action) { s.Status, s.Tries, s.Failures, s.Counted, s.NextTryAt = failed, 1, 1, 1, &later })
		r.put(finished.Key, func(s *store.Action) { s.Status, s.Tries, s.FinishedAt = string(core.StatusDone), 1, &earlier })
		r.put(unread.Key, func(s *store.Action) { s.Status, s.Tries = string(core.StatusDone), 1 })
		r.put(skipped.Key, func(s *store.Action) { s.Status, s.Tries = string(core.StatusNotExecuted), 1 })
		r.put(limit.Key, func(s *store.Action) {
			s.Status, s.Tries, s.Failures, s.Counted = string(core.StatusRetryLimit), rigRetries+1, rigRetries+1, rigRetries+1
		})
		r.start()

		got := map[ids.IdempotencyKey]string{}
		for _, c := range starts.called() {
			got[c.key] = c.execKey
		}
		want := map[ids.IdempotencyKey]string{
			crashed.Key: string(executor.ExecKey(crashed.Key, 1)), pending.Key: string(executor.ExecKey(pending.Key, 0)),
		}
		if len(starts.called()) != 2 || got[crashed.Key] != want[crashed.Key] || got[pending.Key] != want[pending.Key] {
			t.Errorf("session starts %+v, want %v", starts.called(), want)
		}
		if re := starts.rechecked(); !slices.Equal(re, []ids.IdempotencyKey{pending.Key}) {
			t.Errorf("re-checks %v, want only %s", re, pending.Key)
		}
		if n := len(closes.called()); n != 0 {
			t.Errorf("%d other executions at the start, want none", n)
		}
		r.clock.Set(later)
		synctest.Wait()
		if got := closes.keys(); !slices.Equal(got, []ids.IdempotencyKey{waiting.Key}) {
			t.Errorf("executions at the waiting action's time %v, want %s", got, waiting.Key)
		}
	})
}

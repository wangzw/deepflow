package reconcile

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func timedFlowAt(h, m int) time.Time { return time.Date(2026, 3, 2, h, m, 0, 0, time.UTC) }

func timedFlowPeriod(kind PeriodKind) Period {
	end := timedFlowAt(10, 45)
	p := Period{Kind: kind, Start: timedFlowAt(10, 0), End: &end}
	switch kind {
	case PeriodHold:
		p.Scope = Object{Project: "p", Kind: ObjectItem, ID: "u1"}
	default:
		p.Scope = Object{Project: "p", Kind: ObjectProject}
	}
	return p
}

func timedFlowSnapshot(actions ...FlowAction) Snapshot {
	lim := ResolvedLimits{ActionBlocked: 30 * time.Minute, Retrying: 30 * time.Minute}
	return Snapshot{
		Now:    timedFlowAt(11, 0),
		Limits: LimitSet{Default: Limits{Resolved: lim}},
		Flow:   FlowFacts{Actions: actions},
	}
}

func timedFlowAction(id string) FlowAction {
	return FlowAction{
		ID:        id,
		Item:      Object{Project: "p", Kind: ObjectItem, ID: "u1"},
		CreatedAt: timedFlowAt(10, 0),
	}
}

func timedFlowRetry(id string, cause *CauseKey) FlowAction {
	a := timedFlowAction(id)
	a.Retrying, a.FirstFailureAt, a.LastError, a.Cause = true, timedFlowAt(10, 0), "boom", cause
	return a
}

func timedFlowRun(t *testing.T, s Snapshot, periods ...Period) TimedResult {
	t.Helper()
	res, err := timedJudgeFlow(s, timedTrainElapsed{now: s.Now, periods: periods})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Propose)+len(res.Clear) != 0 {
		t.Errorf("flow rows proposed or cleared runs: %+v", res)
	}
	return res
}

func timedFlowKeys(as []Anomaly) string {
	var out []string
	for _, a := range as {
		out = append(out, string(a.Key))
	}
	return strings.Join(out, ",")
}

func timedFlowWant(t *testing.T, res TimedResult, found, cand string) {
	t.Helper()
	if got := timedFlowKeys(res.Found); got != found {
		t.Errorf("Found = %q, want %q", got, found)
	}
	if got := timedFlowKeys(res.Candidates); got != cand {
		t.Errorf("Candidates = %q, want %q", got, cand)
	}
}

func timedFlowCause(t *testing.T, k CauseKey, err error) *CauseKey {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return &k
}

func TestJudgeFlowActions(t *testing.T) {
	t.Run("running, retry-limited and counted-retry actions are not judged", func(t *testing.T) {
		running := timedFlowAction("a1")
		running.Running = "step"
		limited := timedFlowAction("a2")
		limited.AtRetryLimit = true
		limitedRetry := timedFlowRetry("a3", nil)
		limitedRetry.AtRetryLimit = true
		counted := timedFlowRetry("a4", nil)
		counted.CountsRetries = true
		res := timedFlowRun(t, timedFlowSnapshot(running, limited, limitedRetry, counted))
		timedFlowWant(t, res, "", "")
	})

	t.Run("an action not done is found over the limit and never a candidate", func(t *testing.T) {
		a := timedFlowAction("a1")
		s := timedFlowSnapshot(a)
		s.Flow.Items = []FlowItem{{Object: a.Item, Waits: []WaitFact{{}}}}
		res := timedFlowRun(t, s)
		timedFlowWant(t, res, "action-pending:a1", "")
		got := res.Found[0]
		if got.StopsDispatch || got.Source != SourceReconcile || len(got.Affected) != 1 {
			t.Errorf("anomaly shape = %+v", got)
		}
		if !got.Since.Equal(a.CreatedAt) || len(got.Affected[0].Waiting) != 1 || got.Affected[0].Object != a.Item {
			t.Errorf("affected = %+v", got.Affected[0])
		}

		young := timedFlowAction("a2")
		young.CreatedAt = timedFlowAt(10, 45)
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(young)), "", "")
		equal := timedFlowAction("a3")
		equal.CreatedAt = timedFlowAt(10, 30)
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(equal)), "", "")
	})

	t.Run("a session start subtracts dispatch stop, pause and hold", func(t *testing.T) {
		for _, kind := range []PeriodKind{PeriodDispatchStopped, PeriodProjectPaused, PeriodHold} {
			a := timedFlowAction("a1")
			a.StartsSession = true
			timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(a), timedFlowPeriod(kind)), "", "")

			plain := timedFlowAction("a1")
			timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(plain), timedFlowPeriod(kind)), "action-pending:a1", "")
		}
	})

	t.Run("an action that needs the platform subtracts unreadable time", func(t *testing.T) {
		a := timedFlowAction("a1")
		a.NeedsPlatform = true
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(a), timedFlowPeriod(PeriodPlatformUnreadable)), "", "")
		b := timedFlowAction("a1")
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(b), timedFlowPeriod(PeriodPlatformUnreadable)), "action-pending:a1", "")
	})

	t.Run("a retrying action with its own key is found over the limit", func(t *testing.T) {
		res := timedFlowRun(t, timedFlowSnapshot(timedFlowRetry("a1", nil)))
		timedFlowWant(t, res, "action-blocked:a1", "")
		if res.Found[0].Affected[0].LastError != "boom" || !res.Found[0].Since.Equal(timedFlowAt(10, 0)) {
			t.Errorf("anomaly = %+v", res.Found[0])
		}
		own, err := ActionBlockedKey("a1")
		res = timedFlowRun(t, timedFlowSnapshot(timedFlowRetry("a1", timedFlowCause(t, own, err))))
		timedFlowWant(t, res, "action-blocked:a1", "")
	})

	t.Run("a retrying action below the limit is a candidate only with a shared cause", func(t *testing.T) {
		shared, err := ParseCauseKey(string(CausePlatformUnreadable))
		c := timedFlowCause(t, shared, err)
		young := timedFlowRetry("a1", c)
		young.FirstFailureAt = timedFlowAt(10, 45)
		ownYoung := timedFlowRetry("a2", nil)
		ownYoung.FirstFailureAt = timedFlowAt(10, 45)
		res := timedFlowRun(t, timedFlowSnapshot(young, ownYoung))
		timedFlowWant(t, res, "", string(CausePlatformUnreadable))

		old := timedFlowRetry("a3", c)
		res = timedFlowRun(t, timedFlowSnapshot(old))
		timedFlowWant(t, res, string(CausePlatformUnreadable), "")
	})

	t.Run("a retrying action subtracts the same periods", func(t *testing.T) {
		a := timedFlowRetry("a1", nil)
		a.StartsSession, a.NeedsPlatform = true, true
		s := timedFlowSnapshot(a)
		timedFlowWant(t, timedFlowRun(t, s, timedFlowPeriod(PeriodDispatchStopped)), "", "")
		timedFlowWant(t, timedFlowRun(t, s, timedFlowPeriod(PeriodPlatformUnreadable)), "", "")
	})

	t.Run("a credential action with an unanswered pending item is not judged", func(t *testing.T) {
		k, err := CredentialKey("github")
		a := timedFlowRetry("a1", timedFlowCause(t, k, err))
		s := timedFlowSnapshot(a)
		timedFlowWant(t, timedFlowRun(t, s), "credential:github", "")

		s.Ledger.Pending = []PendingFact{{Project: "p", ID: "1", Unanswered: true, Credential: "github"}}
		timedFlowWant(t, timedFlowRun(t, s), "", "")
		s.Ledger.Pending[0].Unanswered = false
		timedFlowWant(t, timedFlowRun(t, s), "credential:github", "")
	})

	t.Run("only a pending item of the project naming the credential counts", func(t *testing.T) {
		k, err := CredentialKey("github")
		s := timedFlowSnapshot(timedFlowRetry("a1", timedFlowCause(t, k, err)))
		for _, p := range []PendingFact{
			{Project: "p", ID: "1", Unanswered: true, Credential: "gitlab"},
			{Project: "q", ID: "2", Unanswered: true, Credential: "github"},
			{Project: "p", ID: "3", Unanswered: true, Items: []ids.ItemID{"u1"}},
		} {
			s.Ledger.Pending = []PendingFact{p}
			timedFlowWant(t, timedFlowRun(t, s), "credential:github", "")
		}
	})

	t.Run("an action not done for a credential with an unanswered pending item is not judged", func(t *testing.T) {
		k, err := CredentialKey("x")
		a := timedFlowAction("a1")
		a.Cause = timedFlowCause(t, k, err)
		s := timedFlowSnapshot(a)
		timedFlowWant(t, timedFlowRun(t, s), "action-pending:a1", "")

		s.Ledger.Pending = []PendingFact{{Project: "p", ID: "1", Unanswered: true, Credential: "x"}}
		timedFlowWant(t, timedFlowRun(t, s), "", "")
		s.Ledger.Pending[0].Credential = "y"
		timedFlowWant(t, timedFlowRun(t, s), "action-pending:a1", "")
		s.Ledger.Pending[0].Credential, s.Ledger.Pending[0].Project = "x", "q"
		timedFlowWant(t, timedFlowRun(t, s), "action-pending:a1", "")
	})

	t.Run("an action blocked by a dispatch-stopping cause is a candidate only", func(t *testing.T) {
		backend := CauseSandboxBackend
		retry := timedFlowRetry("a1", &backend)
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(retry)), "", string(CauseSandboxBackend))

		token := CausePlatformToken
		old := timedFlowAction("a2")
		old.Cause = &token
		young := timedFlowAction("a3")
		young.Cause, young.CreatedAt = &token, timedFlowAt(10, 45)
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(old, young)), "",
			string(CausePlatformToken)+","+string(CausePlatformToken))

		capacity := CauseSandboxCapacity
		other := timedFlowAction("a4")
		other.Cause = &capacity
		timedFlowWant(t, timedFlowRun(t, timedFlowSnapshot(other)), "action-pending:a4", "")
	})

	t.Run("an action not done with a malformed cause is an error", func(t *testing.T) {
		bad := CauseKey("Sandbox-Backend")
		a := timedFlowAction("a1")
		a.Cause = &bad
		s := timedFlowSnapshot(a)
		res, err := timedJudgeFlow(s, timedTrainElapsed{now: s.Now})
		if !errors.Is(err, ErrInvalidCauseKey) || len(res.Found)+len(res.Candidates) != 0 {
			t.Errorf("res = %+v, err = %v; want an ErrInvalidCauseKey error", res, err)
		}
	})

	t.Run("an unresolved limit or a bad id is an error", func(t *testing.T) {
		s := timedFlowSnapshot(timedFlowAction("a1"))
		s.Limits.Default.Resolved.ActionBlocked = 0
		_, err := timedJudgeFlow(s, timedTrainElapsed{now: s.Now})
		if err == nil || !strings.Contains(err.Error(), "ActionBlocked") {
			t.Errorf("err = %v", err)
		}

		s = timedFlowSnapshot(timedFlowRetry("a1", nil))
		s.Limits.Default.Resolved.Retrying = -1
		_, err = timedJudgeFlow(s, timedTrainElapsed{now: s.Now})
		if err == nil || !strings.Contains(err.Error(), "Retrying") {
			t.Errorf("err = %v", err)
		}

		s = timedFlowSnapshot(timedFlowAction(""), timedFlowRetry("", nil))
		res, err := timedJudgeFlow(s, timedTrainElapsed{now: s.Now})
		if err == nil || len(res.Found)+len(res.Candidates) != 0 {
			t.Errorf("res = %+v, err = %v", res, err)
		}
	})
}

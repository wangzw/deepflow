package projects_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
)

// fetchInput returns the input of the fetch timer falling due at at.
func fetchInput(at time.Time) core.Input {
	return coretest.Timer(core.InputTimerFetchTargetBranch, project, at, core.FetchTimerKey, onProject)
}

// TestFetchTimer checks the rule of 定时抓取目标分支: the next timer is put
// a fetch interval on, and a fetch is recorded unless one is unfinished.
func TestFetchTimer(t *testing.T) {
	t.Run("timer put and action recorded", func(t *testing.T) {
		in := fetchInput(now)
		p := run(t, unfinished(), nameFetchTimer, in)
		if !reflect.DeepEqual(p.Flow, []core.FlowWrite{core.FetchTimer(now.Add(10 * time.Minute))}) {
			t.Errorf("flow %#v, want the timer for 10 minutes on", p.Flow)
		}
		onlyAction(t, p, in, core.ActionFetchTargetBranch, "{}")
	})
	t.Run("interval of the policy", func(t *testing.T) {
		s := storing(func(p *flow.Policy) { p.FetchInterval = 25 * time.Minute })
		if p := run(t, s, nameFetchTimer, fetchInput(now)); !reflect.DeepEqual(p.Flow, []core.FlowWrite{core.FetchTimer(now.Add(25 * time.Minute))}) {
			t.Errorf("flow %#v, want the timer for 25 minutes on", p.Flow)
		}
	})
	t.Run("none while one is unfinished", func(t *testing.T) {
		p := run(t, unfinished(core.ActionFetchTargetBranch), nameFetchTimer, fetchInput(now))
		if !reflect.DeepEqual(p.Flow, []core.FlowWrite{core.FetchTimer(now.Add(10 * time.Minute))}) || len(p.Actions) > 0 {
			t.Errorf("flow %#v, actions %+v, want the timer and no action", p.Flow, p.Actions)
		}
	})
	t.Run("another unfinished action does not hold it", func(t *testing.T) {
		in := fetchInput(now)
		onlyAction(t, run(t, unfinished(core.ActionSuspendProjectSandbox), nameFetchTimer, in), in, core.ActionFetchTargetBranch, "{}")
	})
	t.Run("keys differ per firing", func(t *testing.T) {
		a := run(t, unfinished(), nameFetchTimer, fetchInput(now)).Actions[0].Key
		b := run(t, unfinished(), nameFetchTimer, fetchInput(now.Add(time.Minute))).Actions[0].Key
		if a == b {
			t.Errorf("two firings record the key %s", a)
		}
	})
	t.Run("another input", func(t *testing.T) {
		checkStalled(t, nameFetchTimer, idleInput(now))
	})
}

// TestFetchResults checks the rule of the results of the two fetch kinds:
// nothing is written unless the retry limit is reached, which gives the stall
// record about the action's object.
func TestFetchResults(t *testing.T) {
	for _, k := range []core.ActionKind{core.ActionFetchTargetBranch, core.ActionUpdateRemoteRefs} {
		t.Run(string(k), func(t *testing.T) {
			data := `{"targets":[{"target":"main","exists":true,"commit":"c2","previous":"c1","changed":true,"contains":[]}]}`
			checkFlow(t, run(t, unfinished(), nameFetchResult, resultOf(k, core.StatusDone, data)))
			for _, st := range []core.ActionStatus{core.StatusFailed, core.StatusNotExecuted, core.StatusNoSandboxPlace} {
				checkFlow(t, run(t, unfinished(), nameFetchResult, resultOf(k, st, "")))
			}
			checkFlow(t, run(t, unfinished(), nameFetchResult, resultOf(k, core.StatusRetryLimit, "")), retryLimitStall(k, flow.StallRetryLimit))
		})
	}
	t.Run("another input", func(t *testing.T) {
		checkStalled(t, nameFetchResult, fetchInput(now))
		checkStalled(t, nameFetchResult, resultOf(core.ActionSetObservation, core.StatusDone, ""))
	})
}

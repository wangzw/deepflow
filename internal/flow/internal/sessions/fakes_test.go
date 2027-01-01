package sessions

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	retryMin = 10 * time.Second
	retryMax = 80 * time.Second
)

var (
	t0          = time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	testProject = ids.New[ids.ProjectID]()
	testUnit    = ids.New[ids.ItemID]()
	testTask    = ids.New[ids.ItemID]()
	testReport  = ids.New[ids.ReportID]()
	newSession  = ids.New[ids.SessionID]()
	newRun      = ids.New[ids.RunID]()
)

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), "tenant-a")
}

// newAgent returns an agent double whose Start and Resume begin newSession
// and newRun, and whose session has no runs.
func newAgent() *porttest.Agent {
	return &porttest.Agent{
		StartFunc: func(context.Context, port.StartSession) (port.SessionStarted, error) {
			return port.SessionStarted{Session: newSession, Run: newRun}, nil
		},
		ResumeFunc: func(_ context.Context, req port.ResumeSession) (port.SessionStarted, error) {
			return port.SessionStarted{Session: req.Session, Run: newRun}, nil
		},
		RunsFunc: func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return nil, nil },
	}
}

func newStarter(t *testing.T, a port.Agent, clk *clocktest.Manual) *Starter {
	t.Helper()
	s, err := New(Config{
		Agent: a, Clock: clk, RetryMin: retryMin, RetryMax: retryMax,
		Recheck: func(*core.Snapshot, core.Action) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// action returns the action of kind on its object carrying b.
func action(t *testing.T, kind core.ActionKind, b core.SessionBrief) core.Action {
	t.Helper()
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	a := core.Action{Kind: kind, Project: testProject, Key: "start/1", Payload: raw}
	switch kind.Props().Object {
	case core.ObjectUnit:
		a.Object = core.ObjectRef{Kind: core.ObjectUnit, ID: string(testUnit)}
	case core.ObjectTask:
		a.Object = core.ObjectRef{Kind: core.ObjectTask, ID: string(testTask)}
	case core.ObjectReport:
		a.Object = core.ObjectRef{Kind: core.ObjectReport, ID: string(testReport)}
	default:
		a.Object = core.ObjectRef{Kind: core.ObjectProject}
	}
	return a
}

// calls returns the arguments of agent's calls of method, in order.
func calls[T any](a *porttest.Agent, method string) []T {
	var out []T
	for _, c := range a.Calls() {
		if c.Method == method {
			out = append(out, c.Args[0].(T))
		}
	}
	return out
}

// ended is a run of session that ended at at with an outcome of kind.
func ended(session ids.SessionID, at time.Time, kind port.OutcomeKind) port.RunInfo {
	return port.RunInfo{
		ID: ids.New[ids.RunID](), Session: session, StartedAt: at.Add(-time.Minute), EndedAt: at,
		Outcome: &port.Outcome{Kind: kind},
	}
}

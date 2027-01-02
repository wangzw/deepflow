package records_test

import (
	"context"
	"fmt"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide"
	decidetask "github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

// TestLoadTaskReadsEndedUnits checks, with the rules of decide.Rules and the
// precondition they register over the loaded snapshot, that a task that has
// not ended is held with its ended
// units, whose facts its rules read (design-flow "任务的判定表"): a verifying
// task whose one theme unit landed, with the statement that no units follow,
// ends without verification; a pending item its architect raised on that
// unit and that has no answer keeps a verified task waiting and holds back
// the matter the raising run concludes.
func TestLoadTaskReadsEndedUnits(t *testing.T) {
	const (
		// proj is a project the actions of the rules can name.
		proj    = ids.ProjectID("0190a0b2-0000-7000-8000-00000000aa01")
		session = ids.SessionID("session-a")
		run     = ids.RunID("run-a")
	)
	taskRef := core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}
	rules, err := decide.Rules()
	if err != nil {
		t.Fatal(err)
	}
	ledger := func(unit func(*port.UnitValues), tv func(*port.TaskValues)) *porttest.Ledger {
		u := unitValues("unit-t", "task-a", proj, port.StatusLanded)
		u.Theme = true
		unit(&u)
		v := taskValues("task-a", proj, port.ItemInfo{ID: "unit-t", Kind: port.ItemKindUnit, Project: proj, Parent: "task-a", Task: "task-a", Unit: "unit-t", Status: port.StatusLanded})
		v.NoMoreUnits, v.UnitsEnded = true, true
		tv(&v)
		l := ledgerItems{units: map[ids.ItemID]port.UnitValues{"unit-t": u}, tasks: map[ids.ItemID]port.TaskValues{"task-a": v}}.port()
		// ledgerItems answers the pending items of project only.
		l.ProjectPendingsFunc = func(_ context.Context, _ *gorm.DB, p ids.ProjectID) ([]port.PendingValue, error) {
			if p != proj {
				return nil, fmt.Errorf("pending items of project %q, want %q", p, proj)
			}
			return nil, nil
		}
		return l
	}
	scope := core.Scope{Tasks: []ids.ItemID{"task-a"}}

	r := open(t)
	err = r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.w.Write(ctx, tx, proj, core.TaskRecordWrite{Task: "task-a", ArchitectReturned: true}, at(1))
	})
	if err != nil {
		t.Fatal(err)
	}
	s := r.loadIn(proj, ledger(func(*port.UnitValues) {}, func(*port.TaskValues) {}), agentRuns(), branches(), scope)
	n, ok, err := rules.NextStep(s, taskRef)
	if err != nil || !ok || n.Action != nil || len(n.Ledger) != 1 {
		t.Errorf("next step %+v, %v, %v, want the end of the task", n, ok, err)
	} else if e, _ := n.Ledger[0].(port.RecordEvent); e.Payload != (port.Completed{}) {
		t.Errorf("ledger write %+v, want the task completed", n.Ledger[0])
	}

	raised := func(u *port.UnitValues) {
		u.Pendings = []port.PendingValue{{ID: "pending-t", Subject: port.PendingSubject{Item: "unit-t"}, Raiser: run, RaisedAt: at(1)}}
	}
	yes := true
	verified := func(v *port.TaskValues) { v.Verification = &yes }
	s = r.loadIn(proj, ledger(raised, verified), agentRuns(), branches(), scope)
	// The architect's session and run, which the loader of sessions adds.
	s.Sessions = map[ids.SessionID]*core.SessionView{session: {Role: port.SessionKindArchitect, Object: taskRef, Latest: run}}
	s.Runs = map[ids.RunID]*core.RunView{run: {ID: run, Session: session, StartedAt: at(1), Ended: true, Outcome: &port.Outcome{Kind: port.OutcomeValidResult}}}
	n, ok, err = rules.NextStep(s, taskRef)
	if err != nil || !ok || n.Wait != decidetask.WaitAnswer || len(n.Ledger) != 0 {
		t.Errorf("next step %+v, %v, %v, want the wait for the answer", n, ok, err)
	}

	e, found := rules.Other.Lookup("对交办的事的结论")
	if !found {
		t.Fatal("no rule for the conclusion")
	}
	in := coretest.Run(proj, at(2), run, session, "", &kinds.ArchitectResult{
		Envelope:     kinds.Envelope{Kind: kinds.KindArchitectResult},
		Conclusion:   kinds.Conclusion{Matter: string(flow.OriginVerify), Outcome: kinds.OutcomeVerify},
		Verification: &kinds.Verification{Result: kinds.VerificationResultPassed, Text: "done"},
		NoMoreUnits:  true,
	})
	p := e.Rule(s, in, taskRef)
	held := false
	for _, w := range p.Flow {
		if q, ok := w.(core.QueueWrite); ok && !q.Removed && q.Entry.HeldBack != nil &&
			*q.Entry.HeldBack == (flow.HeldBack{Kind: flow.HeldBackPending, Ref: "pending-t"}) {
			held = true
		}
	}
	if !held || len(p.Ledger) != 0 {
		t.Errorf("plan %+v, want the matter held back for the pending item and nothing concluded", p)
	}
}

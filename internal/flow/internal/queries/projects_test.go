package queries_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func fixedLimit(d time.Duration) flow.LimitSpec { return flow.LimitSpec{Fixed: d} }

// storedPolicy is a policy that passes Policy.Validate, with engineers
// concurrent engineer runs.
func storedPolicy(engineers int) flow.Policy {
	return flow.Policy{
		Loops: flow.LoopLimits{
			ReviewReturns: 3, VerificationFailures: 3, PlanRoundTrips: 3, SegmentRebuilds: 3,
			TrainJudgements: 3, EngineerStuck: 3, EngineerQuestions: 3, ScheduledResumes: 5,
			ArchitectQuestions: 3, FollowUpReports: 2, SubmissionCheckFailures: 3, EmptyPlanResumes: 2,
			FaultRoundTrips: 3, InvalidResults: 3, ActionRetries: 5,
		},
		Sizes:              flow.SizeLimits{WorkItemsPerUnit: 7, DependencyDepth: 5, ChangeSize: 3000},
		Engineers:          engineers,
		ProjectSandboxIdle: 30 * time.Minute,
		StepTimeout:        30 * time.Minute,
		Limits: flow.ReconcileLimits{
			SilentFor: fixedLimit(20 * time.Minute), StopGrace: fixedLimit(5 * time.Minute),
			SegmentBuild: flow.LimitSpec{Multiple: 3, Floor: 30 * time.Minute}, SegmentCheck: fixedLimit(time.Hour),
			ActionBlocked: fixedLimit(30 * time.Minute), Retrying: fixedLimit(time.Hour),
			Mismatch: fixedLimit(10 * time.Minute), PlatformUnreadable: fixedLimit(15 * time.Minute),
		},
		ObserveInterval: flow.DefaultObserveInterval,
		FetchInterval:   10 * time.Minute,
		DispatchRetry:   15 * time.Minute,
		Retention:       720 * time.Hour,
		Image:           "ghcr.io/example/dev:1",
	}
}

func (r rig) putPolicy(project ids.ProjectID, p flow.Policy) {
	r.t.Helper()
	doc, err := json.Marshal(p)
	if err != nil {
		r.t.Fatalf("marshal policy: %v", err)
	}
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		return r.store.PutPolicy(ctx, tx, store.Policy{Project: project, Document: doc})
	})
}

func neverMet(project ids.ProjectID, box string, waiting, counterpart ids.ItemID, n int) store.QueueItem {
	return store.QueueItem{
		Project: project, Owner: store.Object{Kind: string(flow.ObjectTask), ID: uid(500 + n)}, Box: box,
		Kind: string(flow.OriginNeverMet), Units: []ids.ItemID{waiting}, Payload: []byte(`{}`), CreatedAt: at(n),
		Dependency: &store.DependencyRef{
			Kind: string(flow.DependencyKindDependency), Waiting: waiting, Counterpart: counterpart,
			Until: "landed", Blocks: "start",
		},
	}
}

func engineerRun(project ids.ProjectID, unit ids.ItemID) port.RunInfo {
	return port.RunInfo{Kind: port.SessionKindEngineer, Owner: port.Owner{Project: project, Item: unit}}
}

// TestProjects checks each field of a project's view: the stored policy, the
// pauses and stops in order, the distinct units counted as running
// engineers, and only the open never-met entries of the architect's queue.
func TestProjects(t *testing.T) {
	r := open(t)
	if none, err := r.q.Projects(r.ctx, nil, ""); err != nil || len(none) != 0 {
		t.Fatalf("Projects of nothing = %+v, %v", none, err)
	}
	r.putPolicy(projectA, storedPolicy(4))
	r.putPolicy(projectB, storedPolicy(2))
	r.putPolicy("", storedPolicy(9))
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		if _, err := r.store.StartPause(ctx, tx, projectA, at(1), "p1"); err != nil {
			return err
		}
		if _, err := r.store.EndPause(ctx, tx, projectA, at(2), "r1"); err != nil {
			return err
		}
		if _, err := r.store.StartPause(ctx, tx, projectA, at(3), "p2"); err != nil {
			return err
		}
		ended := at(5)
		if _, err := r.store.StartDispatchStop(ctx, tx, store.DispatchStop{
			Project: projectA, Reason: string(flow.DispatchStopLoginExpired), StartedAt: at(1), EndedAt: &ended,
		}); err != nil {
			return err
		}
		retry := at(9)
		if _, err := r.store.StartDispatchStop(ctx, tx, store.DispatchStop{
			Project: projectA, Reason: string(flow.DispatchStopUsageLimit), StartedAt: at(6), NextTryAt: &retry,
		}); err != nil {
			return err
		}
		for _, item := range []store.QueueItem{
			neverMet(projectA, "architect", unitA, unitB, 1),
			neverMet(projectA, "mailbox", unitA, unitC, 2),
			neverMet(projectA, "architect", unitB, unitC, 3),
			neverMet(projectB, "architect", unitD, unitE, 4),
		} {
			if _, err := r.store.AddQueueItem(ctx, tx, item); err != nil {
				return err
			}
		}
		other := neverMet(projectA, "architect", unitC, unitD, 5)
		other.Kind = string(flow.OriginQuestion)
		_, err := r.store.AddQueueItem(ctx, tx, other)
		return err
	})
	settled := at(7)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		items, err := r.store.QueueItems(ctx, tx, store.QueueFilter{Projects: []ids.ProjectID{projectA}, Boxes: []string{"architect"}})
		if err != nil {
			return err
		}
		for _, it := range items {
			if it.Units[0] == unitB && it.Kind == string(flow.OriginNeverMet) {
				it.SettledAt, it.Settled = &settled, "concluded"
				if err := r.store.PutQueueItem(ctx, tx, it); err != nil {
					return err
				}
			}
		}
		return nil
	})
	running := action("start-1", core.ActionStartEngineer, projectA, store.Object{Kind: string(flow.ObjectUnit), ID: string(unitB)}, 1)
	worktree := action("prep-1", core.ActionPrepareWorktree, projectA, store.Object{Kind: string(flow.ObjectUnit), ID: string(unitD)}, 2)
	done := action("start-2", core.ActionStartEngineer, projectA, store.Object{Kind: string(flow.ObjectUnit), ID: string(unitE)}, 3)
	done.FinishedAt = &settled
	r.addActions(running, worktree, done)
	r.agent.RunsFunc = func(_ context.Context, _ *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
		if !q.Running || len(q.Kinds) != 1 || q.Kinds[0] != port.SessionKindEngineer {
			t.Errorf("Runs asked %+v, want the running engineer runs", q)
		}
		return []port.RunInfo{
			engineerRun(projectA, unitA), engineerRun(projectA, unitA), engineerRun(projectA, unitB),
			engineerRun(projectB, unitC),
		}, nil
	}

	got, err := r.q.Projects(r.ctx, nil, "")
	if err != nil || len(got) != 2 {
		t.Fatalf("Projects = %+v, %v, want the two registered projects", got, err)
	}
	for _, v := range got {
		if invalid := v.Validate(); invalid != nil {
			t.Errorf("view of %s: %v", v.Project, invalid)
		}
	}
	a, b := got[0], got[1]
	if a.Project != projectA || b.Project != projectB {
		t.Fatalf("projects = %s, %s, want %s, %s", a.Project, b.Project, projectA, projectB)
	}
	if a.Policy.Engineers != 4 || b.Policy.Engineers != 2 {
		t.Errorf("engineers in policies = %d, %d, want 4, 2", a.Policy.Engineers, b.Policy.Engineers)
	}
	if len(a.Pauses) != 2 || a.Pauses[0].End == nil || !a.Pauses[0].End.Equal(at(2)) || !a.Pauses[1].Start.Equal(at(3)) || a.Pauses[1].End != nil {
		t.Errorf("pauses of A = %+v, want one ended then one open", a.Pauses)
	}
	if len(a.DispatchStops) != 2 || a.DispatchStops[0].Reason != flow.DispatchStopLoginExpired || a.DispatchStops[0].End == nil ||
		a.DispatchStops[1].Reason != flow.DispatchStopUsageLimit || a.DispatchStops[1].End != nil ||
		a.DispatchStops[1].RetryAt == nil || !a.DispatchStops[1].RetryAt.Equal(at(9)) {
		t.Errorf("dispatch stops of A = %+v, want the ended one and the open one with its retry time", a.DispatchStops)
	}
	if len(b.Pauses) != 0 || len(b.DispatchStops) != 0 {
		t.Errorf("B has pauses %+v and stops %+v, want none", b.Pauses, b.DispatchStops)
	}
	if a.RunningEngineers != 3 || b.RunningEngineers != 1 {
		t.Errorf("running engineers = %d, %d, want 3 (units A, B, D) and 1", a.RunningEngineers, b.RunningEngineers)
	}
	wantRef := flow.DependencyRef{
		Kind: flow.DependencyKindDependency, Project: projectA, Waiting: unitA, Counterpart: unitB, Until: "landed", Blocks: "start",
	}
	if len(a.Unmeetable) != 1 || a.Unmeetable[0].Ref != wantRef || !a.Unmeetable[0].Since.Equal(at(1)) {
		t.Errorf("unmeetable of A = %+v, want only %+v queued at %v", a.Unmeetable, wantRef, at(1))
	}
	if len(b.Unmeetable) != 1 || b.Unmeetable[0].Ref.Waiting != unitD {
		t.Errorf("unmeetable of B = %+v, want the one of unit D", b.Unmeetable)
	}

	one, err := r.q.Projects(r.ctx, nil, projectB)
	if err != nil || len(one) != 1 || one[0].Project != projectB {
		t.Errorf("Projects of B = %+v, %v", one, err)
	}
	if none, err := r.q.Projects(r.ctx, nil, projectC); err != nil || len(none) != 0 {
		t.Errorf("Projects of an unregistered project = %+v, %v, want none", none, err)
	}
	if _, err := r.q.Projects(r.ctx, nil, "not-an-id"); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("Projects of a malformed project: %v, want flow.ErrInvalidRequest", err)
	}
}

// TestProjectsFailure checks that a failing store or agent fails the whole
// query with the class only.
func TestProjectsFailure(t *testing.T) {
	r := open(t)
	r.putPolicy(projectA, storedPolicy(4))
	const marker = "driver: secret-host-marker unreachable"
	boom := errors.New(marker)
	r.agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return nil, nil }
	for _, method := range []string{"Policies", "Pauses", "DispatchStops", "QueueItems", "Actions"} {
		failing := storefake.NewFailing(r.store)
		failing.Fail(method, boom, 0)
		c := r.config()
		c.Store = failing
		q, err := queries.New(c)
		if err != nil {
			t.Fatalf("queries.New: %v", err)
		}
		if _, err := q.Projects(r.ctx, nil, ""); !errors.Is(err, boom) || containsText(err, marker) {
			t.Errorf("Projects with %s failing: %v, want the cause wrapped and its text not in the message", method, err)
		}
	}
	r.agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return nil, boom }
	if _, err := r.q.Projects(r.ctx, nil, ""); !errors.Is(err, boom) || containsText(err, marker) {
		t.Errorf("Projects with the agent failing: %v, want the cause wrapped and its text not in the message", err)
	}
}

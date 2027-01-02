package unitwork_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/unitwork"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	otherTask ids.ItemID  = "0190a0b2-0000-7000-8000-000000000b02"
	tipA      port.Commit = "a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0"
	tipB      port.Commit = "b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0"
	tipC      port.Commit = "c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0"
)

// dependOn adds a start-limiting dependency of the unit on the counterpart,
// waiting for until and with value, after the edits.
func dependOn(counterpart ids.ItemID, until port.Until, value port.ConstraintValue, edits ...func(*port.DependencyValue)) coretest.UnitEdit {
	return func(u *core.UnitView) {
		dv := port.DependencyValue{
			Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: u.Ledger.ID, Counterpart: counterpart,
				Until: until, Blocks: port.BlocksStart,
			},
			Value: value, CounterpartKind: port.ItemKindUnit, CounterpartProject: u.Ledger.Project,
		}
		for _, edit := range edits {
			edit(&dv)
		}
		u.Ledger.Dependencies = append(u.Ledger.Dependencies, dv)
	}
}

// submitted gives the unit a valid submission of the commits, registered at
// the offset from now.
func submitted(id ids.SubmissionID, tip port.Commit, registered time.Duration) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.ValidSubmission = id
		u.Ledger.Submissions = append(u.Ledger.Submissions, port.Submission{
			ID: id, Commits: &port.CommitRange{Base: "base", Tip: tip}, RegisteredAt: now.Add(registered),
		})
	}
}

func approvedAt(d time.Duration) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.ValidApproval = &port.Approval{ID: "approval-" + ids.ApprovalID(u.Ledger.ID), Submission: u.Ledger.ValidSubmission, At: now.Add(d)}
	}
}

func startedFrom(c port.Commit) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Flow.Worktree = &core.WorktreeRecord{Needed: true, Ready: true, StartCommit: c}
	}
}

func landed(u *core.UnitView) { u.Ledger.Status = port.StatusLanded }

func branchTask(id ids.ItemID, branch string) coretest.Option {
	return coretest.WithTask(id, flow.TaskAwaitingUnits, func(t *core.TaskView) { t.Ledger.TargetBranch = branch })
}

// counterpart adds a started unit of the main branch's task.
func counterpart(id ids.ItemID, edits ...coretest.UnitEdit) coretest.Option {
	return coretest.WithUnit(id, flow.UnitImplementing, append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)...)
}

func branchSnap(opts ...coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(project, now, append([]coretest.Option{
		branchTask(task, "main"), branchTask(otherTask, "release"), places(8),
	}, opts...)...)
}

func TestBranchStart(t *testing.T) {
	met, notMet := port.ConstraintValueMet, port.ConstraintValueNotMet
	tests := []struct {
		name string
		opts []coretest.Option
		want core.BranchStart
	}{
		{"no dependency", []coretest.Option{waiting(unitD)}, core.BranchStart{}},
		{"a same-branch counterpart with a submission", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilSubmitted, met)),
		}, core.BranchStart{Commit: tipA, Source: unitA, Included: []ids.ItemID{unitA}}},
		{"a landed counterpart", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour), landed),
			waiting(unitD, dependOn(unitA, port.UntilLanded, met)),
		}, core.BranchStart{Included: []ids.ItemID{unitA}}},
		{"a counterpart of another project", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour), coretest.OfProject(foreign)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met, func(d *port.DependencyValue) { d.CounterpartProject = foreign })),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"a counterpart of another branch", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour), coretest.OfTask(otherTask)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"a counterpart without commits", []coretest.Option{
			counterpart(unitA, func(u *core.UnitView) {
				u.Ledger.ValidSubmission = "sub-a"
				u.Ledger.Submissions = []port.Submission{{ID: "sub-a"}}
			}),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"a counterpart whose submission was deleted", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour), func(u *core.UnitView) { u.Ledger.Submissions[0].Deleted = true }),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"a dependency that waits for the start only", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilStarted, met)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"a dependency that does not limit the start", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met, func(d *port.DependencyValue) { d.Dependency.Blocks = port.BlocksBoard })),
		}, core.BranchStart{}},
		{"an unmet dependency on a counterpart of another branch", []coretest.Option{
			counterpart(unitA, coretest.OfTask(otherTask)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, notMet)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := unitwork.BranchStart(branchSnap(tt.opts...), unitD)
			if !ok {
				t.Fatal("BranchStart = false, want a start")
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("BranchStart = %+v, want %+v", got, tt.want)
			}
		})
	}
	t.Run("unknown unit", func(t *testing.T) {
		if _, ok := unitwork.BranchStart(branchSnap(), unitD); ok {
			t.Error("BranchStart of a unit the snapshot lacks is true")
		}
	})
}

func TestBranchStartContainment(t *testing.T) {
	met := port.ConstraintValueMet
	both := func(edits ...coretest.UnitEdit) []coretest.Option {
		return []coretest.Option{
			counterpart(unitA, append([]coretest.UnitEdit{submitted("sub-a", tipA, -3*time.Hour)}, edits...)...),
			counterpart(unitB, submitted("sub-b", tipB, -2*time.Hour), startedFrom(tipA)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met), dependOn(unitB, port.UntilApproved, met)),
		}
	}
	t.Run("the later one contains the earlier", func(t *testing.T) {
		got, _ := unitwork.BranchStart(branchSnap(both()...), unitD)
		want := core.BranchStart{Commit: tipB, Source: unitB, Included: []ids.ItemID{unitA, unitB}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("BranchStart = %+v, want %+v", got, want)
		}
	})
	t.Run("the containing one wins over a later approval", func(t *testing.T) {
		got, _ := unitwork.BranchStart(branchSnap(both(approvedAt(-time.Minute))...), unitD)
		if got.Source != unitB {
			t.Errorf("Source = %s, want %s", got.Source, unitB)
		}
	})
	t.Run("containment passes through a chain", func(t *testing.T) {
		opts := []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -3*time.Hour)),
			counterpart(unitB, submitted("sub-b", tipB, -2*time.Hour), startedFrom(tipA)),
			counterpart(unitC, submitted("sub-c", tipC, -time.Hour), startedFrom(tipB)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met), dependOn(unitC, port.UntilApproved, met)),
		}
		got, _ := unitwork.BranchStart(branchSnap(opts...), unitD)
		want := core.BranchStart{Commit: tipC, Source: unitC, Included: []ids.ItemID{unitA, unitC}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("BranchStart = %+v, want %+v", got, want)
		}
	})
	t.Run("a counterpart the chain skips is not included", func(t *testing.T) {
		opts := []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -3*time.Hour), approvedAt(-time.Hour)),
			counterpart(unitB, submitted("sub-b", tipB, -2*time.Hour), startedFrom(tipA)),
			counterpart(unitC, submitted("sub-c", tipC, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met), dependOn(unitB, port.UntilApproved, met), dependOn(unitC, port.UntilApproved, met)),
		}
		got, _ := unitwork.BranchStart(branchSnap(opts...), unitD)
		// No one contains all three: the latest approved one is taken.
		want := core.BranchStart{Commit: tipA, Source: unitA, Included: []ids.ItemID{unitA}, NotIncluded: []ids.ItemID{unitB, unitC}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("BranchStart = %+v, want %+v", got, want)
		}
	})
	t.Run("no one contains the other, the latest approved is taken", func(t *testing.T) {
		opts := []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -3*time.Hour), approvedAt(-2*time.Hour)),
			counterpart(unitB, submitted("sub-b", tipB, -2*time.Hour), approvedAt(-time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met), dependOn(unitB, port.UntilApproved, met)),
		}
		got, _ := unitwork.BranchStart(branchSnap(opts...), unitD)
		want := core.BranchStart{Commit: tipB, Source: unitB, Included: []ids.ItemID{unitB}, NotIncluded: []ids.ItemID{unitA}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("BranchStart = %+v, want %+v", got, want)
		}
	})
	t.Run("none approved, the latest submitted is taken", func(t *testing.T) {
		opts := []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			counterpart(unitB, submitted("sub-b", tipB, -2*time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilSubmitted, met), dependOn(unitB, port.UntilSubmitted, met)),
		}
		got, _ := unitwork.BranchStart(branchSnap(opts...), unitD)
		if got.Source != unitA || got.Commit != tipA {
			t.Errorf("BranchStart = %+v, want the submission of %s", got, unitA)
		}
	})
	t.Run("an approved one wins over a later submission", func(t *testing.T) {
		opts := []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -3*time.Hour), approvedAt(-time.Hour)),
			counterpart(unitB, submitted("sub-b", tipB, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met), dependOn(unitB, port.UntilSubmitted, met)),
		}
		got, _ := unitwork.BranchStart(branchSnap(opts...), unitD)
		if got.Source != unitA {
			t.Errorf("Source = %s, want %s", got.Source, unitA)
		}
	})
	t.Run("a landed counterpart is included when the start is the target branch", func(t *testing.T) {
		opts := []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour), landed),
			counterpart(unitB, func(u *core.UnitView) {}),
			waiting(unitD, dependOn(unitA, port.UntilLanded, met), dependOn(unitB, port.UntilCompleted, met)),
		}
		got, _ := unitwork.BranchStart(branchSnap(opts...), unitD)
		want := core.BranchStart{Included: []ids.ItemID{unitA}, NotIncluded: []ids.ItemID{unitB}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("BranchStart = %+v, want %+v", got, want)
		}
	})
}

func TestBranchStartKeptWhileUnmet(t *testing.T) {
	met, notMet := port.ConstraintValueMet, port.ConstraintValueNotMet
	tests := []struct {
		name string
		opts []coretest.Option
		// want is the start on the target branch returned with false.
		want core.BranchStart
	}{
		{"the only dependency is unmet", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, notMet)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"one of two is unmet", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			counterpart(unitB, submitted("sub-b", tipB, -time.Hour)),
			waiting(unitD, dependOn(unitA, port.UntilApproved, met), dependOn(unitB, port.UntilApproved, notMet)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA, unitB}}},
		{"never met", []coretest.Option{
			counterpart(unitA),
			waiting(unitD, dependOn(unitA, port.UntilApproved, port.ConstraintValueNeverMet)),
		}, core.BranchStart{NotIncluded: []ids.ItemID{unitA}}},
		{"unmet beside a landed one", []coretest.Option{
			counterpart(unitA, submitted("sub-a", tipA, -time.Hour)),
			counterpart(unitB, landed),
			waiting(unitD, dependOn(unitA, port.UntilApproved, notMet), dependOn(unitB, port.UntilApproved, met)),
		}, core.BranchStart{Included: []ids.ItemID{unitB}, NotIncluded: []ids.ItemID{unitA}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := unitwork.BranchStart(branchSnap(tt.opts...), unitD)
			if ok || !reflect.DeepEqual(got, tt.want) {
				t.Errorf("BranchStart = %+v, %v; want %+v, false while a dependency is unmet", got, ok, tt.want)
			}
		})
	}
}

func TestRetakeStart(t *testing.T) {
	met := port.ConstraintValueMet
	dep := []coretest.Option{counterpart(unitA, submitted("sub-a", tipA, -time.Hour))}
	implementing := func(edits ...coretest.UnitEdit) coretest.Option {
		return coretest.WithUnit(unitD, flow.UnitImplementing, append([]coretest.UnitEdit{coretest.OfTask(task), dependOn(unitA, port.UntilApproved, met)}, edits...)...)
	}
	item := func(k flow.EngineerItemKind) coretest.UnitEdit {
		return func(u *core.UnitView) {
			u.Flow.ForEngineer = append(u.Flow.ForEngineer, core.EngineerItem{Kind: k, Since: now})
		}
	}
	want := core.EngineerItemWrite{Unit: unitD, Item: core.EngineerItem{Kind: flow.EngineerItemMoveToNewStart, Since: now}}
	tests := []struct {
		name string
		opts []coretest.Option
		ok   bool
	}{
		{"an implementing unit", []coretest.Option{implementing()}, true},
		{"another item is waiting", []coretest.Option{implementing(item(flow.EngineerItemWorkUnfinished))}, true},
		{"the item is already there", []coretest.Option{implementing(item(flow.EngineerItemMoveToNewStart))}, false},
		{"a unit in review", []coretest.Option{coretest.WithUnit(unitD, flow.UnitInReview, coretest.OfTask(task), dependOn(unitA, port.UntilApproved, met))}, false},
		{"a unit awaiting its start", []coretest.Option{waiting(unitD, dependOn(unitA, port.UntilApproved, met))}, false},
		{"a dependency that is not met", []coretest.Option{implementing(func(u *core.UnitView) { u.Ledger.Dependencies[0].Value = port.ConstraintValueNotMet })}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := unitwork.RetakeStart(branchSnap(append(dep[:1:1], tt.opts...)...), unitD)
			if ok != tt.ok {
				t.Fatalf("RetakeStart ok = %v, want %v", ok, tt.ok)
			}
			if ok && !reflect.DeepEqual(got, want) {
				t.Errorf("RetakeStart = %+v, want %+v", got, want)
			}
		})
	}
}

package review_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	evidence = &port.Artifact{Path: "art/evidence.md", Digest: "sha256:e"}
	report   = &port.Artifact{Path: "art/report.md", Digest: "sha256:r"}
	export   = &port.Artifact{Path: "art/export.patch", Digest: "sha256:x"}
)

// withVersions gives the unit plan versions 1 and 2 (current) with copies.
func withVersions(u *core.UnitView) {
	u.Ledger.Current = 2
	u.Ledger.Versions = []port.PlanVersion{
		{Version: 1, CopyPath: ".plans/u/v1.md", Digest: "sha256:p1", State: port.PlanVersionStateInvalidated},
		{Version: 2, CopyPath: ".plans/u/v2.md", Digest: "sha256:p2", State: port.PlanVersionStateCurrent},
	}
}

func withArtifacts(u *core.UnitView) {
	s := &u.Ledger.Submissions[0]
	s.Evidence, s.Export = evidence, export
}

func withInterfaces(v *core.TaskView) {
	v.Ledger.Current = 3
	v.Ledger.Versions = []port.PlanVersion{
		{Version: 2, CopyPath: ".plans/t/i2.md", Digest: "sha256:i2"},
		{Version: 3, CopyPath: ".plans/t/i3.md", Digest: "sha256:i3", State: port.PlanVersionStateCurrent},
	}
}

func briefSnapshot(edits ...coretest.UnitEdit) *core.Snapshot {
	s := inReview(3, append([]coretest.UnitEdit{withVersions, withArtifacts}, edits...)...)
	withInterfaces(s.Tasks[task])
	return s
}

func decisionsOf(items ...ids.ItemID) []port.DecisionValue {
	var out []port.DecisionValue
	for i, it := range items {
		out = append(out, port.DecisionValue{ID: ids.DecisionID(string(rune('a' + i))), Item: it, Choice: string(rune('a' + i))})
	}
	return out
}

func TestBriefReview(t *testing.T) {
	s := briefSnapshot()
	ds := decisionsOf(unit, task, unit)
	got, err := review.Brief(s, unit, review.StartPayload{PlanVersion: 1}, ds)
	if err != nil {
		t.Fatalf("Brief: %v", err)
	}
	want := review.Materials{
		Unit: unit, Submission: coretest.Submission, PlanVersion: 1,
		Plan:       port.Artifact{Path: ".plans/u/v1.md", Digest: "sha256:p1"},
		Interfaces: &port.Artifact{Path: ".plans/t/i3.md", Digest: "sha256:i3"},
		Evidence:   evidence, Export: export,
		Decisions: []port.DecisionValue{ds[0], ds[2]},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Brief = %+v, want %+v", got, want)
	}
}

func TestBriefReviewWithoutCommits(t *testing.T) {
	s := briefSnapshot(func(u *core.UnitView) {
		sub := &u.Ledger.Submissions[0]
		sub.Commits = nil
		sub.Report, sub.Export = report, export
	})
	got, err := review.Brief(s, unit, review.StartPayload{PlanVersion: 1}, nil)
	if err != nil {
		t.Fatalf("Brief: %v", err)
	}
	if got.ReReview || got.Submission != coretest.Submission || got.PlanVersion != 1 {
		t.Fatalf("Brief = %+v", got)
	}
	if got.Report != report || got.Export != export || got.Evidence != evidence {
		t.Fatalf("materials = report %v export %v evidence %v", got.Report, got.Export, got.Evidence)
	}
	if len(got.Decisions) != 0 {
		t.Fatalf("Decisions = %v, want none", got.Decisions)
	}
}

func TestBriefReReview(t *testing.T) {
	s := briefSnapshot(func(u *core.UnitView) {
		u.Ledger.ValidApproval = &port.Approval{Submission: other}
		u.Ledger.ValidSubmission = other
		u.Ledger.Submissions = append(u.Ledger.Submissions, port.Submission{
			ID: other, PlanVersion: 1, Commits: &port.CommitRange{Base: "a", Tip: "c"}, Evidence: evidence, Export: export,
		})
	})
	got, err := review.Brief(s, unit, review.StartPayload{ReReview: true, PlanVersion: 2}, decisionsOf(unit))
	if err != nil {
		t.Fatalf("Brief: %v", err)
	}
	if !got.ReReview || got.Submission != other || got.PlanVersion != 2 {
		t.Fatalf("Brief = %+v", got)
	}
	if got.Plan != (port.Artifact{Path: ".plans/u/v2.md", Digest: "sha256:p2"}) || got.Export != export || len(got.Decisions) != 1 {
		t.Fatalf("Brief = %+v", got)
	}

	got, err = review.Brief(s, unit, review.StartPayload{ReReview: true}, nil)
	if err != nil || got.PlanVersion != 2 {
		t.Fatalf("Brief without a version = %+v, %v; want the current version 2", got, err)
	}
}

func TestBriefErrors(t *testing.T) {
	noSubmission := func(u *core.UnitView) { u.Ledger.ValidSubmission = "" }
	tests := []struct {
		name string
		s    *core.Snapshot
		unit ids.ItemID
		p    review.StartPayload
		want error
	}{
		{"unknown unit", briefSnapshot(), "0190a0b2-0000-7000-8000-000000000eff", review.StartPayload{PlanVersion: 1}, core.ErrUnknownItem},
		{"review without valid submission", briefSnapshot(noSubmission), unit, review.StartPayload{PlanVersion: 1}, core.ErrInvalid},
		{"re-review without valid approval", briefSnapshot(), unit, review.StartPayload{ReReview: true, PlanVersion: 2}, core.ErrInvalid},
		{"plan version the unit lacks", briefSnapshot(), unit, review.StartPayload{PlanVersion: 9}, core.ErrInvalid},
		{"valid submission not among submissions", briefSnapshot(func(u *core.UnitView) { u.Ledger.ValidSubmission = other }), unit, review.StartPayload{PlanVersion: 1}, core.ErrInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := review.Brief(tt.s, tt.unit, tt.p, nil)
			if !errors.Is(err, tt.want) {
				t.Fatalf("Brief error = %v, want %v", err, tt.want)
			}
		})
	}
}

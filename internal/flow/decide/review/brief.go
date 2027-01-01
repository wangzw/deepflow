package review

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Materials is what a review or re-review session is given (design-flow
// "单元从开工到批准", "不改代码的单元"): paths and digests, never contents.
// Interfaces is nil when the task has no interface list. Evidence, Report and
// Export are those the submission registered.
type Materials struct {
	Unit        ids.ItemID
	Submission  ids.SubmissionID
	ReReview    bool
	PlanVersion int
	Plan        port.Artifact
	Interfaces  *port.Artifact
	Evidence    *port.Artifact
	Report      *port.Artifact
	Export      *port.Artifact
	Decisions   []port.DecisionValue
}

// Brief returns the materials of the review p describes. A review judges the
// unit's valid submission against the plan version p names, the
// submission's own when p names none; a re-review judges the valid approval's
// submission against p's version, the current one when p names none.
// decisions are those read from the ledger; the ones about other items are
// left out. Errors wrap core.ErrUnknownItem or core.ErrInvalid.
func Brief(s *core.Snapshot, unit ids.ItemID, p StartPayload, decisions []port.DecisionValue) (Materials, error) {
	u := s.Units[unit]
	if u == nil {
		return Materials{}, fmt.Errorf("%w: unit %s", core.ErrUnknownItem, unit)
	}
	id, version := u.Ledger.ValidSubmission, p.PlanVersion
	if p.ReReview {
		if u.Ledger.ValidApproval == nil {
			return Materials{}, fmt.Errorf("%w: unit %s has no valid approval to review again", core.ErrInvalid, unit)
		}
		id = u.Ledger.ValidApproval.Submission
		if version == 0 {
			version = u.Ledger.Current
		}
	}
	var sub *port.Submission
	for i := range u.Ledger.Submissions {
		if id != "" && u.Ledger.Submissions[i].ID == id {
			sub = &u.Ledger.Submissions[i]
		}
	}
	if sub == nil {
		return Materials{}, fmt.Errorf("%w: unit %s has no submission to review", core.ErrInvalid, unit)
	}
	if version == 0 {
		version = sub.PlanVersion
	}
	plan, ok := copyOf(u.Ledger.Versions, version)
	if !ok {
		return Materials{}, fmt.Errorf("%w: unit %s has no plan version %d", core.ErrInvalid, unit, version)
	}
	m := Materials{
		Unit: unit, Submission: id, ReReview: p.ReReview, PlanVersion: version, Plan: plan,
		Evidence: sub.Evidence, Report: sub.Report, Export: sub.Export,
	}
	if t := s.Tasks[u.Ledger.Task]; t != nil && t.Ledger.Current != 0 {
		if a, ok := copyOf(t.Ledger.Versions, t.Ledger.Current); ok {
			m.Interfaces = &a
		}
	}
	for _, d := range decisions {
		if d.Item == unit {
			m.Decisions = append(m.Decisions, d)
		}
	}
	return m, nil
}

func copyOf(versions []port.PlanVersion, version int) (port.Artifact, bool) {
	for _, v := range versions {
		if v.Version == version {
			return port.Artifact{Path: v.CopyPath, Digest: v.Digest}, true
		}
	}
	return port.Artifact{}, false
}

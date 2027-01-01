package core

import (
	"strconv"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Prepared is what the engine made of an input before the line's transaction
// and inside it, before registration: the copies of the files a result
// mentions and the answers to the constraint checks its rules proposed
// (design-flow "计划的生效"). It is transient and never stored.
type Prepared struct {
	Copies []PlanCopy
	Checks []ConstraintCheck
}

// PlanCopy is the copy made of one file a result mentions.
type PlanCopy struct {
	// Path is the file's path as the result gave it.
	Path string
	// Found says the file existed; an unfound file has no copy.
	Found bool
	// Digest is the lowercase hex SHA-256 of the content, set exactly when
	// Found.
	Digest string
	// CopyPath is the copy's path relative to the project root, set exactly
	// when Found.
	CopyPath string
}

// ConstraintCheck is the answer to one constraint proposal.
type ConstraintCheck struct {
	// Key names the proposal, unique among the checks of one input.
	Key string
	// Cycle says the proposed dependencies make a cycle; CycleItems and
	// CycleRefs are its members, the existing items and the proposed ones.
	Cycle      bool
	CycleItems []ids.ItemID
	CycleRefs  []string
	// Missing are the counterparts the ledger does not have.
	Missing []ids.ItemID
	// Depths are the longest dependency chains by item reference.
	Depths map[string]int
}

// Validate returns ErrInvalid when a copy has no path, is found without a
// digest or a copy path, is not found with one, or repeats the path of an
// earlier copy, and when a check has no key or repeats one. A nil p is
// valid.
func (p *Prepared) Validate() error {
	if p == nil {
		return nil
	}
	paths := make(map[string]struct{}, len(p.Copies))
	for i, c := range p.Copies {
		switch {
		case c.Path == "":
			return invalid("prepared copy %d has no path", i)
		case c.Found != (c.Digest != "") || c.Found != (c.CopyPath != ""):
			return invalid("prepared copy %q: found %v with digest %q and copy path %q", c.Path, c.Found, c.Digest, c.CopyPath)
		}
		if _, dup := paths[c.Path]; dup {
			return invalid("prepared copy %q is repeated", c.Path)
		}
		paths[c.Path] = struct{}{}
	}
	keys := make(map[string]struct{}, len(p.Checks))
	for i, c := range p.Checks {
		if c.Key == "" {
			return invalid("prepared check %d has no key", i)
		}
		if _, dup := keys[c.Key]; dup {
			return invalid("prepared check %q is repeated", c.Key)
		}
		keys[c.Key] = struct{}{}
	}
	return nil
}

// Copy returns the copy made of path, and false when none was made or p is
// nil.
func (p *Prepared) Copy(path string) (PlanCopy, bool) {
	if p != nil {
		for _, c := range p.Copies {
			if c.Path == path {
				return c, true
			}
		}
	}
	return PlanCopy{}, false
}

// Check returns the answer to the proposal named key, and false when there
// is none or p is nil.
func (p *Prepared) Check(key string) (ConstraintCheck, bool) {
	if p != nil {
		for _, c := range p.Checks {
			if c.Key == key {
				return c, true
			}
		}
	}
	return ConstraintCheck{}, false
}

// The keys of the constraint proposals.
const (
	CheckResult  = "result"
	CheckControl = "control"
)

// CheckBatch is the key of the proposal about batch no.
func CheckBatch(no int64) string { return "batch/" + strconv.FormatInt(no, 10) }

// ConstraintProposal is the constraint a rule wants checked before it
// registers.
type ConstraintProposal struct {
	Key          string
	Cycle        port.CycleProposal
	Counterparts []ids.ItemID
	Depths       []port.ItemRef
}

// ProposalFunc returns the next proposal for in on s given the checks done so
// far, and false when there is none.
type ProposalFunc func(s *Snapshot, in Input, done []ConstraintCheck) (ConstraintProposal, bool)

// ProjectNextRule is the next step of the project's dispatcher queue on s.
type ProjectNextRule func(s *Snapshot, allowed func(k ActionKind) bool) (Next, bool)

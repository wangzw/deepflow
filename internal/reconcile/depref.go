package reconcile

import (
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DependencyKind says whether a DependencyRef names a dependency or a wait.
// The zero value is DependencyKindUnknown, which nothing produces.
type DependencyKind int

// The kinds of DependencyRef.
const (
	DependencyKindUnknown DependencyKind = iota
	// DependencyKindDependency is a dependency, written with both steps.
	DependencyKindDependency
	// DependencyKindWait is a wait, whose steps are fixed and not written.
	DependencyKindWait
)

var dependencyKindNames = [...]string{
	DependencyKindUnknown:    "unknown",
	DependencyKindDependency: "dependency",
	DependencyKindWait:       "wait",
}

// String returns the stable text of the kind.
func (k DependencyKind) String() string { return enumName(dependencyKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k DependencyKind) Valid() bool {
	return k > DependencyKindUnknown && int(k) < len(dependencyKindNames)
}

// DependencyRef names one dependency or wait of the ledger by its parts. The
// ledger keeps one dependency per waiting item, counterpart and pair of
// steps, so the parts identify it without an identifier of its own.
type DependencyRef struct {
	Kind DependencyKind
	// Project is the project of the waiting item; it is not written.
	Project ids.ProjectID
	// Waiting is the item that waits and Counterpart the item it waits for.
	Waiting, Counterpart ids.ItemID
	// Until is the ledger's event identifier of the counterpart's step waited
	// for, such as landed, and Blocks the ledger's value of the waiting
	// item's step held back: plan, start or board. Both are empty for a wait.
	Until, Blocks string
}

// String writes the ref as the argument of its never-met cause key:
// dependency:<waiting>:<counterpart>:<until>:<blocks> for a dependency and
// wait:<waiting>:<counterpart> for a wait. A ref of no valid kind is written
// the dependency way after its kind's text. Validate tells whether the
// writing identifies one dependency or wait.
func (r DependencyRef) String() string {
	parts := []string{r.Kind.String(), string(r.Waiting), string(r.Counterpart)}
	if r.Kind != DependencyKindWait {
		parts = append(parts, r.Until, r.Blocks)
	}
	return strings.Join(parts, ":")
}

// Validate returns nil when the ref has a valid kind, both items, both steps
// for a dependency and none for a wait, and no part with a colon, blank or
// control character. The error matches ErrInvalidCauseKey.
func (r DependencyRef) Validate() error {
	if !r.Kind.Valid() {
		return invalidKey("dependency kind %d is unknown", int(r.Kind))
	}
	if r.Waiting == "" || r.Counterpart == "" {
		return invalidKey("%s needs both items: waiting %q, counterpart %q", r.Kind, r.Waiting, r.Counterpart)
	}
	switch {
	case r.Kind == DependencyKindDependency && (r.Until == "" || r.Blocks == ""):
		return invalidKey("dependency needs both steps: until %q, blocks %q", r.Until, r.Blocks)
	case r.Kind == DependencyKindWait && (r.Until != "" || r.Blocks != ""):
		return invalidKey("wait takes no step: until %q, blocks %q", r.Until, r.Blocks)
	}
	for _, part := range []string{string(r.Waiting), string(r.Counterpart), r.Until, r.Blocks} {
		if strings.ContainsRune(part, ':') || strings.IndexFunc(part, blankOrControl) >= 0 {
			return invalidKey("%s part %q has a colon, blank or control character", r.Kind, part)
		}
	}
	return nil
}

// IsZero reports whether r is the zero DependencyRef, which names nothing.
func (r DependencyRef) IsZero() bool { return r == DependencyRef{} }

// UnmeetableFact is a dependency or wait that cannot be met, which the engine
// put into an architect's queue and whose conclusion it still awaits. It
// comes from flow's current state, which lists only these.
type UnmeetableFact struct {
	Ref DependencyRef
	// Since is when the dependency or wait became unmeetable.
	Since time.Time
	// Unit is the waiting unit, in Ref.Project: Ref.Waiting itself when that
	// is a unit, and the unit it belongs to when it is a work item. The
	// architect's queue entry and the pending item that handle the fact name
	// this unit.
	Unit ids.ItemID
}

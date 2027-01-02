// Package ledgermodel is an abstract ledger for the flow model checker: it
// keeps the ledger's records in memory and derives from them the values of
// units and tasks that flow reads, as the ledger does (design-ledger
// "从事件推导状态"). It is test support and does no I/O.
//
// It applies the writes that flow's rules produce and does not make the
// checks of form that the ledger makes at registration (design-ledger
// "登记时的检查"). The records of its changes differ from the ledger's:
// approved and returned changes lack the submission, constraint changes
// and wait-started changes carry the constraint record, and the constraint
// changes of one write follow registration order where the ledger sorts
// them.
package ledgermodel

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Ledger is an abstract ledger holding the records of any number of
// projects. Use New to create one. It is not safe for concurrent use.
type Ledger struct {
	// Records are replaced, never changed in place: derived values share
	// their slices and pointers.
	items       map[ids.ItemID]item
	events      map[ids.ItemID][]event
	constraints []constraint
	holds       []port.Hold
	// versions keeps each item's plan versions without their State, which
	// is derived.
	versions map[ids.ItemID][]port.PlanVersion
	// submissions keeps each submission without Deleted and Approvals, which
	// are derived.
	submissions map[ids.SubmissionID]port.Submission
	decisions   []decision
	pendings    []port.PendingValue
	// seq is the number of the latest record registered; it orders records
	// across items, which the time cannot do for records registered at the
	// same instant.
	seq int64
	// changes is the number of the latest change appended.
	changes int64
}

// New returns an empty ledger.
func New() *Ledger {
	return &Ledger{
		items:       map[ids.ItemID]item{},
		events:      map[ids.ItemID][]event{},
		versions:    map[ids.ItemID][]port.PlanVersion{},
		submissions: map[ids.SubmissionID]port.Submission{},
	}
}

// next returns the number of the next record registered.
func (l *Ledger) next() int64 {
	l.seq++
	return l.seq
}

// uuid returns the identifier of kind tag numbered n in canonical UUID text:
// the tag names the kind in the second group and n fills the last, so the same
// records always get the same identifiers.
func uuid(tag byte, n int64) string {
	return fmt.Sprintf("0190a0b2-%04x-7000-8000-%012x", tag, n)
}

// item is the record of an item. The task fields are empty for the other
// kinds, the unit fields likewise.
type item struct {
	ID      ids.ItemID
	Kind    port.ItemKind
	Project ids.ProjectID
	Parent  ids.ItemID
	Title   string
	// Number is a work item's number in its unit's plan.
	Number string

	Origin                                        port.Origin
	Scope, DoneCriteria, TargetBranch, Interfaces string

	Priority           port.Priority
	Urgent, Theme, Fix bool
	IntroducedBy       *port.IntroducedBy
}

// event is one event of an item, numbered Seq among all records. Payload is
// nil for created, plan-registered and submitted events; the latter two carry
// Version and Submission instead. Approval is set for approved events.
type event struct {
	ID         ids.EventID
	Seq        int64
	At         time.Time
	Kind       port.EventKind
	Payload    port.EventPayload
	Version    int
	Submission ids.SubmissionID
	Approval   ids.ApprovalID
	Deleted    bool
	// Reason and Cause are the correctable fields of the event.
	Reason string
	Cause  port.Cause
}

// constraint is a dependency or a wait. RemovedSeq is 0 while it is live;
// otherwise it numbers the removal or cancellation among all records and
// RemovedAt is its time.
type constraint struct {
	Dependency   port.Dependency
	Reason       string
	RegisteredAt time.Time
	RemovedSeq   int64
	RemovedAt    time.Time
}

// decision is a decision; Item is empty for one about its project only.
type decision struct {
	ID             ids.DecisionID
	Project        ids.ProjectID
	Item           ids.ItemID
	Source         port.DecisionSource
	Question       string
	Options        []string
	Choice         string
	Rationale      string
	Undo           string
	Basis          *port.Basis
	RejectedIssues []string
}

// Decisions returns the decisions about items, in the order they were
// recorded, with At zero: the time of a decision is kept only by the change
// that recorded it. A decision about no item is not returned.
func (l *Ledger) Decisions(items []ids.ItemID) []port.DecisionValue {
	out := []port.DecisionValue{}
	for _, d := range l.decisions {
		if d.Item == "" || !slices.Contains(items, d.Item) {
			continue
		}
		v := port.DecisionValue{
			ID: d.ID, Project: d.Project, Item: d.Item, Source: d.Source, Question: d.Question,
			Options: slices.Clone(d.Options), Choice: d.Choice, Rationale: d.Rationale, Undo: d.Undo,
			RejectedIssues: slices.Clone(d.RejectedIssues),
		}
		if d.Basis != nil {
			b := *d.Basis
			v.Basis = &b
		}
		out = append(out, v)
	}
	return out
}

// fork returns a copy of l that can be written without changing l: records
// are replaced, never changed in place, so the copy shares their contents.
func (l *Ledger) fork() *Ledger {
	c := *l
	c.items = maps.Clone(l.items)
	c.events = make(map[ids.ItemID][]event, len(l.events))
	for id, es := range l.events {
		c.events[id] = slices.Clone(es)
	}
	c.constraints = slices.Clone(l.constraints)
	c.holds = slices.Clone(l.holds)
	c.versions = make(map[ids.ItemID][]port.PlanVersion, len(l.versions))
	for id, vs := range l.versions {
		c.versions[id] = slices.Clone(vs)
	}
	c.submissions = maps.Clone(l.submissions)
	c.decisions = slices.Clone(l.decisions)
	c.pendings = slices.Clone(l.pendings)
	return &c
}

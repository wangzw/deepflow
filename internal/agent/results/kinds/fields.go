package kinds

import "github.com/wangzw/deepflow/internal/base/ids"

// Until is the step of the target a dependency waits for, named by the ledger
// event that marks it.
type Until string

// The steps a dependency may wait for.
const (
	UntilStarted   Until = "started"
	UntilSubmitted Until = "submitted"
	UntilApproved  Until = "approved"
	UntilBoarded   Until = "boarded"
	UntilLanded    Until = "landed"
	UntilCompleted Until = "completed"
)

// Values returns the values of Until.
func (Until) Values() []string {
	return []string{"started", "submitted", "approved", "boarded", "landed", "completed"}
}

// Blocks is the step of the dependent item that a dependency holds back.
type Blocks string

// The steps a dependency may hold back.
const (
	BlocksPlan  Blocks = "plan"
	BlocksStart Blocks = "start"
	BlocksBoard Blocks = "board"
)

// Values returns the values of Blocks.
func (Blocks) Values() []string { return []string{"plan", "start", "board"} }

// Priority is the priority of a unit.
type Priority string

// The priorities a unit may have.
const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

// Values returns the values of Priority.
func (Priority) Values() []string { return []string{"high", "normal"} }

// PendingKind tells whether a pending item asks for a decision or reports a
// blocker.
type PendingKind string

// The kinds of pending item.
const (
	PendingKindDecision PendingKind = "decision"
	PendingKindBlocker  PendingKind = "blocker"
)

// Values returns the values of PendingKind.
func (PendingKind) Values() []string { return []string{"decision", "blocker"} }

// PendingStops tells whether a pending item stops one action or the whole item.
type PendingStops string

// What a pending item can stop.
const (
	PendingStopsAction PendingStops = "action"
	PendingStopsItem   PendingStops = "item"
)

// Values returns the values of PendingStops.
func (PendingStops) Values() []string { return []string{"action", "item"} }

// Dependency makes the item that carries it wait for another item. The target
// is either an existing item (On) or a record of the same result (OnRef).
type Dependency struct {
	On     ids.ItemID `json:"on,omitempty"`
	OnRef  Ref        `json:"on_ref,omitempty"`
	Until  Until      `json:"until"`
	Blocks Blocks     `json:"blocks"`
	Reason string     `json:"reason"`
}

// DependencyRemoval names a dependency to remove by its four parts.
type DependencyRemoval struct {
	On     ids.ItemID `json:"on"`
	Until  Until      `json:"until"`
	Blocks Blocks     `json:"blocks"`
	Reason string     `json:"reason"`
}

// WaitCancel cancels the wait of an item on another item.
type WaitCancel struct {
	On     ids.ItemID `json:"on"`
	Reason string     `json:"reason"`
}

// IntroducedBy tells which units introduced a defect: the units, or the reason
// they were not found.
type IntroducedBy struct {
	Units   []ids.ItemID `json:"units,omitempty"`
	Unknown string       `json:"unknown,omitempty"`
}

// Basis is what a decision rests on: a grant recorded by flow (opaque to this
// package) or the user's answer to a pending item.
type Basis struct {
	Grant   string        `json:"grant,omitempty"`
	Pending ids.PendingID `json:"pending,omitempty"`
}

// Decision is a decision made by the session. Without Item and ItemRef it
// belongs to the project only.
type Decision struct {
	Ref            Ref        `json:"ref,omitempty"`
	Item           ids.ItemID `json:"item,omitempty"`
	ItemRef        Ref        `json:"item_ref,omitempty"`
	Question       string     `json:"question"`
	Options        []string   `json:"options"`
	Choice         string     `json:"choice"`
	Rationale      string     `json:"rationale"`
	Revert         string     `json:"revert"`
	Basis          *Basis     `json:"basis,omitempty"`
	RejectedIssues []string   `json:"rejected_issues,omitempty"`
}

// PendingItem is a pending item raised by a session. Without Item it belongs
// to the item the run works on.
type PendingItem struct {
	Item           ids.ItemID   `json:"item,omitempty"`
	Kind           PendingKind  `json:"kind"`
	Stops          PendingStops `json:"stops"`
	Question       string       `json:"question"`
	Background     string       `json:"background"`
	Options        []string     `json:"options"`
	Recommendation string       `json:"recommendation,omitempty"`
}

var (
	_ = declareRules[Dependency](exactlyOne("on", "on_ref"))
	_ = declareRules[IntroducedBy](exactlyOne("units", "unknown"))
	_ = declareRules[Basis](exactlyOne("grant", "pending"))
	_ = declareRules[Decision](atLeastOne("options"), atMostOne("item", "item_ref"))
	_ = declareRules[PendingItem](atLeastOne("options"))
)

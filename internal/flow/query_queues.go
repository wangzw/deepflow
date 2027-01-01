package flow

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// QueueView is what the engine keeps queued for the sessions of a project
// (design-flow "核心数据结构", rows 会话的队列和信箱, 计划的批 and 调度的队列;
// "提问、答复、队列和信箱"). Every entry names its project, a pending delivery
// through its owner, so a view of every project keeps them apart.
type QueueView struct {
	// Architect holds the entries of the architects' queues.
	Architect []QueueEntry
	// Mailbox holds what only an architect needs to know, written at the
	// start of its next resume.
	Mailbox []MailboxEntry
	// Deliveries holds what is to be handed to engineers and judging sessions
	// and has not reached them.
	Deliveries []PendingDelivery
	// Dispatcher holds the entries of the dispatcher queues.
	Dispatcher []DispatcherEntry
	// Batches holds the batches of plan versions.
	Batches []PlanBatch
}

// QueueEntry is one entry of an architect's queue; it leaves the queue when
// the architect concludes it.
type QueueEntry struct {
	Project ids.ProjectID
	// Session is the architect session whose queue holds the entry, and Task
	// that architect's task.
	Session ids.SessionID
	Task    ids.ItemID
	Origin  QueueOrigin
	// Units are the units the entry concerns, empty when it concerns only the
	// architect's task.
	Units []ids.ItemID
	// Since is when the entry was queued.
	Since time.Time
	// Order is the entry's place in the order in which the engine takes the
	// entries of its queue, from 1.
	Order int
	// HeldBack says why the engine does not take the entry yet, nil when it
	// may take it.
	HeldBack *HeldBack
	// Dependency names the dependency or wait of the ledger the entry
	// concerns, for the origins OriginNeverMet, OriginUrgentWaitsRegular and
	// OriginCrossProjectChange, and is nil for every other origin
	// (design-reconcile "不会满足的依赖怎样对上 architect 的队列").
	Dependency *DependencyRef
	// Priority is true when the entry concerns a priority unit.
	Priority bool
}

// HeldBack is why an entry stays in its queue untaken.
type HeldBack struct {
	Kind HeldBackKind
	// Ref identifies what is waited for: for HeldBackQuestion the run of the
	// architect that asked, since the conclusion that waits names no question;
	// for HeldBackPending the pending item; it is empty for HeldBackUserPause.
	Ref string
}

// MailboxEntry is one thing in an architect's mailbox; Session, Task and
// Units are as in QueueEntry, and Since is when the thing was put there.
type MailboxEntry struct {
	Project ids.ProjectID
	Session ids.SessionID
	Task    ids.ItemID
	Kind    MailboxKind
	Units   []ids.ItemID
	Since   time.Time
}

// PendingDelivery is one thing to hand to an engineer or a judging session
// that has not reached it (design-flow "现状的构成", row 要交给 engineer 的事).
type PendingDelivery struct {
	Session ids.SessionID
	// Owner is the object the session works for.
	Owner ObjectRef
	Kind  EngineerItemKind
	// Since is when the thing was recorded.
	Since time.Time
}

// DispatcherKind is the kind of an entry of a project's dispatcher queue.
type DispatcherKind string

// The dispatcher entry kinds: a fault of a target branch waiting for its
// cause to be found, and batches of plan versions waiting for collation.
const (
	DispatcherFaultInvestigation DispatcherKind = "fault-investigation"
	DispatcherCollation          DispatcherKind = "collation"
)

var dispatcherKinds = []DispatcherKind{DispatcherFaultInvestigation, DispatcherCollation}

// Valid reports whether k is one of the constants.
func (k DispatcherKind) Valid() bool { return slices.Contains(dispatcherKinds, k) }

// String returns the text of k.
func (k DispatcherKind) String() string { return string(k) }

// ParseDispatcherKind accepts exactly the texts of the constants; any other
// text is ErrInvalidRequest.
func ParseDispatcherKind(s string) (DispatcherKind, error) {
	return parseEnum("dispatcher kind", dispatcherKinds, s)
}

// DispatcherEntry is one entry of a project's dispatcher queue.
type DispatcherEntry struct {
	Project ids.ProjectID
	Kind    DispatcherKind
	// Branch is the target branch of a fault investigation, empty for a
	// collation.
	Branch string
	// Batches are the identifiers of the batches of a collation, empty for a
	// fault investigation.
	Batches []string
	// Since is when the entry was queued.
	Since time.Time
	// Running is true while the dispatcher session Session works on the
	// entry; Session is empty otherwise.
	Running bool
	Session ids.SessionID
}

// BatchStage is how far a batch of plan versions has got (design-flow
// "计划的生效").
type BatchStage string

// The batch stages: being validated, waiting for or in collation, passed, and
// failed in validation or collation.
const (
	BatchValidating BatchStage = "validating"
	BatchCollating  BatchStage = "collating"
	BatchPassed     BatchStage = "passed"
	BatchFailed     BatchStage = "failed"
)

var batchStages = []BatchStage{BatchValidating, BatchCollating, BatchPassed, BatchFailed}

// Valid reports whether s is one of the constants.
func (s BatchStage) Valid() bool { return slices.Contains(batchStages, s) }

// String returns the text of s.
func (s BatchStage) String() string { return string(s) }

// ParseBatchStage accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseBatchStage(s string) (BatchStage, error) { return parseEnum("batch stage", batchStages, s) }

// PlanBatch is one batch of plan versions that the engine validates and has
// collated together.
type PlanBatch struct {
	Project ids.ProjectID
	// ID identifies the batch.
	ID    string
	Units []BatchUnit
	Stage BatchStage
	// Failed are the units of a failed batch that did not pass.
	Failed []ids.ItemID
	// QueuedSince is when the batch joined the dispatcher queue, zero before
	// it has.
	QueuedSince time.Time
}

// BatchUnit is a unit of a batch and the number of its plan version there.
type BatchUnit struct {
	Unit    ids.ItemID
	Version int
}

package reconcile

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ErrSandboxBackendUnreachable is returned by SandboxSource.List when the
// sandbox backend cannot be reached. It is never a stored state.
var ErrSandboxBackendUnreachable = errors.New("reconcile: sandbox backend unreachable")

// The ports below are how reconcile reads the lower modules. Each speaks in
// reconcile's own fact types and internal/base types only; converting a lower
// module's types is the adapter's job. A method that takes tx runs in the
// caller's transaction and never opens one. When the source fails, a method
// returns its error unchanged and the collector wraps it.

// FlowSource reads the facts of flow.
type FlowSource interface {
	// Facts returns the flow facts, or the source's error unchanged.
	Facts(ctx context.Context, tx *gorm.DB) (FlowFacts, error)
}

// LedgerSource reads the facts of the ledger.
type LedgerSource interface {
	// Facts returns the ledger facts, or the source's error unchanged.
	Facts(ctx context.Context, tx *gorm.DB) (LedgerFacts, error)
	// Unprocessed returns the items whose ledger changes lie after
	// positions, all changes of a project absent from positions included,
	// or the source's error unchanged.
	Unprocessed(ctx context.Context, tx *gorm.DB, positions Positions) ([]Object, error)
}

// AgentSource reads the facts of agent.
type AgentSource interface {
	// Facts returns the sessions that have not ended, the ended sessions
	// whose sandbox is one of sandboxes, and the runs in progress, or the
	// source's error unchanged.
	Facts(ctx context.Context, tx *gorm.DB, sandboxes []ids.SandboxID) (AgentFacts, error)
	// Unprocessed returns the items whose agent changes lie after
	// positions, all changes of a project absent from positions included,
	// or the source's error unchanged.
	Unprocessed(ctx context.Context, tx *gorm.DB, positions Positions) ([]Object, error)
}

// TrainSource reads the facts of the merge train.
type TrainSource interface {
	// Facts returns the train facts, or the source's error unchanged.
	Facts(ctx context.Context, tx *gorm.DB) (TrainFacts, error)
	// Unprocessed returns the items whose train changes lie after
	// positions, all changes of a project absent from positions included,
	// or the source's error unchanged.
	Unprocessed(ctx context.Context, tx *gorm.DB, positions Positions) ([]Object, error)
}

// ExternalSource reads the facts of external.
type ExternalSource interface {
	// Facts returns the external facts, or the source's error unchanged.
	// ChangesPending is true for a project whose external changes lie after
	// its position in changesAfter; a project absent from changesAfter has
	// position 0.
	Facts(ctx context.Context, tx *gorm.DB, changesAfter Positions) (ExternalFacts, error)
}

// StallSource reads the stall records of the engine; Service.Current uses it.
type StallSource interface {
	// Stalls returns the stall records that are present, or the source's
	// error unchanged.
	Stalls(ctx context.Context, tx *gorm.DB) ([]StallFact, error)
}

// SandboxSource lists and destroys sandboxes. It takes no transaction: the
// backend is outside the database.
type SandboxSource interface {
	// List returns the sandboxes of the backend. It returns
	// ErrSandboxBackendUnreachable when the backend cannot be reached, and
	// any other source error unchanged.
	List(ctx context.Context) ([]SandboxFact, error)
	// Destroy destroys the sandbox. A sandbox that is already gone is
	// success; any other failure is returned unchanged.
	Destroy(ctx context.Context, id ids.SandboxID) error
}

// Situation is the kind of situation a stalled run is in.
// The zero value is SituationUnknown, which nothing produces.
type Situation int

// The situations of a stalled run.
const (
	SituationUnknown Situation = iota
	// SituationNoOutput is a run with no output for too long.
	SituationNoOutput
	// SituationNotStopping is a run that was told to stop and did not.
	SituationNotStopping
)

var situationNames = [...]string{
	SituationUnknown:     "unknown",
	SituationNoOutput:    "no-output",
	SituationNotStopping: "not-stopping",
}

// String returns the stable text of the situation.
func (s Situation) String() string { return enumName(situationNames[:], int(s)) }

// Valid reports whether s is a situation other than the zero value.
func (s Situation) Valid() bool { return s > SituationUnknown && int(s) < len(situationNames) }

// StallSink hands stalled runs to flow. The names follow flow's operations.
type StallSink interface {
	// ProposeStall proposes that the run be treated as stalled in the
	// situation. It returns flow's error unchanged.
	ProposeStall(ctx context.Context, run ids.RunID, situation Situation) error
	// ClearStall says that the situation of the run has passed. It returns
	// flow's error unchanged.
	ClearStall(ctx context.Context, run ids.RunID, situation Situation) error
}

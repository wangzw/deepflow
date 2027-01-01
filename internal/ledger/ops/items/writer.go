package items

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Config is what New needs. Every member is required.
type Config struct {
	// Runner runs each mutation in the caller's write transaction.
	Runner model.Runner
	// Derivation reads the state derived from events.
	Derivation Derivation
	// Cycles is the cycle check of a write.
	Cycles Cycles
}

// Writer implements CreateItems, RecordEvent, ReportWorkItem and UpdateItem of
// ledger.Writer. It holds no state between calls.
type Writer struct {
	runner     model.Runner
	derivation Derivation
	cycles     Cycles
}

// New returns a Writer, or an error when a member of cfg is nil.
func New(cfg Config) (*Writer, error) {
	switch {
	case cfg.Runner == nil:
		return nil, errors.New("items: Config.Runner is nil")
	case cfg.Derivation == nil:
		return nil, errors.New("items: Config.Derivation is nil")
	case cfg.Cycles == nil:
		return nil, errors.New("items: Config.Cycles is nil")
	}
	return &Writer{runner: cfg.Runner, derivation: cfg.Derivation, cycles: cfg.Cycles}, nil
}

// CreateItems creates the items of in with their dependencies and their
// created events. Errors are those of the Runner, and of the call: ErrForm for
// a malformed call, a *ledger.TextError for a text that breaks its format,
// *ledger.NotFoundError for a project that is not registered,
// *ledger.NotFoundError and *ledger.TargetNotFoundError for a missing item,
// and a *ledger.CycleError for a dependency cycle. Errors come back unchanged.
func (w *Writer) CreateItems(ctx context.Context, tx *gorm.DB, in ledger.CreateInput) (ledger.CreateResult, error) {
	m := &createItems{in: in, derivation: w.derivation, cycles: w.cycles}
	applied, err := w.runner.Run(ctx, tx, m)
	if err != nil {
		return ledger.CreateResult{}, err
	}
	return ledger.CreateResult{Items: m.refs, Changed: applied.Changed}, nil
}

// RecordEvent registers the event of in on its item and returns its
// identifier, with the approval identifier for an approved event. Errors are
// those of the Runner, and of the call: ErrForm for a malformed call or a kind
// that is not recordable, a *ledger.TextError for a text that breaks its
// format, ledger.ErrEnded for an item that has ended and takes no event of
// that kind, and *ledger.NotFoundError and *ledger.TargetNotFoundError for a
// missing item, submission, plan version, cause or, for dependency-arranged,
// dependency. They come back unchanged.
func (w *Writer) RecordEvent(ctx context.Context, tx *gorm.DB, in ledger.EventInput) (ledger.EventResult, error) {
	applied, err := w.runner.Run(ctx, tx, &recordEvent{in: in, derivation: w.derivation})
	if err != nil {
		return ledger.EventResult{}, err
	}
	return eventResult(applied), nil
}

// ReportWorkItem registers the start or completion of a work item that a run
// reports. A report of the kind of the item's latest status-changing event
// returns that event with Duplicate set and changes nothing. Errors are those
// of the Runner, and ErrForm for an empty run, a kind that is neither started
// nor completed or an item that is not a work item, and
// *ledger.NotFoundError for a missing item. They come back unchanged.
func (w *Writer) ReportWorkItem(ctx context.Context, tx *gorm.DB, in ledger.WorkItemInput) (ledger.EventResult, error) {
	applied, err := w.runner.Run(ctx, tx, &reportWorkItem{in: in, derivation: w.derivation})
	if err != nil {
		return ledger.EventResult{}, err
	}
	return eventResult(applied), nil
}

// UpdateItem changes the attributes of an item and adds or removes its
// dependencies. A call that changes nothing gives an Outcome that is not
// Applied. Errors are those of the Runner, and of the call: ErrForm for a
// field the item's kind does not have or a malformed value, a
// *ledger.TextError for a text that breaks its format,
// *ledger.NotFoundError and *ledger.TargetNotFoundError for a missing item or
// dependency, and a *ledger.CycleError for a dependency cycle. They come back
// unchanged.
func (w *Writer) UpdateItem(ctx context.Context, tx *gorm.DB, in ledger.UpdateInput) (ledger.Outcome, error) {
	applied, err := w.runner.Run(ctx, tx, &updateItem{in: in, cycles: w.cycles})
	if err != nil {
		return ledger.Outcome{}, err
	}
	return ledger.Outcome{Applied: len(applied.Changes) > 0, Changed: applied.Changed}, nil
}

// eventResult maps the result of a run that registers one event, or finds
// the event it repeats.
func eventResult(a model.Applied) ledger.EventResult {
	r := ledger.EventResult{Changed: a.Changed}
	if dup := a.Writes.Duplicate; dup.ID != "" {
		r.Event, r.Duplicate = ids.EventID(dup.ID), true
		return r
	}
	if len(a.Writes.Events) == 0 {
		return r
	}
	e := a.Writes.Events[0]
	r.Event = e.ID
	if p, ok := e.Payload.(ledger.Approved); ok {
		r.Approval = p.Approval
	}
	return r
}

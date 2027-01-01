package decisions

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// deleteEvent is the mutation of DeleteEvent.
type deleteEvent struct {
	in ledger.DeleteInput
}

// Scope names the event with the closure of what deleting it can affect, and
// the record of the input's cause.
func (m deleteEvent) Scope() model.Scope {
	return withCause(model.Scope{Closure: true, Events: []ids.EventID{m.in.Event}}, m.in.By.Cause)
}

// Apply checks the deletion and marks the event deleted. An event already
// deleted keeps its deletion and nothing is written. Whether the item has
// ended is not checked.
func (m deleteEvent) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	e, err := lookupEvent(b, in.Event)
	if err != nil {
		return model.Writes{}, err
	}
	item, err := lookupItem(b, e.Item)
	if err != nil {
		return model.Writes{}, err
	}
	if err := firstError(
		func() error { return checkAmendBy(in.By) },
		func() error { return checkCause(b, in.By.Cause) },
		func() error { return checkDeletable(e, item.Kind) },
		func() error { return checkReason(ledgertext.CorrectionReason, in.By) },
	); err != nil || e.Deleted != nil {
		return model.Writes{}, err
	}
	d := ledger.Deletion{At: env.Now, By: in.By.Registrant, Reason: in.By.Reason}
	return model.Writes{By: in.By, Deletions: []model.EventDeletion{{Event: e.ID, Deletion: d}}}, nil
}

// refusals give the refusal of each kind of event that may not be deleted.
var refusals = map[ledger.EventKind]ledger.DeleteRefusal{
	ledger.EventCreated: ledger.DeleteRefusalCreation,
	ledger.EventStarted: ledger.DeleteRefusalUnitStart,
	ledger.EventLanded:  ledger.DeleteRefusalLanding,
}

// checkDeletable returns a *ledger.DeleteRefusedError when e, on an item of
// kind k, may not be deleted.
func checkDeletable(e ledger.EventRecord, k ledger.ItemKind) error {
	if e.Kind.Deletable(k) {
		return nil
	}
	if r, ok := refusals[e.Kind]; ok {
		return &ledger.DeleteRefusedError{Refusal: r}
	}
	return fmt.Errorf("decisions: event %s has kind %q, which is not an event kind", e.ID, e.Kind)
}

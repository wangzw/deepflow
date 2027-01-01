package records

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// placeHold is the mutation of PlaceHold.
type placeHold struct {
	in         ledger.HoldInput
	derivation Derivation
}

// Scope names the item, the counterpart, the awaited pending item and the
// cause's record, with the closure.
func (m *placeHold) Scope() model.Scope {
	in := m.in
	s := model.Scope{Items: []ids.ItemID{in.Item}, Closure: true}
	if in.Counterpart != "" {
		s.Items = append(s.Items, in.Counterpart)
	}
	return withCause(withAwaited(s, in.Awaiting), in.By.Cause)
}

// Apply places a new hold; calls are not deduplicated. The checks after which
// the caller must not commit run before the recoverable ones.
func (m *placeHold) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	if err := requireText("HoldInput.Reason", in.Reason); err != nil {
		return model.Writes{}, err
	}
	if err := checkAwaitingForm("HoldInput.Awaiting", in.Awaiting); err != nil {
		return model.Writes{}, err
	}
	item, err := find(b.Items, ledger.RecordKindItem, in.Item)
	if err != nil {
		return model.Writes{}, err
	}
	if item.Kind != ledger.ItemUnit && item.Kind != ledger.ItemTask {
		return model.Writes{}, formError("HoldInput.Item", "is a %s; only a unit or a task is held", item.Kind)
	}
	if err := checkNotEnded(m.derivation, b, in.Item); err != nil {
		return model.Writes{}, err
	}
	if err := checkAwaited(b, in.Awaiting); err != nil {
		return model.Writes{}, err
	}
	if _, ok := b.Items[in.Counterpart]; in.Counterpart != "" && !ok {
		return model.Writes{}, &ledger.TargetNotFoundError{
			Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: string(in.Counterpart),
		}
	}
	if err := checkCause(b, in.By.Cause); err != nil {
		return model.Writes{}, err
	}
	if err := checkText(ledgertext.Reason, "HoldInput.Detail", in.Detail); err != nil {
		return model.Writes{}, err
	}
	if err := checkText(ledgertext.Reason, "By.Reason", in.By.Reason); err != nil {
		return model.Writes{}, err
	}
	return model.Writes{By: in.By, Holds: []ledger.HoldRecord{{
		ID: env.IDs.HoldID(), Item: in.Item, Reason: in.Reason, Detail: in.Detail, Counterpart: in.Counterpart,
		Awaiting: in.Awaiting, PlacedAt: env.Now, PlacedBy: in.By.Registrant,
	}}}, nil
}

// updateHold is the mutation of UpdateHold.
type updateHold struct {
	in ledger.HoldUpdateInput
}

// Scope names the hold, which brings its item and counterpart, the awaited
// pending item and the cause's record. The write adds no event, item or
// constraint (C-10(2)), so it needs no closure.
func (m *updateHold) Scope() model.Scope {
	s := model.Scope{Holds: []ids.HoldID{m.in.Hold}}
	return withCause(withAwaited(s, m.in.Awaiting), m.in.By.Cause)
}

// Apply changes what a hold not released awaits, whether or not its item has
// ended, and writes nothing when the awaiting is the one it has. The checks
// after which the caller must not commit run before the recoverable ones.
func (m *updateHold) Apply(b *model.Book, _ model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	if err := checkAwaitingForm("HoldUpdateInput.Awaiting", in.Awaiting); err != nil {
		return model.Writes{}, err
	}
	hold, err := find(b.Holds, ledger.RecordKindHold, in.Hold)
	if err != nil {
		return model.Writes{}, err
	}
	if hold.Released != nil {
		return model.Writes{}, formError("HoldUpdateInput.Hold", "is released; a released hold does not change")
	}
	if err := checkAwaited(b, in.Awaiting); err != nil {
		return model.Writes{}, err
	}
	if err := checkCause(b, in.By.Cause); err != nil {
		return model.Writes{}, err
	}
	if err := checkText(ledgertext.Reason, "By.Reason", in.By.Reason); err != nil {
		return model.Writes{}, err
	}
	if hold.Awaiting == in.Awaiting {
		return model.Writes{}, nil
	}
	return model.Writes{By: in.By, HoldUpdates: []model.HoldUpdate{{
		Hold: in.Hold, Old: hold.Awaiting, New: in.Awaiting,
	}}}, nil
}

// releaseHold is the mutation of ReleaseHold.
type releaseHold struct {
	in ledger.HoldReleaseInput
}

// Scope names the hold, which brings its item and counterpart, and the cause's
// record. The write adds no event, item or constraint (C-10(2)), so it needs
// no closure.
func (m *releaseHold) Scope() model.Scope {
	return withCause(model.Scope{Holds: []ids.HoldID{m.in.Hold}}, m.in.By.Cause)
}

// Apply releases a hold, whether or not its item has ended, and writes nothing
// when it is released already, so the first release stays. The checks after
// which the caller must not commit run before the recoverable ones.
func (m *releaseHold) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	if err := requireText("By.Reason", in.By.Reason); err != nil {
		return model.Writes{}, err
	}
	hold, err := find(b.Holds, ledger.RecordKindHold, in.Hold)
	if err != nil {
		return model.Writes{}, err
	}
	if err := checkCause(b, in.By.Cause); err != nil {
		return model.Writes{}, err
	}
	if err := checkText(ledgertext.Reason, "By.Reason", in.By.Reason); err != nil {
		return model.Writes{}, err
	}
	if hold.Released != nil {
		return model.Writes{}, nil
	}
	return model.Writes{By: in.By, HoldReleases: []model.HoldRelease{{
		Hold: in.Hold, Removal: ledger.Removal{At: env.Now, By: in.By.Registrant, Reason: in.By.Reason},
	}}}, nil
}

// checkAwaitingForm returns ErrForm naming field, the path of the input's
// awaiting, when a names both a pending item and a change.
func checkAwaitingForm(field string, a ledger.HoldAwaiting) error {
	if a.Pending != "" && a.Change != "" {
		return formError(field, "names both a pending item and a change")
	}
	return nil
}

// checkAwaited returns a *ledger.NotFoundError when a names a pending item that
// b does not hold. flow raises that item in the write that holds for it, so a
// missing one is not recoverable.
func checkAwaited(b *model.Book, a ledger.HoldAwaiting) error {
	if a.Pending == "" {
		return nil
	}
	_, err := find(b.Pendings, ledger.RecordKindPending, a.Pending)
	return err
}

// withAwaited returns s naming also the pending item a awaits.
func withAwaited(s model.Scope, a ledger.HoldAwaiting) model.Scope {
	if a.Pending != "" {
		s.Pendings = append(s.Pendings, a.Pending)
	}
	return s
}

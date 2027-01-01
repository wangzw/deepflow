package records

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// startWait is the mutation of StartWait.
type startWait struct {
	in         ledger.WaitInput
	derivation Derivation
	cycles     Cycles
}

// Scope names the unit, the counterpart and the cause's record, with the
// closure and the open graph the cycle check reads.
func (m *startWait) Scope() model.Scope {
	s := model.Scope{Items: []ids.ItemID{m.in.Unit, m.in.On}, Closure: true, OpenGraph: true}
	return withCause(s, m.in.By.Cause)
}

// Apply registers the wait, or replaces the reason of the live one. The checks
// after which the caller must not commit run before the recoverable ones, and
// the cycle check runs last, for a new wait only.
func (m *startWait) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkWaitBy(in.By); err != nil {
		return model.Writes{}, err
	}
	unit, err := find(b.Items, ledger.RecordKindItem, in.Unit)
	if err != nil {
		return model.Writes{}, err
	}
	if unit.Kind != ledger.ItemUnit {
		return model.Writes{}, formError("WaitInput.Unit", "is a %s; only a unit waits", unit.Kind)
	}
	on, onFound := b.Items[in.On]
	if onFound && on.Kind != ledger.ItemUnit {
		return model.Writes{}, formError("WaitInput.On", "is a %s; a wait is on a unit", on.Kind)
	}
	if err := checkNotEnded(m.derivation, b, in.Unit); err != nil {
		return model.Writes{}, err
	}
	if !onFound {
		return model.Writes{}, &ledger.TargetNotFoundError{
			Role: ledger.TargetRoleCounterpart, Kind: ledger.RecordKindItem, ID: string(in.On),
		}
	}
	if err := checkWaitReferences(b, in.By); err != nil {
		return model.Writes{}, err
	}
	key := waitKey(in)
	if live, isLive, _ := findWait(b, key); isLive {
		if live.Reason == in.By.Reason {
			return model.Writes{}, nil
		}
		return model.Writes{By: in.By, ConstraintReasons: []model.ConstraintReason{{
			Key: key, Old: live.Reason, New: in.By.Reason,
		}}}, nil
	}
	if err := m.cycles.CheckCycle(b, nil, []ledger.ConstraintKey{key}, nil); err != nil {
		return model.Writes{}, err
	}
	return model.Writes{By: in.By, Constraints: []ledger.ConstraintRecord{{
		Key: key, Reason: in.By.Reason, RegisteredAt: env.Now, RegisteredBy: in.By.Registrant,
	}}}, nil
}

// cancelWait is the mutation of CancelWait.
type cancelWait struct {
	in ledger.WaitInput
}

// Scope names the unit, the counterpart and the cause's record, with the
// closure.
func (m *cancelWait) Scope() model.Scope {
	s := model.Scope{Items: []ids.ItemID{m.in.Unit, m.in.On}, Closure: true}
	return withCause(s, m.in.By.Cause)
}

// Apply removes the live wait, whether or not the unit has ended, and writes
// nothing when the wait is cancelled already. The checks after which the
// caller must not commit run before the recoverable ones.
func (m *cancelWait) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkWaitBy(in.By); err != nil {
		return model.Writes{}, err
	}
	if _, err := find(b.Items, ledger.RecordKindItem, in.Unit); err != nil {
		return model.Writes{}, err
	}
	key := waitKey(in)
	_, isLive, known := findWait(b, key)
	if !known {
		return model.Writes{}, &ledger.NotFoundError{
			Kind: ledger.RecordKindConstraint, ID: string(in.Unit) + "/" + string(in.On),
		}
	}
	if err := checkWaitReferences(b, in.By); err != nil {
		return model.Writes{}, err
	}
	if !isLive {
		return model.Writes{}, nil
	}
	return model.Writes{By: in.By, ConstraintRemovals: []model.ConstraintRemoval{{
		Key: key, Removal: ledger.Removal{At: env.Now, By: in.By.Registrant, Reason: in.By.Reason},
	}}}, nil
}

// checkWaitBy checks the form of by and that it gives a reason.
func checkWaitBy(by ledger.By) error {
	if err := checkByForm(by); err != nil {
		return err
	}
	return requireText("By.Reason", by.Reason)
}

// checkWaitReferences checks the cause's record, then the text of the reason.
func checkWaitReferences(b *model.Book, by ledger.By) error {
	if err := checkCause(b, by.Cause); err != nil {
		return err
	}
	return checkText(ledgertext.Reason, "By.Reason", by.Reason)
}

func waitKey(in ledger.WaitInput) ledger.ConstraintKey {
	return ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: in.Unit, Counterpart: in.On}
}

// findWait returns the record of key in b that is not cancelled and whether
// there is one, and whether b holds any record of key.
func findWait(b *model.Book, key ledger.ConstraintKey) (live ledger.ConstraintRecord, isLive, known bool) {
	for _, c := range b.Constraints {
		if c.Key != key {
			continue
		}
		if c.Removed == nil {
			return c, true, true
		}
		known = true
	}
	return ledger.ConstraintRecord{}, false, known
}

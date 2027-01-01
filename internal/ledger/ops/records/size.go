package records

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// recordSize is the mutation of RecordSize.
type recordSize struct {
	in ledger.SizeInput
}

// Scope names the event, which brings its item with the item's events and
// records, and the cause's record. The write adds no event, item or
// constraint (C-10(2)), so it needs no closure.
func (m *recordSize) Scope() model.Scope {
	return withCause(model.Scope{Events: []ids.EventID{m.in.Event}}, m.in.By.Cause)
}

// Apply records the size of a landed event that has none, and writes nothing
// when it has the same size already. The checks after which the caller must
// not commit run before the recoverable ones. The unit has ended by its
// landing, so there is no ended check.
func (m *recordSize) Apply(b *model.Book, _ model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	e, err := findEvent(b, in.Event)
	if err != nil {
		return model.Writes{}, err
	}
	landed, ok := e.Payload.(ledger.Landed)
	if !ok {
		return model.Writes{}, formError("SizeInput.Event", "is a %s event; only a landed event takes a size", e.Kind)
	}
	if err := checkSize("SizeInput.Size", in.Size); err != nil {
		return model.Writes{}, err
	}
	if landed.Size != nil && *landed.Size != in.Size {
		return model.Writes{}, formError("SizeInput.Size", "differs from the recorded size: %d files given, %d recorded",
			in.Size.Files, landed.Size.Files)
	}
	if err := checkWaitReferences(b, in.By); err != nil {
		return model.Writes{}, err
	}
	if landed.Size != nil {
		return model.Writes{}, nil
	}
	return model.Writes{By: in.By, Sizes: []model.SizeWrite{{Event: in.Event, New: in.Size}}}, nil
}

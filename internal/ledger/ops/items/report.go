package items

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// reportWorkItem is the mutation of ReportWorkItem.
type reportWorkItem struct {
	in         ledger.WorkItemInput
	derivation Derivation
}

// Scope names the work item, with the closure.
func (m *reportWorkItem) Scope() model.Scope {
	return model.Scope{Items: []ids.ItemID{m.in.Item}, Closure: true}
}

// Apply checks the call and returns the run's started or completed event. A
// report of the kind of the work item's latest live status-changing event
// writes nothing but the reference to that event.
func (m *reportWorkItem) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if in.Run == "" {
		return model.Writes{}, formError("WorkItemInput.Run", "must not be empty")
	}
	if in.Kind != ledger.EventStarted && in.Kind != ledger.EventCompleted {
		return model.Writes{}, formError("WorkItemInput.Kind", "%q is neither %s nor %s", in.Kind, ledger.EventStarted, ledger.EventCompleted)
	}
	rec, ok := b.Items[in.Item]
	if !ok {
		return model.Writes{}, notFound(ledger.RecordKindItem, in.Item)
	}
	if rec.Kind != ledger.ItemWorkItem {
		return model.Writes{}, formError("WorkItemInput.Item", "%s is a %s, not a work item", in.Item, rec.Kind)
	}
	by := ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: in.Run}}
	latest, found, err := m.derivation.StatusEvent(b, in.Item)
	if err != nil {
		return model.Writes{}, err
	}
	if found && latest.Kind == in.Kind {
		return model.Writes{By: by, Duplicate: ledger.RecordRef{Kind: ledger.RecordKindEvent, ID: string(latest.ID)}}, nil
	}
	return model.Writes{By: by, Events: []ledger.EventRecord{newEvent(b, env, in.Item, ledger.PayloadFor(in.Kind), by)}}, nil
}

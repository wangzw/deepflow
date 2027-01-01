package records

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// registerPlanVersion is the mutation of RegisterPlanVersion.
type registerPlanVersion struct {
	in         ledger.PlanVersionInput
	derivation Derivation
}

// Scope names the item, whose events the new one follows, with the closure
// the event needs, and the cause's record.
func (m *registerPlanVersion) Scope() model.Scope {
	return withCause(model.Scope{Items: []ids.ItemID{m.in.Item}, Closure: true}, m.in.By.Cause)
}

// Apply registers the next version of the item's plan and its plan-registered
// event; calls are not deduplicated. The checks after which the caller must
// not commit run before the recoverable ones.
func (m *registerPlanVersion) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	item, err := find(b.Items, ledger.RecordKindItem, in.Item)
	if err != nil {
		return model.Writes{}, err
	}
	if item.Kind != ledger.ItemUnit && item.Kind != ledger.ItemTask {
		return model.Writes{}, formError("PlanVersionInput.Item", "is a %s; only a unit or a task has a plan", item.Kind)
	}
	if err := checkPlanFields(in); err != nil {
		return model.Writes{}, err
	}
	if err := checkNotEnded(m.derivation, b, in.Item); err != nil {
		return model.Writes{}, err
	}
	if err := checkWaitReferences(b, in.By); err != nil {
		return model.Writes{}, err
	}
	version := 1
	for _, v := range b.PlanVersions[in.Item] {
		version = max(version, v.Version+1)
	}
	return model.Writes{
		By: in.By,
		PlanVersions: []ledger.PlanVersionRecord{{
			Item: in.Item, Version: version, CopyPath: in.CopyPath, Digest: in.Digest,
			NeedsWorktree: in.NeedsWorktree, ChangesCode: in.ChangesCode, Credentials: in.Credentials,
			RegisteredAt: env.Now, RegisteredBy: in.By.Registrant,
		}},
		Events: []ledger.EventRecord{newEvent(b, env, in.Item, ledger.PlanRegistered{Version: version}, in.By)},
	}, nil
}

// checkPlanFields returns ErrForm unless the copy path and digest are given
// and every credential name is not blank.
func checkPlanFields(in ledger.PlanVersionInput) error {
	if err := requireText("PlanVersionInput.CopyPath", in.CopyPath); err != nil {
		return err
	}
	if err := requireText("PlanVersionInput.Digest", in.Digest); err != nil {
		return err
	}
	for _, name := range in.Credentials {
		if err := requireText("PlanVersionInput.Credentials", name); err != nil {
			return err
		}
	}
	return nil
}

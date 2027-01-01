package derive

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Result is what one mutation does to a Book: its writes, the Book after them,
// the changes they append as Compare gives them and the items whose records
// they change as ChangedItems gives them.
type Result struct {
	Writes  model.Writes
	After   *model.Book
	Changes []ledger.Change
	Changed []ids.ItemID
}

// Step runs m on b in memory as the write pipeline does, storing nothing: it
// calls m.Apply with env, then Apply, Compare and ChangedItems. An error of
// m.Apply is returned unchanged, so ledger.IsRecoverable still classifies it,
// and so are the errors of the other three; each comes with a zero Result.
func Step(b *model.Book, m model.Mutation, env model.Env) (Result, error) {
	w, err := m.Apply(b, env)
	if err != nil {
		return Result{}, err
	}
	after, err := Apply(b, w)
	if err != nil {
		return Result{}, err
	}
	changes, err := Compare(b, after, w)
	if err != nil {
		return Result{}, err
	}
	changed, err := ChangedItems(b, w)
	if err != nil {
		return Result{}, err
	}
	return Result{Writes: w, After: after, Changes: changes, Changed: changed}, nil
}

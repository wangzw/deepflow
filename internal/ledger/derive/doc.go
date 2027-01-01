// Package derive derives what the ledger's records say: an item's status and
// plans, a task's verdict, the value of a dependency or wait, when a unit can
// start, and the changes one write makes. Its functions read only the
// model.Book they are given and never modify it; their results may share
// slices and pointers with it.
//
// A function that needs a record the Book does not hold, the item it is asked
// about included, returns an error wrapping ErrIncomplete. The Book holds, for
//
//   - Status and StatusEvent: the item's record and events;
//   - ItemView: also the record of its parent and, for a work item, of its
//     unit's parent;
//   - Attributes: the item's record and its dependencies;
//   - Plans: the item's record, events, plan versions and submissions and, for
//     OpenIssues, the decisions on the item, whose absence goes undetected;
//   - Verdict: the task's record and events, and every unit under it with its
//     record and events;
//   - Value: the counterpart's record and events and, for a work item
//     counterpart, its unit's record and events;
//   - StartableAt: the unit's record and events, every constraint of the unit,
//     removed ones included, with what Value needs for each, and the unit's
//     holds;
//   - Compare of a write: the records its rows name, and what Attributes needs
//     for each item whose record or dependencies it changes. A write with
//     Items, Events, Deletions, Constraints or ConstraintRemovals also needs,
//     for the items whose events it adds or deletes, the items it creates and
//     the counterparts of the constraints it adds or removes: their records
//     and events; every constraint whose counterpart is one of them or a work
//     item under one of them, with its waiting item's record and events and
//     what Value needs; every hold not released whose counterpart is one of
//     them, with its item's record; and their parents and tasks, each task
//     with every unit under it, with the records and events of both.
package derive

import (
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/ledger"
)

// ErrIncomplete reports that the Book lacks a record a derivation needs. It is
// returned wrapped, naming the record. It is a defect of whoever built the
// Book, after which the caller must not commit, and is not part of the
// ledger's error contract.
var ErrIncomplete = errors.New("derive: book lacks a record")

func missing(kind ledger.RecordKind, id string) error {
	return fmt.Errorf("%w: %s %q", ErrIncomplete, kind, id)
}

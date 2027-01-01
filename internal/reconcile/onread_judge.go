package reconcile

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// JudgeOnRead judges the rows of s that are reported as soon as they are
// read: an open task or unit, or a train entry that has not ended, with no
// direct wait; an unmeetable dependency or wait of flow whose waiting unit
// has no action not done, no architect queue entry naming the same
// dependency or wait and no unanswered pending item naming it, reported on
// the waiting unit; and, when the sandbox backend answered, a sandbox exec
// has no record of. Objects that OnReadExcluded leaves out are not judged,
// the waiting unit standing for an unmeetable fact; sandboxes have no project
// and are always judged. Each anomaly has one affected object, source
// SourceReconcile and Since s.Now, and the result is sorted by key, then by
// object. The error joins one error per fact that cannot be keyed, per open
// item of no valid kind, per invalid DependencyRef and per unmeetable fact
// without its waiting unit, each matching ErrInvalidCauseKey; the result is
// then nil.
func JudgeOnRead(s Snapshot) ([]Anomaly, error) {
	waits := DirectWaits(s)
	var found []Anomaly
	var errs []error
	add := func(what string, key CauseKey, err error, a Affected) {
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
			return
		}
		found = append(found, Anomaly{Key: key, Source: SourceReconcile, Affected: []Affected{a}, Since: s.Now})
	}
	unexplained := func(o Object) bool { return !OnReadExcluded(s, o) && len(waits.Of(o)) == 0 }

	for _, it := range s.Ledger.Open {
		what := fmt.Sprintf("open item %q", it.Object.ID)
		if !it.Type.Valid() {
			errs = append(errs, fmt.Errorf("%s: %w", what, invalidKey("item kind %d is unknown", int(it.Type))))
			continue
		}
		if (it.Type == ItemTask || it.Type == ItemUnit) && unexplained(it.Object) {
			key, err := ItemUnexplainedKey(ids.ItemID(it.Object.ID))
			add(what, key, err, Affected{Object: it.Object, Since: it.Since})
		}
	}
	for _, e := range s.Train.Entries {
		if !e.State.Ended() && unexplained(e.Object) {
			key, err := EntryUnexplainedKey(e.Object.ID)
			add(fmt.Sprintf("train entry %q", e.Object.ID), key, err, Affected{Object: e.Object, Since: e.Since})
		}
	}

	for _, f := range s.Flow.Unmeetable {
		what := fmt.Sprintf("unmeetable %q", f.Ref.String())
		if err := f.Ref.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
			continue
		}
		if f.Unit == "" {
			errs = append(errs, fmt.Errorf("%s: %w", what, invalidKey("the waiting unit is empty")))
			continue
		}
		unit := onReadItem(f.Ref.Project, f.Unit)
		if OnReadExcluded(s, unit) || onReadActionOn(s, unit) || onReadQueueAnswers(s, unit, f.Ref) || onReadPendingNames(s, unit) {
			continue
		}
		key, err := NeverMetKey(f.Ref.String())
		add(what, key, err, Affected{Object: unit, Waiting: waits.Of(unit), Since: f.Since})
	}

	if s.Sandboxes.BackendReachable {
		for _, b := range s.Sandboxes.Sandboxes {
			if b.State == SandboxRecordNone {
				key, err := SandboxUnrecordedKey(b.ID)
				add(fmt.Sprintf("sandbox %q", b.ID), key, err,
					Affected{Object: Object{Kind: ObjectSandbox, ID: string(b.ID)}, Since: s.Now})
			}
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	slices.SortStableFunc(found, func(a, b Anomaly) int {
		return cmp.Or(cmp.Compare(a.Key, b.Key), onReadCompareObject(a.Affected[0].Object, b.Affected[0].Object))
	})
	return found, nil
}

func onReadActionOn(s Snapshot, item Object) bool {
	return slices.ContainsFunc(s.Flow.Actions, func(a FlowAction) bool { return a.Item == item })
}

func onReadQueueAnswers(s Snapshot, unit Object, ref DependencyRef) bool {
	return slices.ContainsFunc(s.Flow.QueueEntries, func(e QueueEntryFact) bool {
		return onReadItem(e.Object.Project, e.Item) == unit && !e.Answers.IsZero() && e.Answers.String() == ref.String()
	})
}

func onReadPendingNames(s Snapshot, item Object) bool {
	return slices.ContainsFunc(s.Ledger.Pending, func(p PendingFact) bool {
		return p.Unanswered && slices.ContainsFunc(p.Items, func(id ids.ItemID) bool {
			return onReadItem(p.Project, id) == item
		})
	})
}

func onReadCompareObject(a, b Object) int {
	return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.ID, b.ID))
}

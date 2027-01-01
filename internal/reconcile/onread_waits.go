package reconcile

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// WaitIndex holds what the items, sessions, train entries and merge segments
// of one Snapshot directly wait for, as DirectWaits builds it. The zero value
// is empty. It is not changed after DirectWaits returns and is safe for
// concurrent use.
type WaitIndex struct {
	waits map[Object][]WaitFact
}

// Of returns what o directly waits for, as a new slice, nil when nothing.
// o is matched as a whole, its project included.
func (x WaitIndex) Of(o Object) []WaitFact { return slices.Clone(x.waits[o]) }

// DirectWaits returns what each item, session, train entry and merge segment
// of s directly waits for: the waits flow and train record for it, united
// with the waits shown by the facts of the module that knows them. For an
// item these are an active hold and an unanswered pending item naming it,
// dated from the pending item, a run in progress of a session it owns, an
// action not done on it and an architect queue entry naming it; for a
// session, its runs in progress and an action not done that starts a session
// of its owner. Each target appears once per object, the recorded wait first.
// A dependency of the ledger adds nothing by itself.
func DirectWaits(s Snapshot) WaitIndex {
	x := WaitIndex{waits: map[Object][]WaitFact{}}
	add := func(o Object, w WaitFact) {
		for _, have := range x.waits[o] {
			if onReadSameTarget(have.Target, w.Target) {
				return
			}
		}
		x.waits[o] = append(x.waits[o], w)
	}
	for _, it := range s.Flow.Items {
		for _, w := range it.Waits {
			add(it.Object, w)
		}
	}
	for _, f := range s.Flow.SessionWaits {
		for _, w := range f.Waits {
			add(f.Object, w)
		}
	}
	for _, e := range s.Train.Entries {
		for _, w := range e.Waits {
			add(e.Object, w)
		}
	}
	for _, g := range s.Train.Segments {
		for _, w := range g.Waits {
			add(g.Object, w)
		}
	}
	for _, h := range s.Ledger.Holds {
		if h.ReleasedAt != nil {
			continue
		}
		t := WaitTarget{Kind: WaitHoldOpen}
		if h.Counterpart != nil {
			t = WaitTarget{Kind: WaitHoldCounterpart, Object: onReadItem(h.Project, *h.Counterpart)}
		}
		add(onReadItem(h.Project, h.Item), WaitFact{Target: t, Since: h.At})
	}
	for _, p := range s.Ledger.Pending {
		if !p.Unanswered {
			continue
		}
		for _, id := range p.Items {
			add(onReadItem(p.Project, id), WaitFact{Target: WaitTarget{Kind: WaitUserAnswer, Pending: p.ID}, Since: p.Since})
		}
	}
	owners := map[Object]Object{}
	sessionsOf := map[Object][]Object{}
	for _, f := range s.Agent.Sessions {
		if f.Owner.Kind == ObjectItem {
			owners[f.Object] = f.Owner
		}
		sessionsOf[f.Owner] = append(sessionsOf[f.Owner], f.Object)
	}
	for _, r := range s.Agent.Runs {
		session := Object{Project: r.Project, Kind: ObjectSession, ID: string(r.Session)}
		run := Object{Project: r.Project, Kind: ObjectRun, ID: string(r.ID)}
		w := WaitFact{Target: WaitTarget{Kind: WaitRun, Object: run}, Since: r.StartedAt}
		add(session, w)
		if owner, ok := owners[session]; ok {
			add(owner, w)
		}
	}
	for _, a := range s.Flow.Actions {
		action := Object{Project: a.Item.Project, Kind: ObjectAction, ID: a.ID}
		w := WaitFact{Target: WaitTarget{Kind: WaitAction, Object: action}, Since: a.CreatedAt}
		add(a.Item, w)
		if a.StartsSession {
			for _, session := range sessionsOf[a.Item] {
				add(session, w)
			}
		}
	}
	for _, e := range s.Flow.QueueEntries {
		session := Object{Project: e.Object.Project, Kind: ObjectSession, ID: string(e.Session)}
		add(onReadItem(e.Object.Project, e.Item),
			WaitFact{Target: WaitTarget{Kind: WaitSessionQueue, Object: session}, Since: e.Since})
	}
	return x
}

// Managed reports whether someone handles item in s: an action not done is
// on it, an architect queue entry names it, or an unanswered pending item
// names it.
func Managed(s Snapshot, item Object) bool {
	for _, a := range s.Flow.Actions {
		if a.Item == item {
			return true
		}
	}
	for _, e := range s.Flow.QueueEntries {
		if onReadItem(e.Object.Project, e.Item) == item {
			return true
		}
	}
	for _, p := range s.Ledger.Pending {
		if p.Unanswered && slices.ContainsFunc(p.Items, func(id ids.ItemID) bool {
			return onReadItem(p.Project, id) == item
		}) {
			return true
		}
	}
	return false
}

// OnReadExcluded reports whether the read-at-once judgements of o are left
// out of the check of s: external changes of o's project wait for the engine,
// o is listed in s.Unprocessed, or a stall record of a deferred input lists o
// among its affected objects.
func OnReadExcluded(s Snapshot, o Object) bool {
	for _, p := range s.External.Projects {
		if p.Project == o.Project && p.ChangesPending {
			return true
		}
	}
	if slices.Contains(s.Unprocessed[o.Project], o) {
		return true
	}
	for _, f := range s.Flow.Stalls {
		if f.DeferredInput && slices.ContainsFunc(f.Affected, func(a Affected) bool { return a.Object == o }) {
			return true
		}
	}
	return false
}

func onReadItem(project ids.ProjectID, id ids.ItemID) Object {
	return Object{Project: project, Kind: ObjectItem, ID: string(id)}
}

func onReadSameTarget(a, b WaitTarget) bool {
	return a.Kind == b.Kind && a.Object == b.Object && a.Pending == b.Pending && a.Until.Equal(b.Until)
}

package core

import (
	"cmp"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Relations are the ledger relations the decided set reads after
// registration, with a record of which keys were read: an absent key of a
// read map means none, an absent key that was not read means unknown.
// The zero value has read nothing. A Relations holds maps and slices, so
// copy it with Clone.
type Relations struct {
	// Info is the ledger's answer for the items read (port Items).
	Info map[ids.ItemID]port.ItemInfo
	// Waiters maps an item to the items waiting on it or on one of its work
	// items, sorted (port Waiters).
	Waiters map[ids.ItemID][]ids.ItemID
	// HoldsNaming maps an item to the items with an unreleased hold naming
	// it, sorted (port HoldsNaming).
	HoldsNaming map[ids.ItemID][]ids.ItemID
	// Open is the project's open items, sorted by identifier (port
	// OpenItems).
	Open []port.ItemInfo

	infoRead, waitersRead, holdsRead map[ids.ItemID]struct{}
	openRead                         bool
	complete                         bool
}

// AddInfo records the answer got of port Items for the items asked; an asked
// item that got lacks is unknown to the ledger and counts as read.
func (r *Relations) AddInfo(asked []ids.ItemID, got []port.ItemInfo) {
	if r.Info == nil {
		r.Info = map[ids.ItemID]port.ItemInfo{}
	}
	if r.infoRead == nil {
		r.infoRead = map[ids.ItemID]struct{}{}
	}
	for _, id := range asked {
		r.infoRead[id] = struct{}{}
		delete(r.Info, id)
	}
	for _, info := range got {
		r.infoRead[info.ID] = struct{}{}
		r.Info[info.ID] = info
	}
}

// AddWaiters records the answer got of port Waiters for the items asked.
func (r *Relations) AddWaiters(asked []ids.ItemID, got map[ids.ItemID][]ids.ItemID) {
	r.Waiters, r.waitersRead = addLists(r.Waiters, r.waitersRead, asked, got)
}

// AddHoldsNaming records the answer got of port HoldsNaming for the items
// asked.
func (r *Relations) AddHoldsNaming(asked []ids.ItemID, got map[ids.ItemID][]ids.ItemID) {
	r.HoldsNaming, r.holdsRead = addLists(r.HoldsNaming, r.holdsRead, asked, got)
}

// AddOpen records the answer of port OpenItems.
func (r *Relations) AddOpen(items []port.ItemInfo) {
	r.Open = slices.SortedFunc(slices.Values(items), func(a, b port.ItemInfo) int { return cmp.Compare(a.ID, b.ID) })
	r.Open = slices.CompactFunc(r.Open, func(a, b port.ItemInfo) bool { return a.ID == b.ID })
	r.openRead = true
}

// HasOpen reports whether Open was read.
func (r *Relations) HasOpen() bool { return r.complete || r.openRead }

// MissingInfo returns the items whose Info was not read, sorted and without
// duplicates.
func (r *Relations) MissingInfo(items []ids.ItemID) []ids.ItemID {
	return r.missing(r.infoRead, items)
}

// MissingWaiters returns the items whose Waiters were not read, sorted and
// without duplicates.
func (r *Relations) MissingWaiters(items []ids.ItemID) []ids.ItemID {
	return r.missing(r.waitersRead, items)
}

// MissingHoldsNaming returns the items whose HoldsNaming were not read,
// sorted and without duplicates.
func (r *Relations) MissingHoldsNaming(items []ids.ItemID) []ids.ItemID {
	return r.missing(r.holdsRead, items)
}

func (r *Relations) missing(read map[ids.ItemID]struct{}, items []ids.ItemID) []ids.ItemID {
	var out []ids.ItemID
	if r.complete {
		return out
	}
	for _, id := range sortedUnique(items) {
		if _, ok := read[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}

// Clone returns a copy that shares no map or slice with r.
func (r Relations) Clone() Relations {
	r.Info = maps.Clone(r.Info)
	r.Waiters = cloneLists(r.Waiters)
	r.HoldsNaming = cloneLists(r.HoldsNaming)
	r.Open = slices.Clone(r.Open)
	r.infoRead = maps.Clone(r.infoRead)
	r.waitersRead = maps.Clone(r.waitersRead)
	r.holdsRead = maps.Clone(r.holdsRead)
	return r
}

func cloneLists(m map[ids.ItemID][]ids.ItemID) map[ids.ItemID][]ids.ItemID {
	out := maps.Clone(m)
	for k, v := range out {
		out[k] = slices.Clone(v)
	}
	return out
}

func sortedUnique(items []ids.ItemID) []ids.ItemID {
	return slices.Compact(slices.Sorted(slices.Values(items)))
}

func addLists(lists map[ids.ItemID][]ids.ItemID, read map[ids.ItemID]struct{}, asked []ids.ItemID, got map[ids.ItemID][]ids.ItemID) (map[ids.ItemID][]ids.ItemID, map[ids.ItemID]struct{}) {
	if lists == nil {
		lists = map[ids.ItemID][]ids.ItemID{}
	}
	if read == nil {
		read = map[ids.ItemID]struct{}{}
	}
	for _, id := range asked {
		read[id] = struct{}{}
		delete(lists, id)
	}
	for id, list := range got {
		read[id] = struct{}{}
		if list = sortedUnique(list); len(list) > 0 {
			lists[id] = list
		}
	}
	return lists, read
}

// RelationsOf derives every relation from the ledger values of the
// snapshot's units and tasks, for a state that is complete: every key counts
// as read. Counterparts the snapshot does not hold appear only as keys of
// Waiters and HoldsNaming. A work item's Info carries its unit's status.
func RelationsOf(s *Snapshot) Relations {
	r := Relations{
		Info: map[ids.ItemID]port.ItemInfo{}, Waiters: map[ids.ItemID][]ids.ItemID{},
		HoldsNaming: map[ids.ItemID][]ids.ItemID{}, openRead: true, complete: true,
	}
	workUnit := map[ids.ItemID]ids.ItemID{}
	for id, u := range s.Units {
		l := u.Ledger
		r.Info[id] = port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: l.Project, Task: l.Task, Unit: id, Status: l.Status}
		for _, w := range l.OpenWorkItems {
			workUnit[w] = id
			r.Info[w] = port.ItemInfo{ID: w, Kind: port.ItemKindWorkItem, Project: l.Project, Parent: id, Task: l.Task, Unit: id, Status: l.Status}
		}
		addHolds(r.HoldsNaming, id, l.Holds)
	}
	for id, t := range s.Tasks {
		l := t.Ledger
		r.Info[id] = port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: l.Project, Task: id, Status: l.Status}
		addHolds(r.HoldsNaming, id, l.Holds)
	}
	for id, u := range s.Units {
		for _, dv := range slices.Concat(u.Ledger.Dependencies, u.Ledger.Waits) {
			cp := dv.Dependency.Counterpart
			r.Waiters[cp] = append(r.Waiters[cp], id)
			if unit, ok := workUnit[cp]; ok {
				r.Waiters[unit] = append(r.Waiters[unit], id)
			}
		}
	}
	for _, info := range r.Info {
		if info.Kind != port.ItemKindWorkItem && !info.Status.Ended() {
			r.Open = append(r.Open, info)
		}
	}
	slices.SortFunc(r.Open, func(a, b port.ItemInfo) int { return cmp.Compare(a.ID, b.ID) })
	for _, m := range []map[ids.ItemID][]ids.ItemID{r.Waiters, r.HoldsNaming} {
		for k, v := range m {
			m[k] = sortedUnique(v)
		}
	}
	return r
}

func addHolds(naming map[ids.ItemID][]ids.ItemID, holder ids.ItemID, holds []port.Hold) {
	for _, h := range holds {
		if h.ReleasedAt == nil && h.Counterpart != "" {
			naming[h.Counterpart] = append(naming[h.Counterpart], holder)
		}
	}
}

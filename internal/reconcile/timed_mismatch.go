package reconcile

import (
	"errors"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// timedUnitEntries is what the train entries of one unit say.
type timedUnitEntries struct {
	// latest is the latest Since among all the unit's entries, ended ones
	// included.
	latest time.Time
	// open reports whether one of the unit's entries has not ended.
	open bool
	// project is the project of the unit's first entry that has not ended.
	project ids.ProjectID
	// zeroSince is the first of the unit's entries whose Since is zero;
	// hasZeroSince reports whether there is one.
	zeroSince    Object
	hasZeroSince bool
}

// timedJudgeMismatch judges the row 单元和上车项对不上 of design-reconcile
// "停滞的清单". A unit missing from Flow.Items counts as not on the train. It
// produces Found only.
func timedJudgeMismatch(s Snapshot, el Elapsed) (TimedResult, error) {
	var res TimedResult
	var errs []error

	items := make(map[ids.ItemID]FlowItem, len(s.Flow.Items))
	for _, it := range s.Flow.Items {
		items[ids.ItemID(it.Object.ID)] = it
	}
	handing := make(map[ids.ItemID]bool)
	for _, a := range s.Flow.Actions {
		if a.HandsToTrain {
			handing[ids.ItemID(a.Item.ID)] = true
		}
	}
	entries := make(map[ids.ItemID]*timedUnitEntries)
	for _, e := range s.Train.Entries {
		if !e.State.Valid() {
			errs = append(errs, invalidKey("train entry %q of project %q has an unknown state", e.Object.ID, e.Object.Project))
		}
		u := entries[e.Unit]
		if u == nil {
			u = &timedUnitEntries{}
			entries[e.Unit] = u
		}
		if e.Since.After(u.latest) {
			u.latest = e.Since
		}
		if e.Since.IsZero() && !u.hasZeroSince {
			u.zeroSince, u.hasZeroSince = e.Object, true
		}
		if !u.open && !e.State.Ended() {
			u.open, u.project = true, e.Object.Project
		}
	}

	var units []ids.ItemID
	listed := make(map[ids.ItemID]bool)
	for _, it := range s.Flow.Items {
		if u := ids.ItemID(it.Object.ID); it.OnTrain && !listed[u] {
			listed[u] = true
			units = append(units, u)
		}
	}
	for _, e := range s.Train.Entries {
		if !e.State.Ended() && !listed[e.Unit] {
			listed[e.Unit] = true
			units = append(units, e.Unit)
		}
	}

	for _, unit := range units {
		it, inFlow := items[unit]
		ents := entries[unit]
		if (inFlow && it.OnTrain) == (ents != nil && ents.open) || handing[unit] {
			continue
		}
		if err := timedJudgeUnit(&res, s, el, unit, it, inFlow, ents); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return TimedResult{}, errors.Join(errs...)
	}
	return res, nil
}

// timedJudgeUnit judges unit, which disagrees with its train entries. it is
// the unit's flow item when inFlow; ents is nil when the unit has no entry.
// Ended entries count for the start of the wait.
func timedJudgeUnit(res *TimedResult, s Snapshot, el Elapsed, unit ids.ItemID, it FlowItem, inFlow bool, ents *timedUnitEntries) error {
	if inFlow && it.Since.IsZero() {
		return invalidKey("unit %q of project %q has a zero Since", unit, it.Object.Project)
	}
	if ents != nil && ents.hasZeroSince {
		return invalidKey("train entry %q of project %q has a zero Since", ents.zeroSince.ID, ents.zeroSince.Project)
	}
	var since time.Time
	var a Affected
	if ents != nil {
		since = ents.latest
		a.Object = Object{Project: ents.project, Kind: ObjectItem, ID: string(unit)}
	}
	if inFlow {
		if it.Since.After(since) {
			since = it.Since
		}
		a.Object, a.Waiting = it.Object, it.Waits
	}
	a.Since = since
	project := a.Object.Project

	limit, err := timedLimit(s.Limits, project, timedLimitMismatch)
	if err != nil {
		return err
	}
	key, err := EntryMismatchKey(unit)
	if err != nil {
		return err
	}
	timedDueOrCandidate(res, timedAnomaly(key, a), el.Waited(since, timedExclusion(project, "", "")), limit)
	return nil
}

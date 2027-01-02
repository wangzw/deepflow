package core

import (
	"cmp"
	"fmt"
	"slices"
)

// recordTip records tip as the recorded tip. The first recording of a decision makes one update; the observation in
// flight read the branch before, so its result no longer counts. No conclusion has been read for the new tip, and
// its checks have not been retried.
func (d *decider) recordTip(tip CommitRef) {
	b := &d.state.Branch
	if !d.updated {
		b.Updates++
		d.updated = true
	}
	b.RecordedTip, b.TipRead, b.TipFailedChecks, b.TipRetries = tip, "", nil, 0
}

func (w *RollbackWalk) key(target BranchRef) ActionKey {
	return ActionKey(fmt.Sprintf("page/%s/%d/%d", target, w.Start, w.Below))
}

// startWalk starts the rollback walk against the recorded tip, from recorded tip from. A walk in progress starts
// again from the newest update and keeps its From and First. The entries recorded landed in this decision are
// outside it.
func (d *decider) startWalk(from CommitRef) {
	b := &d.state.Branch
	first := b.Updates
	if b.Walk != nil {
		from, first = b.Walk.From, b.Walk.First
	}
	b.Walk = &RollbackWalk{From: from, Tip: b.RecordedTip, First: first, Start: b.Updates, Below: b.Updates}
	d.checkPage()
}

func (d *decider) checkPage() {
	b := &d.state.Branch
	d.actions = append(d.actions, CheckLandedPage{keyed: keyed{b.Walk.key(b.Name)}, Target: b.Name, Tip: b.Walk.Tip, Below: b.Walk.Below})
}

// landedPageChecked handles a page of the rollback walk, per "目标分支被外部改动": every entry of each update is
// checked, the newest update first; an entry off the tip not reported before is collected. The walk stops after an
// update below First with an entry that landed from the train and is still on the tip, since that segment holds
// the recorded tip before it; otherwise it reads the next page, and an empty page ends it. A page of another walk
// changes nothing.
func (d *decider) landedPageChecked(in LandedPageChecked) {
	w := d.state.Branch.Walk
	if w == nil || in.Key != w.key(d.state.Branch.Name) {
		return
	}
	page := slices.DeleteFunc(slices.Clone(in.Entries), func(c LandedCheck) bool { return c.Update >= w.Below })
	slices.SortStableFunc(page, func(a, b LandedCheck) int { return cmp.Compare(b.Update, a.Update) })
	if len(page) == 0 {
		d.endWalk()
		return
	}
	for i := 0; i < len(page); {
		update, stop := page[i].Update, false
		for ; i < len(page) && page[i].Update == update; i++ {
			c := page[i]
			if !c.On && !c.Reported && !slices.ContainsFunc(w.Gone, func(g GoneUnit) bool { return g.Entry == c.Entry }) {
				w.Gone = append(w.Gone, c.GoneUnit)
			}
			stop = stop || c.On && c.FromTrain
		}
		w.Below = update
		if stop && update < w.First {
			d.endWalk()
			return
		}
	}
	d.checkPage()
}

// endWalk ends the rollback walk: one event names every entry collected, and each is marked reported.
func (d *decider) endWalk() {
	b := &d.state.Branch
	w := b.Walk
	b.Walk = nil
	if len(w.Gone) == 0 {
		return
	}
	for _, g := range w.Gone {
		if e := d.state.entryBySequence(g.Entry); e != nil {
			e.GoneReported = true
		}
	}
	d.events = append(d.events, LandedContentGone{OldTip: w.From, NewTip: w.Tip, Units: w.Gone})
}

// targetMissing handles an observation that found the target branch missing, per "目标分支被外部改动": the segments
// on the train are voided and the unfinished boarding entries reported. It waits, changing nothing, while the
// fast-forward of a landing intent is in flight (property 8).
func (d *decider) targetMissing() {
	s := &d.state
	if head := s.headSegment(); head != nil && head.Landing != "" && !head.LandingUnknown {
		return
	}
	found := !s.Branch.Missing
	s.Branch.Missing = true
	for _, i := range s.trainOrder() {
		g := &s.Segments[i]
		g.Landing, g.LandingUnknown = "", false
		next := NextRequeue
		if e := s.entryBySequence(g.Entry); e != nil && e.Report == 0 {
			next = NextAwaitAnswer
		}
		d.voidOne(g, VoidTargetMissing, next)
	}
	d.reportMissing(found)
}

// reportMissing reports, while the target branch is missing, the unfinished boarding entries that have no report
// and no script step running on their build location: every such entry when the branch is found missing, and
// afterwards a building entry once its step has ended and a queued entry when its turn to build comes. A reported
// entry's build in progress is dropped with a pushed branch.
func (d *decider) reportMissing(found bool) {
	s := &d.state
	next := s.nextToBuild()
	for i := range s.Entries {
		e := &s.Entries[i]
		if !e.unfinished() || e.Report != 0 || e.Build != nil && e.Build.StepKey != "" {
			continue
		}
		if !found && e.Status == EntryQueued && e != next {
			continue
		}
		if e.Build != nil {
			d.requeueBuild(e)
		}
		d.issueReport(e, ReasonTargetMissing, Evidence{Base: s.Branch.RecordedTip, Basis: "the target branch does not exist"})
	}
}

// nextToBuild returns the queued boarding entry whose build would start next if the target branch existed: the
// urgent one during a breakage, otherwise the queue head; nil when no build would start.
func (s *State) nextToBuild() *BoardingEntry {
	t := *s
	t.Branch.Missing = false
	var e *BoardingEntry
	switch {
	case t.Branch.Broken:
		e = t.urgentNext()
	case t.buildMayStart():
		e = t.queueHead()
	}
	if e == nil || e.Held {
		return nil
	}
	return e
}

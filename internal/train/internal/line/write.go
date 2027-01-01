package line

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/mapping"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

// write stores the target, entry, segment and report records that differ
// from those written so far, in that order, then the results of the basic
// check on bases that d's state has and before lacks, and appends d's events.
// A build whose check on its base d starts holds the digest of that check's
// command; output is the output of the failed basic check d handled. A
// segment written for the first time holds the link of its branch, which its
// boarded event carries.
func (p *Processing) write(ctx context.Context, before *core.State, d core.Decision, output string) error {
	out, err := mapping.Records(p.written, p.states, p.now)
	if err != nil {
		return err
	}
	recordDigests(out.Entries, d.Actions)
	if err = p.branchLinks(ctx, out.Segments); err != nil {
		return err
	}
	st, tx, was := p.proc.store, p.tx, p.written
	err = putChanged(ctx, tx, was.Targets, out.Targets, func(r store.TargetRecord) string { return r.Target }, st.PutTarget)
	if err == nil {
		err = putChanged(ctx, tx, was.Entries, out.Entries, func(r store.EntryRecord) int64 { return r.Seq }, st.PutEntry)
	}
	if err == nil {
		err = putChanged(ctx, tx, was.Segments, out.Segments, func(r store.SegmentRecord) int64 { return r.Number }, st.PutSegment)
	}
	if err == nil {
		err = putChanged(ctx, tx, was.Reports, out.Reports, func(r store.ReportRecord) train.ReportNumber { return r.Number }, st.PutReport)
	}
	if err == nil {
		out.BaseChecks, err = p.putBaseChecks(ctx, out.BaseChecks, before, d.State, output)
	}
	if err != nil {
		return err
	}
	events, err := mapping.Events(p.id, d.State, d.Events, p.now)
	if err != nil {
		return err
	}
	linkBoarded(events, out.Segments)
	if len(events) > 0 {
		appended, appendErr := st.AppendEvents(ctx, tx, p.id, events)
		if appendErr != nil {
			return appendErr
		}
		p.nextEventSeq = appended[len(appended)-1].Seq + 1
	}
	p.written, p.project = out, out.Project
	return nil
}

// recordDigests gives the build of entries that runs each check on a build's
// base among actions the digest of the check's command.
func recordDigests(entries []store.EntryRecord, actions []core.Action) {
	for _, a := range actions {
		c, ok := a.(core.RunBasicCheck)
		if !ok || !c.Base {
			continue
		}
		for _, e := range entries {
			if e.Build != nil && e.Build.StepKey == ids.IdempotencyKey(c.Key()) {
				e.Build.BaseCheckDigest = store.DigestCommand(c.Command)
			}
		}
	}
}

// branchLinks gives each of segments that is not written yet the link of its
// branch, read in the processing's transaction; the link of a project the
// lookup does not know is empty.
func (p *Processing) branchLinks(ctx context.Context, segments []store.SegmentRecord) error {
	for i := range segments {
		g := &segments[i]
		if g.Branch == "" || slices.ContainsFunc(p.written.Segments, func(w store.SegmentRecord) bool { return w.Number == g.Number }) {
			continue
		}
		link, err := p.proc.projects.BranchLink(ctx, p.tx, p.id, g.Branch)
		switch {
		case errors.Is(err, port.ErrNotFound):
			link = ""
		case err != nil:
			return fmt.Errorf("read the link of branch %s: %w", g.Branch, err)
		}
		g.BranchLink = link
	}
	return nil
}

// linkBoarded gives each boarded event of events the link its segment among
// segments holds.
func linkBoarded(events []train.Event, segments []store.SegmentRecord) {
	for i, e := range events {
		payload, ok := e.Payload.(train.BoardedPayload)
		if !ok || e.Segment == nil {
			continue
		}
		for _, g := range segments {
			if store.SegmentIDOf(g.Number) == e.Segment.ID {
				payload.BranchLink = g.BranchLink
			}
		}
		events[i].Payload = payload
	}
}

// putBaseChecks stores each result of the basic check on a base that after
// has and before lacks, with the digest the stored build on after's branch
// recorded for its check on that base and, for a failure, output as its
// summary, and returns checks with the stored results added. A result whose
// build recorded no digest is an error.
func (p *Processing) putBaseChecks(ctx context.Context, checks []store.BaseCheckRecord, before *core.State, after core.State,
	output string,
) ([]store.BaseCheckRecord, error) {
	for _, c := range after.BaseChecks {
		if before != nil && slices.ContainsFunc(before.BaseChecks, func(b core.BaseCheck) bool { return b.Base == c.Base }) {
			continue
		}
		i := slices.IndexFunc(p.written.Entries, func(e store.EntryRecord) bool {
			b := e.Build
			return e.Target == string(after.Branch.Name) && b != nil && b.OnBase && b.Base == train.Commit(c.Base) && b.BaseCheckDigest != ""
		})
		if i < 0 {
			return nil, fmt.Errorf("the result of the basic check on base %s has no build that recorded its command", c.Base)
		}
		r := store.BaseCheckRecord{
			Project: p.id, Base: train.Commit(c.Base), CommandDigest: p.written.Entries[i].Build.BaseCheckDigest, Passed: c.Passed,
			RecordedAt: p.now,
		}
		if !c.Passed {
			r.FailureSummary = output
		}
		stored, _, err := p.proc.store.PutBaseCheck(ctx, p.tx, r)
		if err != nil {
			return nil, err
		}
		checks = append(checks, stored)
	}
	return checks, nil
}

// putChanged calls put with each record of is that was does not hold as it
// is.
func putChanged[R any, K comparable](ctx context.Context, tx *gorm.DB, was, is []R, key func(R) K,
	put func(context.Context, *gorm.DB, R) error,
) error {
	stored := make(map[K]R, len(was))
	for _, r := range was {
		stored[key(r)] = r
	}
	for _, r := range is {
		if old, ok := stored[key(r)]; ok && reflect.DeepEqual(old, r) {
			continue
		}
		if err := put(ctx, tx, r); err != nil {
			return err
		}
	}
	return nil
}

// end stores the project's params, pause, sandbox condition and counters
// that changed, with the event counter as the appends left it, then opens
// and closes the periods the project's pause and the branches' states call
// for.
func (p *Processing) end(ctx context.Context) error {
	st, tx, was, is := p.proc.store, p.tx, p.loaded.Project, p.project
	var err error
	if !reflect.DeepEqual(was.Params, is.Params) {
		err = st.PutParams(ctx, tx, p.id, is.Params)
	}
	if err == nil && !was.PausedSince.Equal(is.PausedSince) {
		err = st.SetPaused(ctx, tx, p.id, is.PausedSince)
	}
	if err == nil && !reflect.DeepEqual(was.Sandbox, is.Sandbox) {
		err = st.SetSandbox(ctx, tx, p.id, is.Sandbox)
	}
	stored, counters := was.Counters, is.Counters
	stored.NextEventSeq, counters.NextEventSeq = p.nextEventSeq, p.nextEventSeq
	if err == nil && counters != stored {
		err = st.AdvanceCounters(ctx, tx, p.id, counters)
	}
	if err != nil {
		return err
	}
	return p.periods(ctx)
}

type periodKey struct {
	target string
	reason train.UnavailableReason
}

// periods keeps open a paused period of the project, with an empty target,
// while the project is paused, and on each branch a full period while its
// train holds MaxSegments segments, a broken period while it is broken and a
// missing period while it is missing, and closes the other open ones.
func (p *Processing) periods(ctx context.Context) error {
	open := make(map[periodKey]bool, len(p.open))
	for _, r := range p.open {
		open[periodKey{r.Target, r.Reason}] = true
	}
	keep := func(target string, reason train.UnavailableReason, want bool) error {
		var err error
		switch was := open[periodKey{target, reason}]; {
		case want && !was:
			_, _, err = p.proc.store.OpenPeriod(ctx, p.tx, store.PeriodRecord{Project: p.id, Target: target, Reason: reason, StartedAt: p.now})
		case !want && was:
			_, err = p.proc.store.ClosePeriod(ctx, p.tx, p.id, target, reason, p.now)
		}
		return err
	}
	if err := keep("", train.UnavailablePaused, !p.project.PausedSince.IsZero()); err != nil {
		return err
	}
	for _, s := range p.states {
		target, segments := string(s.Branch.Name), 0
		for _, g := range s.Segments {
			if onTrain(g.Status) {
				segments++
			}
		}
		for _, c := range []struct {
			reason train.UnavailableReason
			want   bool
		}{
			{train.UnavailableFull, segments >= s.Params.MaxSegments},
			{train.UnavailableBroken, s.Branch.Broken},
			{train.UnavailableMissing, s.Branch.Missing},
		} {
			if err := keep(target, c.reason, c.want); err != nil {
				return err
			}
		}
	}
	return nil
}

func onTrain(st core.SegmentStatus) bool {
	switch st {
	case core.SegmentAwaitingCheck, core.SegmentChecking, core.SegmentPassed, core.SegmentFailed:
		return true
	}
	return false
}

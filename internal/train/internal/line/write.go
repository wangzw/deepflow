package line

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/mapping"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// write stores the target, entry, segment and report records that differ
// from those written so far, in that order, then the results of the basic
// check on bases that d's state has and before lacks, and appends d's events.
// A build whose check on its base d starts holds the digest of that check's
// command; output is the output of the failed basic check d handled.
func (p *Processing) write(ctx context.Context, before *core.State, d core.Decision, output string) error {
	out, err := mapping.Records(p.written, p.states, p.now)
	if err != nil {
		return err
	}
	recordDigests(out.Entries, d.Actions)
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
// and closes the periods the branches' states call for.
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

// periods keeps a full period open on each branch whose train holds
// MaxSegments segments and a broken period on each broken branch, and closes
// the other open ones.
func (p *Processing) periods(ctx context.Context) error {
	open := make(map[periodKey]bool, len(p.open))
	for _, r := range p.open {
		open[periodKey{r.Target, r.Reason}] = true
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
		} {
			var err error
			switch was := open[periodKey{target, c.reason}]; {
			case c.want && !was:
				_, _, err = p.proc.store.OpenPeriod(ctx, p.tx, store.PeriodRecord{Project: p.id, Target: target, Reason: c.reason, StartedAt: p.now})
			case !c.want && was:
				_, err = p.proc.store.ClosePeriod(ctx, p.tx, p.id, target, c.reason, p.now)
			}
			if err != nil {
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

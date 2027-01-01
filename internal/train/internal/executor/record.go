package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// errStale reports a delivery whose action record is no longer the unfinished try it was made for.
var errStale = errors.New("executor: the action record is not the unfinished try delivered")

// Record writes in tx the action records of one decision on target of project, made at now: one for each of
// actions (two for a Cleanup with both fields), and one for each ref action the change from before to after calls
// for. A record's subject is what core.ActionSubject gives on before or, when before is nil because the target had
// no state yet, on after: the entries and segments the first decision's actions concern are those it created,
// which only after holds. A key with no record gets a new one, due at once; an unfinished record with the same
// content is left alone; a finished one is renewed under the project's next Seq, keeping its attempts, failures and
// back-off when it ended in a failure, and an observation of the target branch is due no sooner than the poll
// interval of after past the finish; a record with other content that cannot be renewed is left as it is and
// logged at error. When Record wrote a record, the executor is woken for project after tx commits. ctx and tx are
// those of the store's Transact; a core action type Record does not know is an error, as is any error of the store.
func (e *Executor) Record(ctx context.Context, tx *gorm.DB, project ids.ProjectID, target string,
	before, after *core.State, actions []core.Action, now time.Time,
) error {
	specs, err := decisionSpecs(before, after, actions, now)
	if err != nil || len(specs) == 0 {
		return err
	}
	keys := make([]ids.IdempotencyKey, len(specs))
	for i, s := range specs {
		keys[i] = s.key
	}
	stored, err := e.repo.Actions(ctx, tx, store.ActionFilter{Projects: []ids.ProjectID{project}, Keys: keys})
	if err != nil {
		return err
	}
	byKey := make(map[ids.IdempotencyKey]store.ActionRecord, len(stored))
	for _, r := range stored {
		byKey[r.Key] = r
	}
	wrote := false
	for _, s := range specs {
		r := store.ActionRecord{
			Project: project, Key: s.key, Kind: s.kind, Target: target, Entry: s.entry, Segment: s.segment,
			Payload: s.payload, CreatedAt: now,
		}
		var prev *store.ActionRecord
		if p, ok := byKey[s.key]; ok {
			prev = &p
			if s.kind == train.ActionReadTip && !p.FinishedAt.IsZero() {
				r.NextTryAt = p.FinishedAt.Add(stateOf(after).Params.PollInterval)
			}
		}
		var changed bool
		if r, changed, err = e.put(ctx, tx, r, prev); err != nil {
			return err
		}
		byKey[s.key] = r
		wrote = wrote || changed
	}
	if !wrote {
		return nil
	}
	return db.AfterCommit(ctx, func(ctx context.Context) { e.wake(ctx, project) })
}

func decisionSpecs(before, after *core.State, actions []core.Action, now time.Time) ([]spec, error) {
	subjects := stateOf(before)
	if before == nil {
		subjects = stateOf(after)
	}
	var specs []spec
	for _, a := range actions {
		encoded, err := encodeAction(a, stateOf(after), now)
		if err != nil {
			return nil, err
		}
		entry, segment := core.ActionSubject(subjects, a)
		for i := range encoded {
			encoded[i].entry, encoded[i].segment = int64(entry), int64(segment)
		}
		specs = append(specs, encoded...)
	}
	refs, err := refActions(before, after)
	if err != nil {
		return nil, err
	}
	return append(specs, refs...), nil
}

// put writes r, given prev, the project's record of r's key or nil, and returns the record as it stands after put
// and whether put wrote it. A renewal is due at r's NextTryAt or, when it keeps prev's failures, at prev's when that
// is later.
func (e *Executor) put(ctx context.Context, tx *gorm.DB, r store.ActionRecord, prev *store.ActionRecord) (store.ActionRecord, bool, error) {
	if prev == nil {
		return e.repo.AddAction(ctx, tx, r)
	}
	if r.Kind == train.ActionReplay && prev.Kind == train.ActionReplay {
		payload, err := committedAs(r.Payload, prev.Payload)
		if err != nil {
			return store.ActionRecord{}, false, err
		}
		r.Payload = payload
	}
	same := r.Kind == prev.Kind && r.Target == prev.Target && r.Entry == prev.Entry && r.Segment == prev.Segment
	unfinished := prev.FinishedAt.IsZero()
	if unfinished && same && bytes.Equal(r.Payload, prev.Payload) {
		return *prev, false, nil
	}
	if unfinished || !same {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "action record left as it is: the action emitted under its key differs",
			slog.String("project", string(r.Project)), slog.String("key", string(r.Key)), slog.String("kind", string(r.Kind)),
			slog.String("recorded_kind", string(prev.Kind)), slog.Bool("finished", !unfinished))
		return *prev, false, nil
	}
	keep := !prev.FirstFailedAt.IsZero()
	if keep && prev.NextTryAt.After(r.NextTryAt) {
		r.NextTryAt = prev.NextTryAt
	}
	renewed, err := e.repo.RenewAction(ctx, tx, r, keep)
	return renewed, err == nil, err
}

// finish returns the function that settles r, the record of the try that ended in o, in the transaction it is
// given: the record is finished at now with o's result and, when o failed, with the failure as tried keeps it. The
// function returns errStale, changing nothing, when the project's record of r's key is finished or has another Seq.
func (e *Executor) finish(r store.ActionRecord, o outcome, now time.Time) func(ctx context.Context, tx *gorm.DB) error {
	return func(ctx context.Context, tx *gorm.DB) error {
		stored, err := e.current(ctx, tx, r)
		if err != nil {
			return err
		}
		done := o.tried(stored, now)
		done.FinishedAt = now
		_, err = e.repo.UpdateAction(ctx, tx, done)
		return err
	}
}

// current returns the project's record of r's key as tx reads it, or errStale when that record is finished or has
// another Seq than r.
func (e *Executor) current(ctx context.Context, tx *gorm.DB, r store.ActionRecord) (store.ActionRecord, error) {
	got, err := e.repo.Actions(ctx, tx, store.ActionFilter{Projects: []ids.ProjectID{r.Project}, Keys: []ids.IdempotencyKey{r.Key}})
	if err != nil {
		return store.ActionRecord{}, err
	}
	if len(got) == 0 || got[0].Seq != r.Seq || !got[0].FinishedAt.IsZero() {
		return store.ActionRecord{}, fmt.Errorf("%w: %s action %q of project %s at Seq %d", errStale, r.Kind, r.Key, r.Project, r.Seq)
	}
	return got[0], nil
}

// refActions returns the ref actions the change from before, nil when the target had no state, to after calls
// for: holding a new or changed fixed segment, dropping the build ref of a segment that ended and the fixed ref of
// a boarding entry that ended with one, and sweeping the project's refs when a build starts.
func refActions(before, after *core.State) ([]spec, error) {
	was, is := stateOf(before), stateOf(after)
	entries := make(map[core.SequenceNumber]*core.BoardingEntry, len(was.Entries))
	builds := map[core.SegmentID]bool{}
	for i := range was.Entries {
		entries[was.Entries[i].Sequence] = &was.Entries[i]
		if b := was.Entries[i].Build; b != nil {
			builds[b.Segment] = true
		}
	}
	var specs []spec
	var err error
	add := func(key string, kind train.ActionKind, entry core.SequenceNumber, segment core.SegmentID, payload any) {
		var s spec
		if err == nil {
			s, err = newSpec(ids.IdempotencyKey(key), kind, payload)
			s.entry, s.segment = int64(entry), int64(segment)
			specs = append(specs, s)
		}
	}
	for i := range is.Entries {
		e, prev := &is.Entries[i], entries[is.Entries[i].Sequence]
		if e.Fix != nil && (prev == nil || prev.Fix == nil || prev.Fix.Tip != e.Fix.Tip) {
			add(fmt.Sprintf("hold/%d/%s", e.Sequence, e.Fix.Tip), train.ActionHoldRef, e.Sequence, 0,
				holdPayload{Entry: int64(e.Sequence), Commit: e.Fix.Tip})
		}
		if e.Fix != nil && entryEnded(e.Status) && (prev == nil || !entryEnded(prev.Status)) {
			add(fmt.Sprintf("drop/fixed/%d", e.Sequence), train.ActionDropRefs, e.Sequence, 0, refsPayload{Entry: int64(e.Sequence)})
		}
		if b := e.Build; b != nil && !builds[b.Segment] {
			add(fmt.Sprintf("sweep/build/%d", b.Segment), train.ActionSweepRefs, e.Sequence, b.Segment, refsPayload{Build: int64(b.Segment)})
		}
	}
	ended := make(map[core.SegmentID]bool, len(was.Segments))
	for _, g := range was.Segments {
		ended[g.ID] = segmentEnded(g.Status)
	}
	for _, g := range is.Segments {
		if segmentEnded(g.Status) && !ended[g.ID] {
			add(fmt.Sprintf("drop/build/%d", g.ID), train.ActionDropRefs, g.Entry, g.ID, refsPayload{Build: int64(g.ID)})
		}
	}
	if err != nil {
		return nil, err
	}
	return specs, nil
}

func stateOf(s *core.State) core.State {
	if s == nil {
		return core.State{}
	}
	return *s
}

func entryEnded(st core.EntryStatus) bool {
	return st == core.EntryLanded || st == core.EntryAlighted
}

func segmentEnded(st core.SegmentStatus) bool {
	return st == core.SegmentLanded || st == core.SegmentVoided
}

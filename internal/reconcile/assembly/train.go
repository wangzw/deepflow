package assembly

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/train"
)

// trainPageSize is the number of train events read per page.
const trainPageSize = 500

var _ reconcile.TrainSource = (*trainSource)(nil)

// trainSource is reconcile's TrainSource over the train's reads, one project
// of the lister at a time.
type trainSource struct {
	projects *projectLister
	train    train.Reader
	pageSize int
}

func newTrainSource(l *projectLister, r train.Reader) *trainSource {
	return &trainSource{projects: l, train: r, pageSize: trainPageSize}
}

func trainRefused(p ids.ProjectID, format string, args ...any) error {
	return fmt.Errorf("reconcile train adapter: project %s: "+format, append([]any{p}, args...)...)
}

var (
	entryStates = map[train.EntryState]reconcile.EntryState{
		train.EntryQueued: reconcile.EntryQueued, train.EntryBuilding: reconcile.EntryBuilding,
		train.EntryOnTrain: reconcile.EntryOnTrain, train.EntryAwaitingAnswer: reconcile.EntryAwaitingAnswer,
		train.EntryLanded: reconcile.EntryLanded, train.EntryAlighted: reconcile.EntryAlighted,
	}
	segmentStates = map[train.SegmentState]reconcile.SegmentState{
		train.SegmentAwaitingCheck: reconcile.SegmentAwaitingCheck, train.SegmentChecking: reconcile.SegmentChecking,
		train.SegmentPassed: reconcile.SegmentPassed, train.SegmentFailed: reconcile.SegmentFailed,
		train.SegmentLanded: reconcile.SegmentLanded, train.SegmentVoided: reconcile.SegmentVoided,
	}
	blockedSteps = map[train.ActionStage]reconcile.BlockedStep{
		train.StageBuild: reconcile.BlockedStepBuild, train.StageLand: reconcile.BlockedStepLand, train.StageOther: reconcile.BlockedStepOther,
	}
	blockedCauses = map[train.BlockedClass]reconcile.CauseKey{
		train.BlockedPlatformToken: reconcile.CausePlatformToken, train.BlockedPlatformRateLimit: reconcile.CausePlatformRateLimit,
		train.BlockedPlatformUnreadable: reconcile.CausePlatformUnreadable, train.BlockedSandboxBackend: reconcile.CauseSandboxBackend,
		train.BlockedSandboxCapacity: reconcile.CauseSandboxCapacity,
	}
)

// Facts reads in tx, for each confirmed project, the entries not ended, those
// ended whose step still runs and each unit's last ended one; the segments on
// the train; the build and check history of a project with a building entry
// or a checking segment; the blocked actions; and the periods a target was
// broken. A failing query's error is returned unchanged; a record that cannot
// be converted fails the read with an error naming the project and the record.
func (s *trainSource) Facts(ctx context.Context, tx *gorm.DB) (reconcile.TrainFacts, error) {
	projects, err := s.projects.list(ctx, tx)
	if err != nil {
		return reconcile.TrainFacts{}, err
	}
	var f reconcile.TrainFacts
	for _, p := range projects {
		if err := s.project(ctx, tx, p, &f); err != nil {
			return reconcile.TrainFacts{}, err
		}
	}
	return f, nil
}

func (s *trainSource) project(ctx context.Context, tx *gorm.DB, p ids.ProjectID, f *reconcile.TrainFacts) error {
	entries, err := s.train.RecentEntries(ctx, tx, p, time.Time{})
	if err != nil {
		return err
	}
	view, err := s.train.TrainView(ctx, tx, p)
	if err != nil {
		return err
	}
	blocked, err := s.train.BlockedActions(ctx, tx, p)
	if err != nil {
		return err
	}
	periods, err := s.train.UnavailablePeriods(ctx, tx, train.Filter{Project: p})
	if err != nil {
		return err
	}
	building := false
	for _, e := range entries {
		fact, ferr := entryFact(p, e)
		if ferr != nil {
			return ferr
		}
		building = building || fact.State == reconcile.EntryBuilding
		f.Entries = append(f.Entries, fact)
	}
	segments, err := segmentFacts(p, view)
	if err != nil {
		return err
	}
	checking := slices.ContainsFunc(segments, func(g reconcile.SegmentFact) bool { return g.State == reconcile.SegmentChecking })
	if building || checking {
		h, err := s.history(ctx, tx, p)
		if err != nil {
			return err
		}
		f.History = append(f.History, h)
	}
	f.Segments = append(f.Segments, segments...)
	for _, b := range blocked {
		fact, err := blockedFact(p, b)
		if err != nil {
			return err
		}
		f.Blocked = append(f.Blocked, fact)
	}
	for _, u := range periods {
		if u.Reason != train.UnavailableBroken {
			continue
		}
		switch {
		case u.Target == "":
			return trainRefused(p, "a broken period from %s names no target branch", u.Start)
		case u.Start.IsZero():
			return trainRefused(p, "a broken period of target %q has no start", u.Target)
		}
		fault := reconcile.BranchFaultFact{Project: p, Branch: u.Target, Start: u.Start}
		if !u.End.IsZero() {
			end := u.End
			fault.End = &end
		}
		f.BranchFaults = append(f.BranchFaults, fault)
	}
	return nil
}

func entryFact(p ids.ProjectID, e train.EntryView) (reconcile.TrainEntryFact, error) {
	self := trainObject(p, reconcile.ObjectTrainEntry, string(e.ID))
	state, ok := entryStates[e.State]
	switch {
	case !ok:
		return reconcile.TrainEntryFact{}, trainRefused(p, "entry %s: unknown state %q", e.ID, e.State)
	case e.StateSince.IsZero():
		return reconcile.TrainEntryFact{}, trainRefused(p, "entry %s: no time its state began", e.ID)
	case e.Held && e.HeldSince.IsZero():
		return reconcile.TrainEntryFact{}, trainRefused(p, "entry %s: held without a time", e.ID)
	}
	waits, err := trainWaits(p, self, e.Waits)
	if err != nil {
		return reconcile.TrainEntryFact{}, err
	}
	f := reconcile.TrainEntryFact{
		Object: self, Unit: e.Unit, Branch: e.Target, State: state, Since: e.StateSince, Urgent: e.Urgent, Held: e.Held, Waits: waits,
	}
	if e.Waiting != nil && e.Waiting.Kind == train.WaitingHead {
		f.Behind = e.Waiting.Behind
	}
	if e.Held {
		held := e.HeldSince
		f.HeldAt = &held
	}
	return f, nil
}

func segmentFacts(p ids.ProjectID, v train.TrainView) ([]reconcile.SegmentFact, error) {
	var out []reconcile.SegmentFact
	for _, b := range v.Branches {
		for _, g := range b.Train {
			self := trainObject(p, reconcile.ObjectMergeSegment, string(g.ID))
			state, ok := segmentStates[g.State]
			if !ok {
				return nil, trainRefused(p, "segment %s: unknown state %q", g.ID, g.State)
			}
			waits, err := trainWaits(p, self, g.Waits)
			if err != nil {
				return nil, err
			}
			f := reconcile.SegmentFact{Object: self, Entry: trainObject(p, reconcile.ObjectTrainEntry, string(g.Entry)), State: state, Waits: waits}
			for _, st := range g.States {
				if st.State == train.SegmentChecking {
					started := st.At
					f.CheckStartedAt = &started
				}
			}
			out = append(out, f)
		}
	}
	return out, nil
}

func (s *trainSource) history(ctx context.Context, tx *gorm.DB, p ids.ProjectID) (reconcile.ProjectHistory, error) {
	h := reconcile.ProjectHistory{Project: p}
	builds, err := s.train.BuildDurations(ctx, tx, train.Filter{Project: p})
	if err != nil {
		return reconcile.ProjectHistory{}, err
	}
	for _, d := range builds {
		if h.Build, err = appendDuration(p, h.Build, d.Segment, d.Start, d.End); err != nil {
			return reconcile.ProjectHistory{}, err
		}
	}
	checks, err := s.train.CheckDurations(ctx, tx, train.Filter{Project: p})
	if err != nil {
		return reconcile.ProjectHistory{}, err
	}
	for _, d := range checks {
		if h.Check, err = appendDuration(p, h.Check, d.Segment, d.Start, d.End); err != nil {
			return reconcile.ProjectHistory{}, err
		}
	}
	return h, nil
}

func appendDuration(p ids.ProjectID, to []time.Duration, segment train.SegmentID, start, end time.Time) ([]time.Duration, error) {
	if start.IsZero() || end.IsZero() || end.Before(start) {
		return nil, trainRefused(p, "segment %s: a duration without both ends in order", segment)
	}
	return append(to, end.Sub(start)), nil
}

func blockedFact(p ids.ProjectID, b train.BlockedAction) (reconcile.BlockedActionFact, error) {
	affected := trainObject(p, reconcile.ObjectProject, "")
	switch {
	case b.Entry != "":
		affected = trainObject(p, reconcile.ObjectTrainEntry, string(b.Entry))
	case b.Segment != "":
		affected = trainObject(p, reconcile.ObjectMergeSegment, string(b.Segment))
	}
	switch {
	case b.ID == "":
		return reconcile.BlockedActionFact{}, trainRefused(p, "a blocked action of kind %q has no identifier", b.Kind)
	case b.FirstFailedAt.IsZero():
		return reconcile.BlockedActionFact{}, trainRefused(p, "blocked action %s: no time it first failed", b.ID)
	}
	cause, err := blockedCause(p, b)
	if err != nil {
		return reconcile.BlockedActionFact{}, err
	}
	return reconcile.BlockedActionFact{
		Entry: affected, ID: b.ID, NeedsPlatform: b.Kind.UsesPlatform(), NeedsSandbox: b.Kind.UsesSandbox(),
		Step: blockedSteps[b.Kind.Stage()], FirstFailureAt: b.FirstFailedAt, LastError: b.LastError, Cause: cause,
	}, nil
}

// blockedCause gives the shared marker of the action's class, nil for a
// class with none. Of several credentials the first in name order is named.
func blockedCause(p ids.ProjectID, b train.BlockedAction) (*reconcile.CauseKey, error) {
	var key reconcile.CauseKey
	var err error
	switch b.Class {
	case train.BlockedOther:
		return nil, nil
	case train.BlockedProjectSandbox:
		key, err = reconcile.ProjectSandboxKey(p)
	case train.BlockedCredential:
		if len(b.Credentials) == 0 {
			return nil, trainRefused(p, "blocked action %s: a credential class without a credential name", b.ID)
		}
		key, err = reconcile.CredentialKey(slices.Min(b.Credentials))
	default:
		var ok bool
		if key, ok = blockedCauses[b.Class]; !ok {
			return nil, trainRefused(p, "blocked action %s: unknown class %q", b.ID, b.Class)
		}
	}
	if err != nil {
		return nil, trainRefused(p, "blocked action %s: %w", b.ID, err)
	}
	return &key, nil
}

func trainObject(p ids.ProjectID, kind reconcile.ObjectKind, id string) reconcile.Object {
	return reconcile.Object{Project: p, Kind: kind, ID: id}
}

// trainWaits converts the waits of waiter, an entry or a segment of project
// p. A wait of the target branch not existing or of the project sandbox
// being unusable points to nothing reconcile follows and is left out.
func trainWaits(p ids.ProjectID, waiter reconcile.Object, ws []train.Wait) ([]reconcile.WaitFact, error) {
	var out []reconcile.WaitFact
	for _, w := range ws {
		var t reconcile.WaitTarget
		detail := ""
		switch w.On {
		case train.WaitOnUnitAhead:
			t = reconcile.WaitTarget{Kind: reconcile.WaitTrainOrder, Object: itemObject(p, w.Unit)}
		case train.WaitOnDependency:
			t = reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: itemObject(p, w.Unit)}
			detail = "until " + string(w.Until)
		case train.WaitOnHeldInBase:
			t = reconcile.WaitTarget{Kind: reconcile.WaitTrainOrder, Object: itemObject(p, w.Unit)}
			detail = "held in the base"
		case train.WaitOnOwnUnit:
			t = reconcile.WaitTarget{Kind: reconcile.WaitOwnerUnit, Object: itemObject(p, w.Unit)}
		case train.WaitOnSegment:
			t = reconcile.WaitTarget{Kind: reconcile.WaitTrainSegment, Object: trainObject(p, reconcile.ObjectMergeSegment, string(w.Segment))}
		case train.WaitOnAction:
			t = reconcile.WaitTarget{Kind: reconcile.WaitAction, Object: trainObject(p, reconcile.ObjectAction, w.Action)}
		case train.WaitOnBuild:
			t = reconcile.WaitTarget{Kind: reconcile.WaitSegmentBuild, Object: waiter}
		case train.WaitOnCheck:
			t = reconcile.WaitTarget{Kind: reconcile.WaitMergeSegment, Object: waiter}
		case train.WaitOnCheckCapacity:
			t = reconcile.WaitTarget{Kind: reconcile.WaitCheckCapacity}
		case train.WaitOnTargetBroken:
			t = reconcile.WaitTarget{Kind: reconcile.WaitTargetBranchFault}
		case train.WaitOnPaused:
			t = reconcile.WaitTarget{Kind: reconcile.WaitUserPause}
		case train.WaitOnTargetMissing, train.WaitOnProjectSandbox:
			continue
		default:
			return nil, trainRefused(p, "%s %s: unknown wait %q", waiter.Kind, waiter.ID, w.On)
		}
		out = append(out, reconcile.WaitFact{Target: t, Since: w.Since, Detail: detail})
	}
	return out, nil
}

// Unprocessed reads in tx, for each confirmed project, the train's events
// after the project's position and returns the entries they concern, each
// once, in the order first read. An event of no entry lists nothing. A
// failing query's error is returned unchanged; a position above the event
// numbers, or a page that does not advance, fails the read naming the
// project.
func (s *trainSource) Unprocessed(ctx context.Context, tx *gorm.DB, positions reconcile.Positions) ([]reconcile.Object, error) {
	projects, err := s.projects.list(ctx, tx)
	if err != nil {
		return nil, err
	}
	var out []reconcile.Object
	seen := map[reconcile.Object]bool{}
	for _, p := range projects {
		position := positions[p]
		if position > math.MaxInt64 {
			return nil, trainRefused(p, "position %d is above the train's event numbers", position)
		}
		after := int64(position)
		for {
			page, err := s.train.ReadEvents(ctx, tx, p, after, s.pageSize)
			if err != nil {
				return nil, err
			}
			for _, e := range page {
				if e.Entry == nil {
					continue
				}
				if o := trainObject(p, reconcile.ObjectTrainEntry, string(e.Entry.ID)); !seen[o] {
					seen[o] = true
					out = append(out, o)
				}
			}
			if len(page) < s.pageSize {
				break
			}
			if last := page[len(page)-1].Seq; last > after {
				after = last
				continue
			}
			return nil, trainRefused(p, "a page of the events did not advance")
		}
	}
	return out, nil
}

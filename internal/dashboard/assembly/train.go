package assembly

import (
	"context"
	"errors"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/train"
)

// ownerBatch is the most identifiers train answers for in one call.
const ownerBatch = 1000

var (
	trainSegmentStates = map[train.SegmentState]dashboard.TrainItemState{
		train.SegmentAwaitingCheck: dashboard.TrainAwaitingCheck,
		train.SegmentChecking:      dashboard.TrainChecking,
		train.SegmentPassed:        dashboard.TrainPassed,
		train.SegmentFailed:        dashboard.TrainFailed,
	}
	trainEntryStates = map[train.EntryState]dashboard.TrainItemState{
		train.EntryQueued:         dashboard.TrainQueued,
		train.EntryBuilding:       dashboard.TrainBuilding,
		train.EntryAwaitingAnswer: dashboard.TrainAwaitingAnswer,
	}
	trainWaitingKinds = map[train.WaitingKind]dashboard.WaitKind{
		train.WaitingHead:          dashboard.WaitItem,
		train.WaitingTrainFull:     dashboard.WaitSegment,
		train.WaitingFailedSegment: dashboard.WaitSegment,
		train.WaitingTargetBroken:  dashboard.WaitTargetBroken,
		train.WaitingHeld:          dashboard.WaitHold,
		train.WaitingPaused:        dashboard.WaitUserPause,
		train.WaitingDependency:    dashboard.WaitItem,
		train.WaitingAnswer:        dashboard.WaitPending,
		train.WaitingBaseLanding:   dashboard.WaitItem,
	}
	trainWaitOns = map[train.WaitOn]dashboard.WaitKind{
		train.WaitOnUnitAhead:     dashboard.WaitItem,
		train.WaitOnDependency:    dashboard.WaitItem,
		train.WaitOnHeldInBase:    dashboard.WaitItem,
		train.WaitOnOwnUnit:       dashboard.WaitItem,
		train.WaitOnSegment:       dashboard.WaitSegment,
		train.WaitOnAction:        dashboard.WaitAction,
		train.WaitOnBuild:         dashboard.WaitTrainEntry,
		train.WaitOnCheck:         dashboard.WaitSegment,
		train.WaitOnCheckCapacity: dashboard.WaitCheckCapacity,
		train.WaitOnTargetBroken:  dashboard.WaitTargetBroken,
		train.WaitOnPaused:        dashboard.WaitUserPause,
	}
)

func trainFailure(op string, err error) error { return failure("train", op, err) }

func trainUnmapped(field string) error { return trainFailure("map "+field, errUnknownValue) }

type trainViews struct {
	reader   train.Reader
	projects dashboard.ProjectsPort
}

func newTrainTrain(r train.Reader, p external.Projects) dashboard.TrainTrain {
	return trainViews{reader: r, projects: newProjects(p)}
}

// Views returns the train of project, or of every project when project is
// empty, asking train once per project. The sandbox condition of a project
// stays out: it names directories and credentials.
func (a trainViews) Views(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.TrainProjectFact, error) {
	list := []ids.ProjectID{project}
	if project == "" {
		all, err := a.projects.Projects(ctx, tx)
		if err != nil {
			return nil, err
		}
		list = list[:0]
		for _, p := range all {
			list = append(list, p.ID)
		}
	}
	out := make([]dashboard.TrainProjectFact, 0, len(list))
	for _, id := range list {
		v, err := a.reader.TrainView(ctx, tx, id)
		if err != nil {
			return nil, trainFailure("read train", err)
		}
		fact, err := trainProject(id, v)
		if err != nil {
			return nil, err
		}
		out = append(out, fact)
	}
	return out, nil
}

func trainProject(project ids.ProjectID, v train.TrainView) (dashboard.TrainProjectFact, error) {
	fact := dashboard.TrainProjectFact{
		Project: project, Paused: v.Paused, PausedSince: timePtr(v.PausedSince),
		Branches: make([]dashboard.TrainBranchFact, 0, len(v.Branches)),
	}
	for _, b := range v.Branches {
		branch, err := trainBranch(project, b)
		if err != nil {
			return dashboard.TrainProjectFact{}, err
		}
		fact.Branches = append(fact.Branches, branch)
	}
	return fact, nil
}

func trainBranch(project ids.ProjectID, b train.BranchView) (dashboard.TrainBranchFact, error) {
	out := dashboard.TrainBranchFact{
		Target: b.Target, Broken: b.Broken, BrokenSince: timePtr(b.BrokenSince),
		Segments: make([]dashboard.TrainItemFact, 0, len(b.Train)),
		Queue:    make([]dashboard.TrainItemFact, 0, len(b.Entries)),
		Blockers: make([]dashboard.TrainBlockerFact, 0, len(b.Blockers)),
	}
	if b.LastLanded != nil {
		out.LastLanded = &dashboard.TrainLandingFact{Unit: b.LastLanded.Unit, At: b.LastLanded.At}
	}
	units := make(map[train.SegmentID]ids.ItemID, len(b.Train))
	for _, s := range b.Train {
		units[s.ID] = s.Unit
	}
	for _, s := range b.Train {
		state, ok := trainSegmentStates[s.State]
		if !ok {
			return dashboard.TrainBranchFact{}, trainUnmapped("segment state")
		}
		item := dashboard.TrainItemFact{Unit: s.Unit, State: state, Since: segmentSince(s), Urgent: s.Urgent, Waiting: segmentWait(project, s, units)}
		if s.CheckRequest != nil {
			item.CheckRequest = &dashboard.Ref{Text: s.CheckRequest.Ref, URL: s.CheckRequest.Link}
		}
		out.Segments = append(out.Segments, item)
	}
	for _, e := range b.Entries {
		// An entry on the train shows as its segment; train lists a landed or
		// alighted entry while a script step of it still runs, but it has
		// ended.
		switch e.State {
		case train.EntryOnTrain, train.EntryLanded, train.EntryAlighted:
			continue
		}
		state, ok := trainEntryStates[e.State]
		if !ok {
			return dashboard.TrainBranchFact{}, trainUnmapped("entry state")
		}
		item := dashboard.TrainItemFact{Unit: e.Unit, State: state, Since: e.StateSince, Urgent: e.Urgent}
		if e.Waiting != nil {
			item.Behind = e.Waiting.Behind
			w := entryWait(project, e, units)
			item.Waiting = &w
		}
		out.Queue = append(out.Queue, item)
	}
	for _, bl := range b.Blockers {
		out.Blockers = append(out.Blockers, dashboard.TrainBlockerFact{
			Unit: bl.Unit, Since: bl.Since, Segments: bl.SegmentsBehind, Entries: bl.EntriesBehind,
		})
	}
	return out, nil
}

// segmentSince is when the segment entered its present state, the zero time
// when train has no record of it.
func segmentSince(s train.SegmentView) (since time.Time) {
	for _, st := range s.States {
		if st.State == s.State {
			since = st.At
		}
	}
	return since
}

// trainItemRef is item id of project, nil for an empty id.
func trainItemRef(project ids.ProjectID, id ids.ItemID) *dashboard.WorkObjectRef {
	if id == "" {
		return nil
	}
	return &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: string(id), Project: project}}
}

// trainSegmentRef is segment id of project with the unit units gives it, nil
// for an empty id.
func trainSegmentRef(project ids.ProjectID, id train.SegmentID, units map[train.SegmentID]ids.ItemID) *dashboard.WorkObjectRef {
	if id == "" {
		return nil
	}
	return &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectSegment, ID: string(id), Project: project}, Item: units[id]}
}

// entryWait converts what a queued entry waits for. A kind train adds later
// becomes WaitOther, and so does the sandbox of the project, whose details
// are operations information. An entry awaiting an answer points to its own
// unit, and one behind a failed segment to the segment it waits for.
func entryWait(project ids.ProjectID, e train.EntryView, units map[train.SegmentID]ids.ItemID) dashboard.WorkWaitFact {
	w := e.Waiting
	out := dashboard.WorkWaitFact{Since: timePtr(w.Since)}
	switch w.Kind {
	case train.WaitingTargetMissing:
		out.Kind, out.Detail = dashboard.WaitOther, "target branch missing"
		return out
	case train.WaitingProjectSandbox:
		out.Kind, out.Detail = dashboard.WaitOther, "project unavailable"
		return out
	}
	kind, ok := trainWaitingKinds[w.Kind]
	if !ok {
		out.Kind, out.Detail = dashboard.WaitOther, "wait kind unknown"
		return out
	}
	out.Kind = kind
	switch w.Kind {
	case train.WaitingHead:
		out.Object = trainItemRef(project, w.Behind)
	case train.WaitingDependency:
		if len(e.UnmetDependencies) > 0 {
			d := e.UnmetDependencies[0]
			if out.Object = trainItemRef(project, d.Unit); out.Object != nil {
				out.Step = string(d.Until)
			}
		}
	case train.WaitingBaseLanding:
		if e.BaseWait != nil && len(e.BaseWait.HeldUnits) > 0 {
			out.Object = trainItemRef(project, e.BaseWait.HeldUnits[0])
		}
	case train.WaitingAnswer:
		out.Object = trainItemRef(project, e.Unit)
	case train.WaitingFailedSegment:
		if i := slices.IndexFunc(e.Waits, func(x train.Wait) bool { return x.On == train.WaitOnSegment }); i >= 0 {
			out.Object = trainSegmentRef(project, e.Waits[i].Segment, units)
		}
	}
	return out
}

// segmentWait converts the first thing segment s directly waits for, which
// train lists first as it does for the entry's summary, nil when s waits for
// nothing. A kind train adds later becomes WaitOther, and so do the missing
// target branch and the sandbox of the project.
func segmentWait(project ids.ProjectID, s train.SegmentView, units map[train.SegmentID]ids.ItemID) *dashboard.WorkWaitFact {
	if len(s.Waits) == 0 {
		return nil
	}
	w := s.Waits[0]
	out := &dashboard.WorkWaitFact{Since: timePtr(w.Since)}
	switch w.On {
	case train.WaitOnTargetMissing:
		out.Kind, out.Detail = dashboard.WaitOther, "target branch missing"
		return out
	case train.WaitOnProjectSandbox:
		out.Kind, out.Detail = dashboard.WaitOther, "project unavailable"
		return out
	}
	kind, ok := trainWaitOns[w.On]
	if !ok {
		out.Kind, out.Detail = dashboard.WaitOther, "wait kind unknown"
		return out
	}
	out.Kind = kind
	switch w.On {
	case train.WaitOnUnitAhead, train.WaitOnHeldInBase, train.WaitOnOwnUnit:
		out.Object = trainItemRef(project, w.Unit)
	case train.WaitOnDependency:
		if out.Object = trainItemRef(project, w.Unit); out.Object != nil {
			out.Step = string(w.Until)
		}
	case train.WaitOnSegment:
		out.Object = trainSegmentRef(project, w.Segment, units)
	case train.WaitOnCheck:
		out.Object = trainSegmentRef(project, s.ID, units)
	case train.WaitOnAction:
		if w.Action != "" {
			out.Object = &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectAction, ID: w.Action, Project: project}}
		}
	case train.WaitOnBuild:
		if s.Entry != "" {
			out.Object = &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectTrainEntry, ID: string(s.Entry), Project: project}, Item: s.Unit}
		}
	}
	return out
}

type trainOwners struct{ reader train.Reader }

func newTrainOwners(r train.Reader) dashboard.TrainOwners { return trainOwners{reader: r} }

// TrainOwners asks train for the entries and segments of project in batches
// of at most 1,000 identifiers. Train refuses a batch with an identifier that
// is no entry's or segment's, so such a batch is asked again one identifier at
// a time and the refused identifiers are left out.
func (a trainOwners) TrainOwners(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries, segments []string) (dashboard.TrainOwnerFacts, error) {
	var out dashboard.TrainOwnerFacts
	if project == "" {
		return out, nil
	}
	var err error
	out.Entries, err = ownersOf(entries, func(batch []train.EntryID) ([]dashboard.OwnerFact, error) {
		got, readErr := a.reader.EntriesByID(ctx, tx, project, batch)
		facts := make([]dashboard.OwnerFact, 0, len(got))
		for _, e := range got {
			facts = append(facts, dashboard.OwnerFact{ID: string(e.ID), Item: e.Unit})
		}
		return facts, readErr
	})
	if err != nil {
		return dashboard.TrainOwnerFacts{}, trainFailure("read entries", err)
	}
	out.Segments, err = ownersOf(segments, func(batch []train.SegmentID) ([]dashboard.OwnerFact, error) {
		got, readErr := a.reader.Segments(ctx, tx, project, batch)
		facts := make([]dashboard.OwnerFact, 0, len(got))
		for _, s := range got {
			facts = append(facts, dashboard.OwnerFact{ID: string(s.ID), Item: s.Unit})
		}
		return facts, readErr
	})
	if err != nil {
		return dashboard.TrainOwnerFacts{}, trainFailure("read segments", err)
	}
	return out, nil
}

// ownersOf asks fetch for the distinct non-empty identifiers of list, in
// order, and keeps the facts of the identifiers it asked for.
func ownersOf[T ~string](list []string, fetch func([]T) ([]dashboard.OwnerFact, error)) ([]dashboard.OwnerFact, error) {
	asked := slices.Compact(slices.Sorted(slices.Values(slices.DeleteFunc(slices.Clone(list), func(s string) bool { return s == "" }))))
	wanted := make(map[string]bool, len(asked))
	for _, id := range asked {
		wanted[id] = true
	}
	out := []dashboard.OwnerFact{}
	add := func(facts []dashboard.OwnerFact) {
		for _, f := range facts {
			if wanted[f.ID] {
				out = append(out, f)
			}
		}
	}
	for batch := range slices.Chunk(asked, ownerBatch) {
		typed := make([]T, len(batch))
		for i, id := range batch {
			typed[i] = T(id)
		}
		facts, err := fetch(typed)
		if err == nil {
			add(facts)
			continue
		}
		if !errors.Is(err, train.ErrInvalidRequest) {
			return nil, err
		}
		for _, id := range typed {
			facts, err := fetch([]T{id})
			switch {
			case err == nil:
				add(facts)
			case !errors.Is(err, train.ErrInvalidRequest):
				return nil, err
			}
		}
	}
	return out, nil
}

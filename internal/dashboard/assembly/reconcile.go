package assembly

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// reconcileWindow is the most record changes one read of the recent anomalies
// takes.
const reconcileWindow = 1000

// reconcileReads is what the adapters read of reconcile.
type reconcileReads interface {
	Current(ctx context.Context, tx *gorm.DB) (reconcile.CurrentAnomalies, error)
	WaitingUnits(ctx context.Context, tx *gorm.DB) (reconcile.WaitingUnits, error)
	RecordsSince(ctx context.Context, tx *gorm.DB, after reconcile.Position, limit int) (reconcile.RecordChanges, error)
	LastPosition(ctx context.Context, tx *gorm.DB) (reconcile.Position, error)
}

var (
	anomalySources = map[reconcile.Source]dashboard.AnomalySource{
		reconcile.SourceReconcile:   dashboard.AnomalyFromReconcile,
		reconcile.SourceStallRecord: dashboard.AnomalyFromEngine,
		reconcile.SourceStalledRun:  dashboard.AnomalyFromStalledRun,
	}
	reconcileObjectKinds = map[reconcile.ObjectKind]dashboard.ObjectKind{
		reconcile.ObjectItem:         dashboard.ObjectItem,
		reconcile.ObjectRun:          dashboard.ObjectRun,
		reconcile.ObjectSession:      dashboard.ObjectSession,
		reconcile.ObjectAction:       dashboard.ObjectAction,
		reconcile.ObjectTrainEntry:   dashboard.ObjectTrainEntry,
		reconcile.ObjectMergeSegment: dashboard.ObjectSegment,
		reconcile.ObjectSandbox:      dashboard.ObjectSandbox,
		reconcile.ObjectProject:      dashboard.ObjectProject,
		reconcile.ObjectQueueEntry:   dashboard.ObjectArchitectQueue,
		reconcile.ObjectReport:       "report",
		reconcile.ObjectRequirement:  "requirement",
		reconcile.ObjectTargetBranch: "target-branch",
		reconcile.ObjectService:      "service",
	}
	reconcileWaitKinds = map[reconcile.WaitTargetKind]dashboard.WaitKind{
		reconcile.WaitDependency:        dashboard.WaitItem,
		reconcile.WaitHoldCounterpart:   dashboard.WaitHold,
		reconcile.WaitTrainOrder:        dashboard.WaitItem,
		reconcile.WaitSessionQueue:      dashboard.WaitSession,
		reconcile.WaitUserAnswer:        dashboard.WaitPending,
		reconcile.WaitHoldOpen:          dashboard.WaitHold,
		reconcile.WaitUserPause:         dashboard.WaitUserPause,
		reconcile.WaitDispatchStopped:   dashboard.WaitDispatchStop,
		reconcile.WaitTimedResume:       dashboard.WaitScheduledResume,
		reconcile.WaitEngineerQuota:     dashboard.WaitEngineerQuota,
		reconcile.WaitTargetBranchFault: dashboard.WaitTargetBroken,
		reconcile.WaitRun:               dashboard.WaitRun,
		reconcile.WaitAction:            dashboard.WaitAction,
		reconcile.WaitMergeSegment:      dashboard.WaitSegment,
		reconcile.WaitChildItem:         dashboard.WaitItem,
		reconcile.WaitOwnEntry:          dashboard.WaitTrainEntry,
		reconcile.WaitOwnerUnit:         dashboard.WaitItem,
		reconcile.WaitTrainSegment:      dashboard.WaitSegment,
		reconcile.WaitSegmentBuild:      dashboard.WaitTrainEntry,
		reconcile.WaitCheckCapacity:     dashboard.WaitCheckCapacity,
		reconcile.WaitStallRecord:       dashboard.WaitStallRecord,
	}
	reconcileEndKinds = map[reconcile.EndKind]dashboard.WaitKind{
		reconcile.EndUserAnswer:        dashboard.WaitPending,
		reconcile.EndHoldOpen:          dashboard.WaitHold,
		reconcile.EndUserPause:         dashboard.WaitUserPause,
		reconcile.EndDispatchStopped:   dashboard.WaitDispatchStop,
		reconcile.EndTimedResume:       dashboard.WaitScheduledResume,
		reconcile.EndEngineerQuota:     dashboard.WaitEngineerQuota,
		reconcile.EndTargetBranchFault: dashboard.WaitTargetBroken,
		reconcile.EndRun:               dashboard.WaitRun,
		reconcile.EndAction:            dashboard.WaitAction,
		reconcile.EndSegmentBuild:      dashboard.WaitTrainEntry,
		reconcile.EndSegmentCheck:      dashboard.WaitSegment,
		reconcile.EndCheckCapacity:     dashboard.WaitCheckCapacity,
		reconcile.EndStallRecord:       dashboard.WaitStallRecord,
	}
)

func reconcileFailure(op string, err error) error { return failure("reconcile", op, err) }

// reconcileObject converts o. A sandbox loses its identifier; a project
// object without one takes its project, by which labels find the name.
func reconcileObject(o reconcile.Object) (dashboard.ObjectRef, error) {
	kind, ok := reconcileObjectKinds[o.Kind]
	if !ok {
		return dashboard.ObjectRef{}, reconcileUnmapped("object kind")
	}
	ref := dashboard.ObjectRef{Kind: kind, ID: o.ID, Project: o.Project}
	switch {
	case kind == dashboard.ObjectSandbox:
		ref.ID = ""
	case kind == dashboard.ObjectProject && ref.ID == "":
		ref.ID = string(o.Project)
	}
	return ref, nil
}

// anomalyKey is key as the page gets it: an argument that is a sandbox is
// replaced by a digest of it, the same for the same sandbox and different for
// different ones, so the key stays unique without naming the sandbox.
func anomalyKey(key reconcile.CauseKey, affected []reconcile.Affected) string {
	if !sandboxArgument(key, affected) {
		return string(key)
	}
	sum := sha256.Sum256([]byte(key.Argument()))
	return key.Name() + ":" + hex.EncodeToString(sum[:16])
}

// sandboxArgument reports whether key's argument is a sandbox: key is
// reconcile's key of an unrecorded sandbox, or its argument is the identifier
// of an affected sandbox.
func sandboxArgument(key reconcile.CauseKey, affected []reconcile.Affected) bool {
	arg := key.Argument()
	if arg == "" {
		return false
	}
	if k, err := reconcile.SandboxUnrecordedKey(ids.SandboxID(arg)); err == nil && k == key {
		return true
	}
	return slices.ContainsFunc(affected, func(af reconcile.Affected) bool {
		return af.Object.Kind == reconcile.ObjectSandbox && af.Object.ID == arg
	})
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// reconcileWait is the parts of a wait that the page's fact types share.
type reconcileWait struct {
	kind   dashboard.WaitKind
	object *dashboard.ObjectRef
	since  *time.Time
	until  *time.Time
	detail string
}

// waitParts converts a direct wait. A kind that the table does not know
// becomes WaitOther with a detail that names the kind only.
func waitParts(f reconcile.WaitFact) (reconcileWait, error) {
	w := reconcileWait{since: timePtr(f.Since)}
	kind, ok := reconcileWaitKinds[f.Target.Kind]
	if !ok {
		w.kind = dashboard.WaitOther
		w.detail = "wait kind " + f.Target.Kind.String()
		return w, nil
	}
	w.kind = kind
	switch {
	case f.Target.Kind == reconcile.WaitUserAnswer:
		if f.Target.Pending != "" {
			w.object = &dashboard.ObjectRef{Kind: dashboard.ObjectPending, ID: string(f.Target.Pending)}
		}
	case f.Target.Object.Kind != reconcile.ObjectKindUnknown:
		ref, err := reconcileObject(f.Target.Object)
		if err != nil {
			return reconcileWait{}, err
		}
		w.object = &ref
	}
	if f.Target.Kind == reconcile.WaitTimedResume {
		w.until = timePtr(f.Target.Until)
	}
	return w, nil
}

// endParts converts the end of a chain of waits. A kind that the table does
// not know, or a class that is not the one its kind belongs to, becomes
// WaitOther with a detail that names the kind or the class only.
func endParts(e reconcile.End) (reconcileWait, error) {
	w := reconcileWait{since: timePtr(e.Since)}
	kind, ok := reconcileEndKinds[e.Kind]
	switch {
	case !ok:
		w.kind, w.detail = dashboard.WaitOther, "end kind "+e.Kind.String()
		return w, nil
	case e.Class != e.Kind.Class():
		w.kind, w.detail = dashboard.WaitOther, "end class "+e.Class.String()
		return w, nil
	}
	w.kind = kind
	switch {
	case e.Kind == reconcile.EndUserAnswer:
		if e.Pending != "" {
			w.object = &dashboard.ObjectRef{Kind: dashboard.ObjectPending, ID: string(e.Pending)}
		}
	case e.Object.Kind != reconcile.ObjectKindUnknown:
		ref, err := reconcileObject(e.Object)
		if err != nil {
			return reconcileWait{}, err
		}
		w.object = &ref
	}
	if e.Kind == reconcile.EndTimedResume {
		w.until = timePtr(e.Until)
	}
	return w, nil
}

func (w reconcileWait) fact() dashboard.WaitFact {
	return dashboard.WaitFact{Kind: w.kind, Object: w.object, Since: w.since, Until: w.until, Detail: w.detail}
}

func (w reconcileWait) workFact() dashboard.WorkWaitFact {
	out := dashboard.WorkWaitFact{Kind: w.kind, Since: w.since, Until: w.until, Detail: w.detail}
	if w.object != nil {
		ref := &dashboard.WorkObjectRef{ObjectRef: *w.object}
		if ref.Kind == dashboard.ObjectSession {
			ref.Session = &dashboard.WorkSessionRef{ID: ids.SessionID(ref.ID)}
		}
		out.Object = ref
	}
	return out
}

type reconcileAnomalies struct{ reads reconcileReads }

func newAnomalies(r reconcileReads) dashboard.AnomaliesPort { return reconcileAnomalies{reads: r} }

// CurrentAnomalies lists what reconcile's last check found with the stall
// records composed in. The last error of an object goes into the fact and
// into no error text.
func (a reconcileAnomalies) CurrentAnomalies(ctx context.Context, tx *gorm.DB) (dashboard.AnomalyFacts, error) {
	cur, err := a.reads.Current(ctx, tx)
	if err != nil {
		return dashboard.AnomalyFacts{}, reconcileFailure("read current anomalies", err)
	}
	out := dashboard.AnomalyFacts{CheckedAt: cur.CheckedAt, Anomalies: make([]dashboard.AnomalyFact, 0, len(cur.Anomalies))}
	for _, an := range cur.Anomalies {
		source, ok := anomalySources[an.Source]
		if !ok {
			return dashboard.AnomalyFacts{}, reconcileUnmapped("source")
		}
		fact := dashboard.AnomalyFact{
			Key: anomalyKey(an.Key, an.Affected), Source: source, StopsDispatch: an.StopsDispatch, Since: an.Since,
			Affected: make([]dashboard.AffectedFact, 0, len(an.Affected)),
		}
		if an.Known != nil {
			fact.Known = &dashboard.KnownMark{Reason: an.Known.Reason, At: an.Known.At}
		}
		for _, af := range an.Affected {
			ref, err := reconcileObject(af.Object)
			if err != nil {
				return dashboard.AnomalyFacts{}, err
			}
			item := dashboard.AffectedFact{Object: ref, Since: timePtr(af.Since), LastError: af.LastError}
			for _, w := range af.Waiting {
				parts, err := waitParts(w)
				if err != nil {
					return dashboard.AnomalyFacts{}, err
				}
				item.Waiting = append(item.Waiting, parts.fact())
			}
			fact.Affected = append(fact.Affected, item)
		}
		out.Anomalies = append(out.Anomalies, fact)
	}
	return out, nil
}

type reconcileRecent struct{ reads reconcileReads }

func newRecentAnomalies(r reconcileReads) dashboard.RecentAnomaliesPort {
	return reconcileRecent{reads: r}
}

// RecentAnomalies returns the newest appearances and clearings of anomalies.
// Positions advance by one per change, so the newest n changes lie after
// position last-n; the window doubles until enough changes of the project
// are found, it reaches the first position or it holds 1,000 changes.
func (a reconcileRecent) RecentAnomalies(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]dashboard.AnomalyEventFact, error) {
	if limit <= 0 {
		return nil, nil
	}
	last, err := a.reads.LastPosition(ctx, tx)
	if err != nil {
		return nil, reconcileFailure("read last position", err)
	}
	window := min(uint64(limit), reconcileWindow)
	for {
		var after reconcile.Position
		if uint64(last) > window {
			after = last - reconcile.Position(window)
		}
		got, err := a.reads.RecordsSince(ctx, tx, after, int(min(window, reconcileWindow)))
		if err != nil {
			return nil, reconcileFailure("read records", err)
		}
		events, err := anomalyEvents(got.Changes, project)
		if err != nil {
			return nil, err
		}
		if len(events) >= limit || after == 0 || window >= reconcileWindow {
			return events[:min(limit, len(events))], nil
		}
		window = min(window*2, reconcileWindow)
	}
}

// anomalyEvents converts the changes, oldest first, to the events of project,
// newest first. First is the first affected object of the project the event
// is filed under, of any project when it is filed under none.
func anomalyEvents(changes []reconcile.RecordChange, project ids.ProjectID) ([]dashboard.AnomalyEventFact, error) {
	events := make([]dashboard.AnomalyEventFact, 0, len(changes))
	for _, c := range changes {
		eventProject, ok := recordProject(c.Record, project)
		if !ok {
			continue
		}
		fact := dashboard.AnomalyEventFact{
			ID: strconv.FormatUint(uint64(c.Pos), 10), Key: anomalyKey(c.Record.Key, c.Record.Affected), Project: eventProject,
		}
		switch c.Kind {
		case reconcile.RecordAppeared:
			fact.Kind, fact.At = dashboard.RecentAnomalyAppeared, c.Record.AppearedAt
		case reconcile.RecordCleared:
			if c.Record.ClearedAt == nil {
				return nil, reconcileUnmapped("cleared time")
			}
			fact.Kind, fact.At = dashboard.RecentAnomalyCleared, *c.Record.ClearedAt
		default:
			return nil, reconcileUnmapped("change kind")
		}
		if i := slices.IndexFunc(c.Record.Affected, func(af reconcile.Affected) bool {
			return eventProject == "" || af.Object.Project == eventProject
		}); i >= 0 {
			first, err := reconcileObject(c.Record.Affected[i].Object)
			if err != nil {
				return nil, err
			}
			fact.First = &first
		}
		events = append(events, fact)
	}
	slices.Reverse(events)
	return events, nil
}

// recordProject reports whether an anomaly counts for project, and the project
// the event is filed under. With project given, the anomaly counts when one of
// its affected objects belongs to project and is filed under project; with
// project empty, it counts and is filed under the first project among its
// affected objects. An anomaly none of whose objects has a project counts for
// every project and is filed under none.
func recordProject(r reconcile.Record, project ids.ProjectID) (ids.ProjectID, bool) {
	var first ids.ProjectID
	for _, af := range r.Affected {
		if af.Object.Project == "" {
			continue
		}
		if af.Object.Project == project {
			return project, true
		}
		if first == "" {
			first = af.Object.Project
		}
	}
	if project == "" {
		return first, true
	}
	return "", first == ""
}

type reconcileUnits struct{ reads reconcileReads }

func newUnitsReconcile(r reconcileReads) dashboard.UnitsReconcile { return reconcileUnits{reads: r} }

// Waiting lists what each waiting unit of project waits for, of every project
// when project is empty.
func (a reconcileUnits) Waiting(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.UnitWaitFacts, error) {
	got, err := a.reads.WaitingUnits(ctx, tx)
	if err != nil {
		return nil, reconcileFailure("read waiting units", err)
	}
	out := make([]dashboard.UnitWaitFacts, 0, len(got.Units))
	for _, u := range got.Units {
		if u.Unit.Kind != reconcile.ObjectItem || (project != "" && u.Unit.Project != project) {
			continue
		}
		fact := dashboard.UnitWaitFacts{Unit: ids.ItemID(u.Unit.ID), Via: slices.Clone(u.Via)}
		for _, d := range u.Direct {
			parts, err := waitParts(d)
			if err != nil {
				return nil, err
			}
			fact.Direct = append(fact.Direct, parts.workFact())
		}
		for _, e := range u.Ends {
			parts, err := endParts(e)
			if err != nil {
				return nil, err
			}
			fact.Ends = append(fact.Ends, parts.workFact())
		}
		out = append(out, fact)
	}
	return out, nil
}

// reconcileUnmapped is the failure of a reconcile value that a table does not
// know; its text names the field, never the value.
func reconcileUnmapped(field string) error {
	return failure("reconcile", "map "+field, errUnknownValue)
}

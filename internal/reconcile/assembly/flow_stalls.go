package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var objectKinds = map[flow.ObjectKind]reconcile.ObjectKind{
	flow.ObjectUnit:         reconcile.ObjectItem,
	flow.ObjectTask:         reconcile.ObjectItem,
	flow.ObjectReport:       reconcile.ObjectReport,
	flow.ObjectRequirement:  reconcile.ObjectRequirement,
	flow.ObjectProject:      reconcile.ObjectProject,
	flow.ObjectSession:      reconcile.ObjectSession,
	flow.ObjectRun:          reconcile.ObjectRun,
	flow.ObjectAction:       reconcile.ObjectAction,
	flow.ObjectTargetBranch: reconcile.ObjectTargetBranch,
	flow.ObjectService:      reconcile.ObjectService,
}

func objectOf(o flow.ObjectRef) (reconcile.Object, error) {
	kind, ok := objectKinds[o.Kind]
	if !ok {
		return reconcile.Object{}, fmt.Errorf("unknown object kind %q", o.Kind)
	}
	return reconcile.Object{Project: o.Project, Kind: kind, ID: o.ID}, nil
}

// dispatchMarker returns the shared marker of a reason that stops dispatch.
func dispatchMarker(r flow.DispatchStopReason) (reconcile.CauseKey, error) {
	key, err := reconcile.ParseCauseKey(string(r))
	if err != nil {
		return "", err
	}
	if !key.StopsDispatch() {
		return "", errors.New("not a marker that stops dispatch")
	}
	return key, nil
}

func stallFact(r flow.StallRecord) (reconcile.StallFact, error) {
	f, err := stallFactOf(r)
	if err != nil {
		return reconcile.StallFact{}, refused("stall record %s: %w", r.ID, err)
	}
	return f, nil
}

func stallFactOf(r flow.StallRecord) (reconcile.StallFact, error) {
	object, err := objectOf(r.Object)
	if err != nil {
		return reconcile.StallFact{}, err
	}
	if r.Since.IsZero() {
		return reconcile.StallFact{}, errors.New("no time it was written")
	}
	key, err := stallKey(r)
	if err != nil {
		return reconcile.StallFact{}, err
	}
	f := reconcile.StallFact{
		Key: key, Object: object, Since: r.Since, StopsDispatch: r.StopsDispatch, DeferredInput: r.Kind == flow.StallDeferredInput,
	}
	for _, a := range r.Affected {
		o, aerr := objectOf(a)
		if aerr != nil {
			return reconcile.StallFact{}, fmt.Errorf("affected: %w", aerr)
		}
		if !slices.ContainsFunc(f.Affected, func(x reconcile.Affected) bool { return x.Object == o }) {
			f.Affected = append(f.Affected, reconcile.Affected{Object: o, Since: r.Since})
		}
	}
	return f, nil
}

func stallKey(r flow.StallRecord) (reconcile.CauseKey, error) {
	switch r.Kind {
	case flow.StallRunSilent:
		return reconcile.RunSilentKey(r.Run)
	case flow.StallRunNotStopping:
		return reconcile.RunNotStoppingKey(r.Run)
	case flow.StallDispatchStop:
		return dispatchMarker(r.Reason)
	}
	arg := r.Object.ID
	switch r.Object.Kind {
	case flow.ObjectProject:
		arg = string(r.Object.Project)
	case flow.ObjectTargetBranch:
		arg = string(r.Object.Project) + ":" + r.Object.ID
	case flow.ObjectService:
		arg = "service"
	}
	return reconcile.StallKey(string(r.Kind), arg)
}

var _ reconcile.StallSource = (*stallSource)(nil)

// stallSource is reconcile's StallSource over flow's state queries.
type stallSource struct{ queries flow.StateQueries }

// newStallSource returns a stall source over q.
func newStallSource(q flow.StateQueries) *stallSource { return &stallSource{queries: q} }

// Stalls reads the stall records of every project and of the service level
// in tx. A failing query's error is returned unchanged; a record that cannot
// be converted fails the read with an error naming it.
func (s *stallSource) Stalls(ctx context.Context, tx *gorm.DB) ([]reconcile.StallFact, error) {
	records, err := s.queries.Stalls(ctx, tx, flow.StallQuery{ServiceLevel: true})
	if err != nil {
		return nil, err
	}
	return convertAll(records, stallFact)
}

var _ reconcile.StallSink = (*stallSink)(nil)

// stallSink is reconcile's StallSink over flow's stalled runs.
type stallSink struct{ runs flow.StalledRuns }

// newStallSink returns a stall sink over r.
func newStallSink(r flow.StalledRuns) *stallSink { return &stallSink{runs: r} }

// ProposeStall proposes run to flow as stalled in situation. A situation other
// than SituationNoOutput and SituationNotStopping is refused without calling
// flow; flow's error is returned unchanged.
func (s *stallSink) ProposeStall(ctx context.Context, run ids.RunID, situation reconcile.Situation) error {
	fs, err := flowSituation(situation)
	if err != nil {
		return err
	}
	return s.runs.ProposeStall(ctx, run, fs)
}

// ClearStall tells flow that situation of run has passed, refusing a
// situation as ProposeStall does; flow's error is returned unchanged.
func (s *stallSink) ClearStall(ctx context.Context, run ids.RunID, situation reconcile.Situation) error {
	fs, err := flowSituation(situation)
	if err != nil {
		return err
	}
	return s.runs.ClearStall(ctx, run, fs)
}

func flowSituation(s reconcile.Situation) (flow.Situation, error) {
	switch s {
	case reconcile.SituationNoOutput:
		return flow.SituationNoOutput, nil
	case reconcile.SituationNotStopping:
		return flow.SituationNotStopping, nil
	}
	return "", refused("situation %s is not one reconcile proposes", s)
}

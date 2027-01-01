package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/reconcile"
)

const (
	// anomalyNotPresent is the reason of a mark-known that finds no present
	// anomaly, whether the key names none or does not parse.
	anomalyNotPresent = "no present anomaly has this key"
	// invalidReason is the text of a reason reconcile refuses.
	invalidReason = "intake: invalid request: reason: blank, or longer than 2,000 bytes"
	// anomalyTailPage is the size of the pages AnomalyTail reads.
	anomalyTailPage = 1000
)

// reconcileAdapter implements intake's ports over reconcile.Service.
type reconcileAdapter struct{ svc reconcile.Service }

func newReconcileControls(s reconcile.Service) intake.ReconcileControls {
	return reconcileAdapter{svc: s}
}

func newDigestAnomalies(s reconcile.Service) intake.DigestAnomalies { return reconcileAdapter{svc: s} }

func newQueryReconcileOverview(s reconcile.Service) intake.QueryReconcileOverview {
	return reconcileAdapter{svc: s}
}

func (a reconcileAdapter) MarkKnown(ctx context.Context, anomaly, reason string) (intake.ControlReply, error) {
	res, err := a.svc.MarkKnown(ctx, reconcile.CauseKey(anomaly), reason)
	switch {
	case errors.Is(err, reconcile.ErrInvalidCauseKey):
		return intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: anomalyNotPresent}, nil
	case errors.Is(err, reconcile.ErrInvalidReason):
		return intake.ControlReply{}, &adapterError{text: invalidReason, errs: []error{intake.ErrInvalidRequest, err}}
	case err != nil:
		return intake.ControlReply{}, failure("reconcile", "mark known", err)
	}
	switch res.Outcome {
	case reconcile.MarkedKnown, reconcile.ReasonUpdated:
		return intake.ControlReply{Outcome: intake.ControlApplied}, nil
	case reconcile.NoSuchAnomaly:
		return intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: anomalyNotPresent}, nil
	}
	return intake.ControlReply{}, failure("reconcile", "mark known", fmt.Errorf("outcome %s", res.Outcome))
}

// AnomalyTail reads every record change, since reconcile.Service has no read
// of the last position.
func (a reconcileAdapter) AnomalyTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	var last reconcile.Position
	for {
		page, err := a.svc.RecordsSince(ctx, tx, last, anomalyTailPage)
		if err != nil {
			return 0, failure("reconcile", "read record changes", err)
		}
		if page.Last <= last {
			return uint64(last), nil
		}
		last = page.Last
	}
}

func (a reconcileAdapter) AnomalyChanges(ctx context.Context, tx *gorm.DB, after, upTo uint64, limit int) ([]intake.AnomalyChange, error) {
	var out []intake.AnomalyChange
	for pos := reconcile.Position(after); len(out) < limit && uint64(pos) < upTo; {
		page, err := a.svc.RecordsSince(ctx, tx, pos, limit-len(out))
		if err != nil {
			return nil, failure("reconcile", "read record changes", err)
		}
		for _, c := range page.Changes {
			if uint64(c.Pos) > upTo || len(out) == limit {
				return out, nil
			}
			kind := intake.AnomalyAppeared
			switch c.Kind {
			case reconcile.RecordAppeared:
			case reconcile.RecordCleared:
				kind = intake.AnomalyCleared
			default:
				return nil, failure("reconcile", "read record changes", fmt.Errorf("change %d of kind %s", c.Pos, c.Kind))
			}
			out = append(out, intake.AnomalyChange{
				Pos: uint64(c.Pos), Kind: kind, Key: c.Record.Key.String(),
				Projects: anomalyProjects(c.Record.Affected),
				Title:    anomalyTitle(c.Record.Key, c.Record.Affected),
				Present:  c.Record.ClearedAt == nil,
			})
		}
		if page.Last <= pos {
			break
		}
		pos = page.Last
	}
	return out, nil
}

// Anomalies keeps, for a project, the anomalies touching it and those
// touching no project, as the digest does.
func (a reconcileAdapter) Anomalies(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]intake.QueryAnomaly, int, error) {
	cur, err := a.svc.Current(ctx, tx)
	if err != nil {
		return nil, 0, failure("reconcile", "read current anomalies", err)
	}
	var out []intake.QueryAnomaly
	total := 0
	for _, an := range cur.Anomalies {
		if projects := anomalyProjects(an.Affected); project != "" && len(projects) > 0 && !slices.Contains(projects, project) {
			continue
		}
		if total++; len(out) >= limit {
			continue
		}
		affected := make([]string, len(an.Affected))
		for i, x := range an.Affected {
			affected[i] = objectText(x.Object)
		}
		out = append(out, intake.QueryAnomaly{
			Key: an.Key.String(), Summary: anomalyTitle(an.Key, an.Affected), Since: an.Since,
			StopsDispatch: an.StopsDispatch, Affected: affected,
		})
	}
	return out, total, nil
}

func (a reconcileAdapter) WaitingUnits(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]intake.QueryWaitingUnit, int, error) {
	w, err := a.svc.WaitingUnits(ctx, tx)
	if err != nil {
		return nil, 0, failure("reconcile", "read waiting units", err)
	}
	var out []intake.QueryWaitingUnit
	total := 0
	for _, u := range w.Units {
		if project != "" && u.Unit.Project != project {
			continue
		}
		if total++; len(out) >= limit {
			continue
		}
		waits := make([]string, 0, len(u.Direct)+len(u.Ends))
		for _, d := range u.Direct {
			waits = append(waits, waitText(d.Target.Kind.String(), d.Target.Object, d.Target.Pending, d.Target.Until))
		}
		for _, e := range u.Ends {
			waits = append(waits, "end "+e.Class.String()+" "+waitText(e.Kind.String(), e.Object, e.Pending, e.Until))
		}
		out = append(out, intake.QueryWaitingUnit{Unit: ids.ItemID(u.Unit.ID), Project: u.Unit.Project, Waits: waits})
	}
	return out, total, nil
}

// anomalyProjects returns the distinct non-empty projects of affected, in
// the order they first appear.
func anomalyProjects(affected []reconcile.Affected) []ids.ProjectID {
	var out []ids.ProjectID
	for _, x := range affected {
		if p := x.Object.Project; p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// anomalyTitle leaves out LastError, which may hold a lower module's text.
func anomalyTitle(key reconcile.CauseKey, affected []reconcile.Affected) string {
	return fmt.Sprintf("%s (%d affected)", key, len(affected))
}

func objectText(o reconcile.Object) string { return o.Kind.String() + ":" + o.ID }

// waitText names what a wait or an end waits for by its kind and the fields
// that kind sets; it leaves out the free text Detail.
func waitText(kind string, o reconcile.Object, pending ids.PendingID, until time.Time) string {
	parts := []string{kind}
	if o.ID != "" {
		parts = append(parts, objectText(o))
	}
	if pending != "" {
		parts = append(parts, "pending:"+string(pending))
	}
	if !until.IsZero() {
		parts = append(parts, "until "+until.UTC().Format(time.RFC3339))
	}
	return strings.Join(parts, " ")
}

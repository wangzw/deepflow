package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

// wantFailure checks that err has exactly text and still reaches cause.
func wantFailure(t *testing.T, what string, err, cause error, text string) {
	t.Helper()
	if err == nil || err.Error() != text || !errors.Is(err, cause) {
		t.Errorf("%s: error %v; want %q reaching the cause", what, err, text)
	}
}

// pagedRecords serves RecordsSince from changes, at most page per call
// whatever the limit, and records the transactions it was given.
type pagedRecords struct {
	*reconciletest.FakeService
	changes []reconcile.RecordChange
	page    int
	calls   int
	txs     []*gorm.DB
}

func (p *pagedRecords) RecordsSince(_ context.Context, tx *gorm.DB, after reconcile.Position, limit int) (reconcile.RecordChanges, error) {
	p.calls++
	p.txs = append(p.txs, tx)
	out := reconcile.RecordChanges{Last: after}
	for _, c := range p.changes {
		if c.Pos > after && len(out.Changes) < min(limit, p.page) {
			out.Changes = append(out.Changes, c)
			out.Last = c.Pos
		}
	}
	return out, nil
}

func item(project ids.ProjectID) reconcile.Affected {
	return reconcile.Affected{Object: reconcile.Object{Project: project, Kind: reconcile.ObjectItem, ID: string(ids.New[ids.ItemID]())}}
}

func sandbox() reconcile.Affected {
	return reconcile.Affected{Object: reconcile.Object{Kind: reconcile.ObjectSandbox, ID: string(ids.New[ids.SandboxID]())}}
}

// TestReconcileMarkKnownAdapter checks each outcome of reconcile's MarkKnown
// and both refusals, and that the key and the reason reach reconcile byte
// for byte.
func TestReconcileMarkKnownAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	const anomaly, reason = "run-silent:01J00000000000000000000000", "  known: the build is slow.\n"
	cause := errors.New("reconcile: store: /var/lib/deepflow/state.db: database is locked")
	run := func(res reconcile.MarkKnownResult, err error) (intake.ControlReply, error) {
		t.Helper()
		f := &reconciletest.FakeService{MarkKnownResult: res, MarkKnownErr: err}
		reply, rerr := newReconcileControls(f).MarkKnown(ctx, anomaly, reason)
		calls := f.Calls()
		if len(calls) != 1 || calls[0].Method != "MarkKnown" || calls[0].Key != reconcile.CauseKey(anomaly) || calls[0].Reason != reason {
			t.Errorf("reconcile got %+v; want one MarkKnown of %q with %q", calls, anomaly, reason)
		}
		return reply, rerr
	}

	for _, o := range []reconcile.MarkKnownOutcome{reconcile.MarkedKnown, reconcile.ReasonUpdated} {
		reply, err := run(reconcile.MarkKnownResult{Applied: true, Outcome: o}, nil)
		if err != nil || reply != (intake.ControlReply{Outcome: intake.ControlApplied}) {
			t.Errorf("%s: reply %+v, %v; want applied", o, reply, err)
		}
	}
	absent, err := run(reconcile.MarkKnownResult{Outcome: reconcile.NoSuchAnomaly}, nil)
	if err != nil || absent.Outcome != intake.ControlNotApplied || strings.TrimSpace(absent.Reason) == "" {
		t.Errorf("no such anomaly: reply %+v, %v; want not applied with a reason", absent, err)
	}
	badKey := fmt.Errorf("%w: %q has no known name", reconcile.ErrInvalidCauseKey, anomaly)
	if reply, kerr := run(reconcile.MarkKnownResult{}, badKey); kerr != nil || reply != absent {
		t.Errorf("invalid key: reply %+v, %v; want %+v", reply, kerr, absent)
	}

	badReason := fmt.Errorf("%w: reason of 2001 bytes from /var/lib/deepflow", reconcile.ErrInvalidReason)
	_, err = run(reconcile.MarkKnownResult{}, badReason)
	if !errors.Is(err, intake.ErrInvalidRequest) || !errors.Is(err, reconcile.ErrInvalidReason) || strings.Contains(err.Error(), "/var/lib") {
		t.Errorf("invalid reason: error %v; want intake's invalid request without reconcile's text", err)
	}
	_, err = run(reconcile.MarkKnownResult{}, cause)
	wantFailure(t, "failure", err, cause, "intake: reconcile: mark known")
	if reply, err := run(reconcile.MarkKnownResult{}, nil); err == nil {
		t.Errorf("unknown outcome: reply %+v; want an error", reply)
	}
}

// TestAnomalyTailAdapter checks that the tail is reconcile's last position,
// read once in the caller's transaction without reading any record change,
// and that a failure of the read is classed.
func TestAnomalyTailAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	tx := &gorm.DB{}
	svc := &reconciletest.FakeService{LastPositionResult: 7, RecordsSinceErr: errors.New("RecordsSince must not be read")}
	tail, err := newDigestAnomalies(svc).AnomalyTail(ctx, tx)
	if tail != 7 || err != nil {
		t.Errorf("AnomalyTail = %d, %v; want 7", tail, err)
	}
	if calls := svc.Calls(); len(calls) != 1 || calls[0].Method != "LastPosition" || calls[0].TxNil {
		t.Errorf("reconcile got %+v; want one LastPosition in the caller's transaction", calls)
	}

	cause := errors.New("reconcile: store: disk I/O error at /var/lib/deepflow")
	_, err = newDigestAnomalies(&reconciletest.FakeService{LastPositionErr: cause}).AnomalyTail(ctx, tx)
	wantFailure(t, "AnomalyTail", err, cause, "intake: reconcile: read last position")
}

// TestDigestAnomaliesAdapter checks the range and the limit of the changes
// range and the limit of the changes, and what each change shows.
func TestDigestAnomaliesAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	tx := &gorm.DB{}
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	const leak = "/home/u/secret: driver said no"
	at := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	touched := item(p1)
	touched.LastError = leak
	cleared := reconcile.Record{Key: "run-silent:r1", Affected: []reconcile.Affected{touched, item(p1), item(p2)}, AppearedPos: 1, ClearedPos: 4, ClearedAt: &at}
	service := reconcile.Record{Key: reconcile.CausePlatformToken, AppearedPos: 2}
	unowned := reconcile.Record{Key: "sandbox-unrecorded:s1", Affected: []reconcile.Affected{sandbox()}, AppearedPos: 3}
	changes := []reconcile.RecordChange{
		{Pos: 1, Kind: reconcile.RecordAppeared, Record: cleared},
		{Pos: 2, Kind: reconcile.RecordAppeared, Record: service},
		{Pos: 3, Kind: reconcile.RecordAppeared, Record: unowned},
		{Pos: 4, Kind: reconcile.RecordCleared, Record: cleared},
	}
	for pos := reconcile.Position(5); pos <= 7; pos++ {
		r := reconcile.Record{Key: reconcile.CauseKey(fmt.Sprintf("never-met:d%d", pos)), Affected: []reconcile.Affected{item(p2)}, AppearedPos: pos}
		changes = append(changes, reconcile.RecordChange{Pos: pos, Kind: reconcile.RecordAppeared, Record: r})
	}
	src := &pagedRecords{FakeService: &reconciletest.FakeService{}, changes: changes, page: 2}
	a := newDigestAnomalies(src)

	positions := func(cs []intake.AnomalyChange) []uint64 {
		var out []uint64
		for _, c := range cs {
			out = append(out, c.Pos)
		}
		return out
	}
	got, err := a.AnomalyChanges(ctx, tx, 1, 5, 10)
	if err != nil || !reflect.DeepEqual(positions(got), []uint64{2, 3, 4, 5}) {
		t.Errorf("AnomalyChanges(1, 5, 10) = %v, %v; want 2 to 5", positions(got), err)
	}
	got, err = a.AnomalyChanges(ctx, tx, 0, 7, 3)
	if err != nil || !reflect.DeepEqual(positions(got), []uint64{1, 2, 3}) {
		t.Fatalf("AnomalyChanges(0, 7, 3) = %v, %v; want 1 to 3", positions(got), err)
	}
	first := got[0]
	if first.Kind != intake.AnomalyAppeared || first.Key != "run-silent:r1" || first.Present ||
		!reflect.DeepEqual(first.Projects, []ids.ProjectID{p1, p2}) ||
		!strings.Contains(first.Title, "run-silent:r1") || !strings.Contains(first.Title, "3") || strings.Contains(first.Title, leak) {
		t.Errorf("change 1 = %+v; want appeared, not present, projects %s and %s, title with key and count only", first, p1, p2)
	}
	if got[1].Key != string(reconcile.CausePlatformToken) || !got[1].Present || len(got[1].Projects) != 0 || len(got[2].Projects) != 0 {
		t.Errorf("changes 2 and 3 = %+v, %+v; want present anomalies without projects", got[1], got[2])
	}
	if got, _ := a.AnomalyChanges(ctx, tx, 3, 4, 10); len(got) != 1 || got[0].Kind != intake.AnomalyCleared || got[0].Present {
		t.Errorf("AnomalyChanges(3, 4, 10) = %+v; want the clearing", got)
	}
	for _, used := range src.txs {
		if used != tx {
			t.Errorf("RecordsSince read in %p, want the caller's transaction %p", used, tx)
		}
	}

	cause := errors.New("reconcile: store: disk I/O error at /var/lib/deepflow")
	failing := newDigestAnomalies(&reconciletest.FakeService{RecordsSinceErr: cause})
	_, err = failing.AnomalyChanges(ctx, tx, 0, 7, 3)
	wantFailure(t, "AnomalyChanges", err, cause, "intake: reconcile: read record changes")
}

// TestReconcileOverviewAdapter checks the project filter of the anomalies and
// the waiting units, the limit and the total, and what each entry shows.
func TestReconcileOverviewAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	tx := &gorm.DB{}
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	since := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	own := item(p1)
	own.LastError = "/home/u/secret: driver said no"
	anomalies := []reconcile.Anomaly{
		{Key: "item-unexplained:i1", StopsDispatch: true, Affected: []reconcile.Affected{own}, Since: since},
		{Key: "never-met:d2", Affected: []reconcile.Affected{item(p2)}},
		{Key: "sandbox-unrecorded:s3", Affected: []reconcile.Affected{sandbox()}},
		{Key: reconcile.CausePlatformToken},
		{Key: "wait-cycle:c5", Affected: []reconcile.Affected{item(p2), item(p1)}},
	}
	f := &reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: anomalies}}
	a := newQueryReconcileOverview(f)
	keys := func(as []intake.QueryAnomaly) []string {
		var out []string
		for _, x := range as {
			out = append(out, x.Key)
		}
		return out
	}

	got, total, err := a.Anomalies(ctx, tx, p1, 10)
	want := []string{"item-unexplained:i1", "sandbox-unrecorded:s3", "platform-token", "wait-cycle:c5"}
	if err != nil || total != 4 || !reflect.DeepEqual(keys(got), want) {
		t.Fatalf("Anomalies(p1) = %v, %d, %v; want %v, 4", keys(got), total, err, want)
	}
	if x := got[0]; !x.StopsDispatch || !x.Since.Equal(since) || !strings.Contains(x.Summary, "item-unexplained:i1") ||
		strings.Contains(x.Summary, "secret") || !reflect.DeepEqual(x.Affected, []string{"item:" + own.Object.ID}) {
		t.Errorf("anomaly = %+v; want the key and count as summary, its object as affected", x)
	}
	if got, total, err = a.Anomalies(ctx, tx, "", 10); err != nil || total != 5 || len(got) != 5 {
		t.Errorf("Anomalies of every project = %d entries, %d, %v; want 5, 5", len(got), total, err)
	}
	if got, total, err = a.Anomalies(ctx, tx, p1, 2); err != nil || total != 4 || !reflect.DeepEqual(keys(got), want[:2]) {
		t.Errorf("Anomalies(p1, 2) = %v, %d, %v; want %v, 4", keys(got), total, err, want[:2])
	}

	dep, pending := ids.New[ids.ItemID](), ids.New[ids.PendingID]()
	until := time.Date(2027, 1, 2, 8, 0, 0, 0, time.UTC)
	u1, u2, u3 := ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	unit := func(id ids.ItemID, project ids.ProjectID) reconcile.Object {
		return reconcile.Object{Project: project, Kind: reconcile.ObjectItem, ID: string(id)}
	}
	f.WaitingUnitsResult = reconcile.WaitingUnits{Units: []reconcile.WaitingUnit{
		{
			Unit: unit(u1, p1),
			Direct: []reconcile.WaitFact{
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: unit(dep, p1)}, Detail: "from flow"},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitUserAnswer, Pending: pending}},
			},
			Ends: []reconcile.End{{Class: reconcile.Indefinite, Kind: reconcile.EndUserAnswer, Pending: pending}},
		},
		{Unit: unit(u2, p2), Direct: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitHoldOpen}}}},
		{Unit: unit(u3, p1), Direct: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitTimedResume, Until: until}}}},
	}}
	units, total, err := a.WaitingUnits(ctx, tx, p1, 10)
	wantUnits := []intake.QueryWaitingUnit{
		{Unit: u1, Project: p1, Waits: []string{"dependency item:" + string(dep), "user-answer pending:" + string(pending), "end indefinite user-answer pending:" + string(pending)}},
		{Unit: u3, Project: p1, Waits: []string{"timed-resume until 2027-01-02T08:00:00Z"}},
	}
	if err != nil || total != 2 || !reflect.DeepEqual(units, wantUnits) {
		t.Errorf("WaitingUnits(p1) = %+v, %d, %v; want %+v, 2", units, total, err, wantUnits)
	}
	if units, total, err = a.WaitingUnits(ctx, tx, "", 1); err != nil || total != 3 || len(units) != 1 || units[0].Unit != u1 {
		t.Errorf("WaitingUnits of every project, 1 = %+v, %d, %v; want %s, 3", units, total, err, u1)
	}
	for _, c := range f.Calls() {
		if c.TxNil {
			t.Errorf("%s read without the caller's transaction", c.Method)
		}
	}

	cause := errors.New("reconcile: store: disk I/O error at /var/lib/deepflow")
	failing := newQueryReconcileOverview(&reconciletest.FakeService{CurrentErr: cause, WaitingUnitsErr: cause})
	_, _, err = failing.Anomalies(ctx, tx, p1, 10)
	wantFailure(t, "Anomalies", err, cause, "intake: reconcile: read current anomalies")
	_, _, err = failing.WaitingUnits(ctx, tx, p1, 10)
	wantFailure(t, "WaitingUnits", err, cause, "intake: reconcile: read waiting units")
}

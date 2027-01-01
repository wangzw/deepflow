package store

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// TestDecodersMatchStoreReads checks that the exported decoders read the rows
// the write path stored as Records, WaitingUnits and Periods return them, and
// that a finding row is not read as a waiting unit.
func TestDecodersMatchStoreReads(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	credA, credB := key(reconcile.CredentialKey("a")), key(reconcile.CredentialKey("b"))
	silent := key(reconcile.RunSilentKey("r1"))
	cycleKey, cycleAffected := cycle(t, 5)
	rich := reconcile.Anomaly{Key: credA, Source: reconcile.SourceReconcile, Affected: sampleAffected(), Since: at(1)}
	unit := reconcile.WaitingUnit{
		Unit:   item("u1"),
		Direct: everyWait()[:2],
		Ends: []reconcile.End{
			{Class: reconcile.Indefinite, Kind: reconcile.EndUserAnswer, Pending: "pending-1", Since: at(3)},
			{Class: reconcile.Progressing, Kind: reconcile.EndTimedResume, Until: at(90), Since: at(4)},
			{Class: reconcile.AlreadyAnomaly, Kind: reconcile.EndRun, Object: run("r1"), Since: at(5)},
		},
		Via: []ids.ItemID{"v1", "v2"},
	}
	f.save(t, CheckResult{
		At: at(10),
		Found: []reconcile.Anomaly{
			rich,
			finding(credB, 2, item("b")),
			{Key: cycleKey, Source: reconcile.SourceReconcile, Affected: cycleAffected, Since: at(0)},
		},
		Stalls:  []reconcile.StallFact{{Key: silent, Object: run("r1"), Since: at(3), StopsDispatch: true}},
		Waiting: []reconcile.WaitingUnit{unit, {Unit: item("u0")}},
		Opened:  []reconcile.Period{{Kind: reconcile.PeriodHold, Scope: item("i1"), Start: at(2)}},
		Closed: []reconcile.Period{{
			Kind:  reconcile.PeriodTargetBranchFault,
			Scope: reconcile.Object{Project: project, Kind: reconcile.ObjectProject, ID: "release/1.0"},
			Start: at(1),
			End:   ptr(at(6)),
		}},
	})
	if res, err := f.store.MarkKnown(f.ctx, credA, "rotation planned"); err != nil || !res.Applied {
		t.Fatalf("MarkKnown = %+v, %v; want it applied", res, err)
	}
	f.save(t, CheckResult{At: at(20), Found: []reconcile.Anomaly{rich}, Waiting: []reconcile.WaitingUnit{unit, {Unit: item("u0")}}})
	down := reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(7), End: ptr(at(8))}
	if err := f.store.RecordAlive(f.ctx, at(30), &down); err != nil {
		t.Fatalf("RecordAlive: %v", err)
	}
	tx := f.db.WithContext(f.ctx)

	wantRecords := f.allRecords(t, f.ctx)
	var recordRows []AnomalyRecordRow
	if err := tx.Order("appeared_pos DESC").Find(&recordRows).Error; err != nil {
		t.Fatalf("reading the record rows: %v", err)
	}
	gotRecords := make([]reconcile.Record, len(recordRows))
	for i, r := range recordRows {
		var err error
		if gotRecords[i], err = r.Decode(); err != nil {
			t.Fatalf("Decode of record %d: %v", r.AppearedPos, err)
		}
	}
	if len(wantRecords) != 4 || !reflect.DeepEqual(gotRecords, wantRecords) {
		t.Errorf("decoded records = %#v\nwant the four Records returns: %#v", gotRecords, wantRecords)
	}

	wantUnits, err := f.store.WaitingUnits(f.ctx, nil)
	if err != nil {
		t.Fatalf("WaitingUnits: %v", err)
	}
	var unitRows []CheckResultRow
	if err = tx.Where("kind = ?", resultKindWaitingUnit).Order("ref").Find(&unitRows).Error; err != nil {
		t.Fatalf("reading the waiting unit rows: %v", err)
	}
	gotUnits := make([]reconcile.WaitingUnit, len(unitRows))
	for i, r := range unitRows {
		if gotUnits[i], err = r.DecodeWaitingUnit(); err != nil {
			t.Fatalf("DecodeWaitingUnit of %s: %v", r.Ref, err)
		}
	}
	if len(wantUnits.Units) != 2 || !reflect.DeepEqual(gotUnits, wantUnits.Units) {
		t.Errorf("decoded waiting units = %#v\nwant the two WaitingUnits returns: %#v", gotUnits, wantUnits.Units)
	}
	var anomalyRow CheckResultRow
	if err = tx.Where("kind = ?", resultKindAnomaly).Take(&anomalyRow).Error; err != nil {
		t.Fatalf("reading a finding row: %v", err)
	}
	if u, decodeErr := anomalyRow.DecodeWaitingUnit(); decodeErr == nil {
		t.Errorf("DecodeWaitingUnit of the finding row %s = %#v, want an error", anomalyRow.Ref, u)
	}

	wantPeriods, err := f.store.Periods(f.ctx, nil, time.Time{})
	if err != nil {
		t.Fatalf("Periods: %v", err)
	}
	var periodRows []ExcludedPeriodRow
	if err = orderPeriods(tx).Find(&periodRows).Error; err != nil {
		t.Fatalf("reading the period rows: %v", err)
	}
	gotPeriods := make([]reconcile.Period, len(periodRows))
	for i, r := range periodRows {
		gotPeriods[i] = r.Decode()
	}
	if len(wantPeriods) != 3 || !reflect.DeepEqual(gotPeriods, wantPeriods) {
		t.Errorf("decoded periods = %#v\nwant the three Periods returns: %#v", gotPeriods, wantPeriods)
	}
}

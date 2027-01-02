package intake_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
)

type digestTailRig struct {
	ledger    *digestFakeLedger
	anomalies *digestFakeAnomalies
	controls  *digestFakeControls
	svc       *intake.DigestService
}

func newDigestTailRig(t *testing.T) digestTailRig {
	t.Helper()
	r := digestTailRig{ledger: newDigestFakeLedger(), anomalies: newDigestFakeAnomalies(), controls: newDigestFakeControls()}
	svc, err := intake.NewDigester(intake.DigestConfig{Ledger: r.ledger, Anomalies: r.anomalies, Controls: r.controls})
	if err != nil {
		t.Fatalf("new digester: %v", err)
	}
	r.svc = svc
	return r
}

func digestTailOf(t *testing.T, ctx context.Context, h *gorm.DB, r digestTailRig) intake.DigestVector {
	t.Helper()
	var pos intake.DigestPosition
	commit(t, ctx, h, func(tx *gorm.DB) error {
		var err error
		pos, err = intake.DigestTail(ctx, r.svc, tx)
		return err
	})
	v, err := intake.DecodeDigestPosition(pos)
	if err != nil {
		t.Fatalf("decode %q: %v", pos, err)
	}
	return v
}

func TestNewConversationPositionIsCommittedTail(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	r.ledger.add(intake.PendingChange{Pos: 4, Kind: intake.PendingRaised}, intake.PendingChange{Pos: 9, Kind: intake.PendingWithdrawn})
	r.anomalies.add(intake.AnomalyChange{Pos: 6, Kind: intake.AnomalyAppeared})
	r.controls.add(intake.ControlChange{Pos: 2, Kind: intake.ControlRecorded})
	const conv ids.ConversationID = "c_one"
	appendIn(t, ctx, h, words(conv, "one", ""))
	appendIn(t, ctx, h, digestAnswerEntry(conv, "s_arch", 1))

	got := digestTailOf(t, ctx, h, r)
	want := intake.DigestVector{Ledger: 9, Anomalies: 6, Controls: 2, Entries: 2}
	if got != want {
		t.Fatalf("tail = %+v, want %+v", got, want)
	}

	entry, _ := appendIn(t, ctx, h, words(conv, "three", ""))
	later := storedRow(t, ctx, h, conv, entry.No)
	after := digestTailOf(t, ctx, h, r)
	if uint64(later.Seq) <= got.Entries || after.Entries != uint64(later.Seq) {
		t.Errorf("entry appended after the tail has seq %d, new tail %d, old tail %d", later.Seq, after.Entries, got.Entries)
	}
	if got.Ledger != after.Ledger || got.Anomalies != after.Anomalies || got.Controls != after.Controls {
		t.Errorf("tail of unchanged sources moved: %+v -> %+v", got, after)
	}

	answer, _ := appendIn(t, ctx, h, digestAnswerEntry(conv, "s_arch", 1))
	last := digestTailOf(t, ctx, h, r)
	items := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: conv, From: intake.EncodeDigestPosition(got), To: intake.EncodeDigestPosition(last)})
	digestWantIDs(t, "answers between the tails", items.Answers, digestEntryID(answer))
	digestWantIDs(t, "pending between the tails", items.Pending)
	digestWantIDs(t, "anomalies between the tails", items.Anomalies)
	digestWantIDs(t, "controls between the tails", items.OtherControls)
}

func TestDigestTailUsesCallerTx(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	var tx0 *gorm.DB
	commit(t, ctx, h, func(tx *gorm.DB) error {
		tx0 = tx
		_, err := intake.DigestTail(ctx, r.svc, tx)
		return err
	})
	for name, calls := range map[string][]digestFakeCall{"ledger": r.ledger.calls(), "anomalies": r.anomalies.calls(), "controls": r.controls.calls()} {
		if len(calls) != 1 || calls[0].Tx != tx0 {
			t.Errorf("%s calls = %+v, want one with the caller's tx", name, calls)
		}
	}
}

func TestDigestTailTenantScoped(t *testing.T) {
	declared := core.Module{Name: intake.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	h := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared).DB()
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	r := newDigestTailRig(t)
	appendIn(t, ctxA, h, words("c_a", "a1", ""))
	appendIn(t, ctxA, h, words("c_a", "a2", ""))
	appendIn(t, ctxA, h, words("c_a", "a3", ""))
	appendIn(t, ctxB, h, words("c_b", "b1", ""))

	if got := digestTailOf(t, ctxA, h, r).Entries; got != 3 {
		t.Errorf("tenant A entries tail = %d, want 3", got)
	}
	if got := digestTailOf(t, ctxB, h, r).Entries; got != 1 {
		t.Errorf("tenant B entries tail = %d, want 1", got)
	}
	err := db.Transact(context.Background(), h, func(ctx context.Context, tx *gorm.DB) error {
		_, err := intake.DigestTail(ctx, r.svc, tx)
		return err
	})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("tail without a tenant: error %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}

func TestDigestTailFailureNamesModule(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	boom := errors.New("boom")
	for _, name := range []string{"ledger", "reconcile", "flow"} {
		r := newDigestTailRig(t)
		switch name {
		case "ledger":
			r.ledger.fail(boom)
		case "reconcile":
			r.anomalies.fail(boom)
		default:
			r.controls.fail(boom)
		}
		err := db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
			_, err := intake.DigestTail(ctx, r.svc, tx)
			return err
		})
		if !errors.Is(err, boom) || err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("failing %s: error %v, want it to wrap the cause and name the module", name, err)
		}
	}
	if _, err := intake.NewDigester(intake.DigestConfig{}); err == nil {
		t.Error("digester without ports was accepted")
	}
}

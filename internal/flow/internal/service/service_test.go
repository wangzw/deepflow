package service_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/service"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

func TestNewRefusesMissingParts(t *testing.T) {
	_, err := service.New(service.Config{})
	if !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("New(empty) = %v, want an error wrapping core.ErrInvalid", err)
	}
	for _, part := range []string{"DB", "Store", "Changes", "Journal", "Ledger", "Agent", "Clock", "Registrar"} {
		if !strings.Contains(err.Error(), "missing "+part) {
			t.Errorf("error %q does not name %s", err, part)
		}
	}

	db := storetest.Open(t)
	s, err := store.New(store.Config{DB: db, Seq: newSeq()})
	if err != nil {
		t.Fatal(err)
	}
	journal, err := inputs.NewJournal(s, noWaker{})
	if err != nil {
		t.Fatal(err)
	}
	valid := func() service.Config {
		return service.Config{
			DB: db, Store: s, Changes: s, Journal: journal, Ledger: &porttest.Ledger{}, Agent: &porttest.Agent{},
			Clock: clock.Real(), Registrar: noRegistrar{},
		}
	}
	precheck := func(context.Context, flow.ControlRequest, ids.ProjectID) (string, flow.ControlDetail, error) {
		return "", nil, nil
	}

	if _, err := service.New(valid()); err != nil {
		t.Fatalf("New(valid) = %v", err)
	}
	for _, c := range []struct {
		name string
		kind flow.ControlKind
		fn   service.Precheck
	}{
		{"register-project", flow.ControlRegisterProject, precheck},
		{"tell-session", flow.ControlTellSession, precheck},
		{"unknown kind", "no-such-kind", precheck},
		{"nil precheck", flow.ControlGiveGrant, nil},
	} {
		cfg := valid()
		cfg.Prechecks = map[flow.ControlKind]service.Precheck{c.kind: c.fn}
		if _, err := service.New(cfg); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: New = %v, want an error wrapping core.ErrInvalid", c.name, err)
		}
	}
	cfg := valid()
	cfg.Prechecks = map[flow.ControlKind]service.Precheck{flow.ControlGiveGrant: precheck, flow.ControlSetPolicy: precheck}
	if _, err := service.New(cfg); err != nil {
		t.Errorf("New with prechecks of kinds that can have one = %v", err)
	}
}

func TestRequireTenant(t *testing.T) {
	r := open(t)
	ctx := t.Context()
	calls := map[string]func() error{
		"Call":           func() error { _, err := r.svc.Call(ctx, flow.ControlRequest{}); return err },
		"Control":        func() error { _, err := r.svc.Control(ctx, nil, "conv:a"); return err },
		"ControlRecords": func() error { _, err := r.svc.ControlRecords(ctx, nil, 0, 1); return err },
		"ControlTail":    func() error { _, err := r.svc.ControlTail(ctx, nil); return err },
		"Replies":        func() error { _, err := r.svc.Replies(ctx, nil, 0, 1); return err },
		"ReplyTail":      func() error { _, err := r.svc.ReplyTail(ctx, nil); return err },
		"ProposeStall": func() error {
			return r.svc.ProposeStall(ctx, "run-a", flow.SituationNoOutput)
		},
		"ClearStall": func() error { return r.svc.ClearStall(ctx, "run-a", flow.SituationNoOutput) },
		"WaitChange": func() error { _, err := r.svc.WaitChange(ctx, 0); return err },
	}
	for name, call := range calls {
		if err := call(); err != tenant.ErrNoTenantInContext { //nolint:errorlint // the error must be returned itself
			t.Errorf("%s without a tenant = %v, want tenant.ErrNoTenantInContext itself", name, err)
		}
	}
}

// TestWaitChangeAfterCommit checks the waiter is the store's sequence: a
// committed write of the store moves it, a rolled-back one does not. The
// context of each wait has ended, so a wait returns only for a sequence that
// is already greater.
func TestWaitChangeAfterCommit(t *testing.T) {
	r := open(t)
	ended, cancel := context.WithCancel(r.ctx)
	cancel()
	seen := r.svc.ChangeSeq()

	errRollback := errors.New("rolled back")
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		if _, _, err := r.s.AddControlResult(ctx, tx, pendingResult("conv:rolled")); err != nil {
			return err
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("Transact = %v, want the rollback error", err)
	}
	if got := r.svc.ChangeSeq(); got != seen {
		t.Fatalf("ChangeSeq after a rollback = %d, want %d", got, seen)
	}
	if _, err = r.svc.WaitChange(ended, seen); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitChange after a rollback = %v, want context.Canceled", err)
	}

	if err = r.tx(func(ctx context.Context, tx *gorm.DB) error {
		_, _, addErr := r.s.AddControlResult(ctx, tx, pendingResult("conv:committed"))
		return addErr
	}); err != nil {
		t.Fatalf("Transact: %v", err)
	}
	got, err := r.svc.WaitChange(ended, seen)
	if err != nil || got <= seen {
		t.Fatalf("WaitChange after a commit = %d, %v; want a sequence above %d", got, err, seen)
	}
	if r.svc.ChangeSeq() != got {
		t.Errorf("ChangeSeq = %d, want the sequence WaitChange returned, %d", r.svc.ChangeSeq(), got)
	}
}

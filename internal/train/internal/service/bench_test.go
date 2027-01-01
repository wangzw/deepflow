package service

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/line"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
)

const (
	projectOne ids.ProjectID  = "0a000000-0000-4000-8000-000000000001"
	projectNew ids.ProjectID  = "0a000000-0000-4000-8000-000000000002"
	unitA      ids.ItemID     = "0b000000-0000-4000-8000-00000000000a"
	unitB      ids.ItemID     = "0b000000-0000-4000-8000-00000000000b"
	approval1  ids.ApprovalID = "0c000000-0000-4000-8000-000000000001"
	approval2  ids.ApprovalID = "0c000000-0000-4000-8000-000000000002"
	tenantOne  tenant.ID      = "tenant-one"
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// recorder is the ActionRecorder of the tests: it keeps the actions of every
// decision.
type recorder struct {
	mu      sync.Mutex
	targets []string
	actions []core.Action
}

func (r *recorder) Record(_ context.Context, _ *gorm.DB, _ ids.ProjectID, target string,
	_, _ *core.State, actions []core.Action, _ time.Time,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range actions {
		r.targets = append(r.targets, target)
		r.actions = append(r.actions, a)
	}
	return nil
}

// last returns the latest recorded action of type A and its target.
func last[A core.Action](r *recorder) (A, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := len(r.actions) - 1; i >= 0; i-- {
		if a, ok := r.actions[i].(A); ok {
			return a, r.targets[i]
		}
	}
	var zero A
	return zero, ""
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.actions)
}

// roster answers List and EnterRegistered; any other method panics on the
// nil Catalog.
type roster struct {
	tenant.Catalog
	t *testing.T
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	return []tenant.Tenant{{ID: tenantOne, Status: tenant.StatusActive}}, nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// bench is a Service on a fresh database in one tenant, over real lines whose
// project lookup finds every project but projectNew and links every branch.
type bench struct {
	t       *testing.T
	ctx     context.Context
	store   *store.Store
	repo    *storefake.FailingRepository
	rec     *recorder
	lookups atomic.Int32
	lines   *line.Lines
	svc     *Service
}

func newBench(t *testing.T) *bench {
	t.Helper()
	st, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	b := &bench{
		t: t, ctx: tenanttest.Enter(t, t.Context(), tenantOne), store: st, repo: storefake.Failing(st), rec: &recorder{},
	}
	found := func(_ context.Context, _ *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error) {
		b.lookups.Add(1)
		if project == projectNew {
			return port.ProjectInfo{}, port.ErrNotFound
		}
		return port.ProjectInfo{MainClone: "/srv/clone", Remote: "https://git.example/x.git"}, nil
	}
	link := func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, branch string) (string, error) {
		return "https://git.example/x/tree/" + branch, nil
	}
	b.lines, err = line.New(line.Config{
		Store: b.repo, Projects: &porttest.External{ProjectFunc: found, BranchLinkFunc: link}, Roster: &roster{t: t},
		Clock: clocktest.New(epoch), Actions: b.rec,
	})
	if err != nil {
		t.Fatalf("line.New: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := b.lines.Stop(context.Background()); stopErr != nil {
			t.Errorf("Stop: %v", stopErr)
		}
	})
	if b.svc, err = New(Config{Store: b.repo, Lines: b.lines}); err != nil {
		t.Fatalf("New: %v", err)
	}
	return b
}

// request returns a valid submit of unit to target with approval.
func request(unit ids.ItemID, approval ids.ApprovalID, target string) train.SubmitRequest {
	return train.SubmitRequest{
		Project: projectOne, Unit: unit, Approval: approval, Target: target, Priority: train.PriorityNormal,
		Range:         train.CommitRange{From: commit('1'), To: commit('2')},
		BuildLocation: "/srv/worktrees/" + string(unit),
	}
}

func commit(c byte) train.Commit {
	return train.Commit(slices.Repeat([]byte{c}, 40))
}

func (b *bench) submit(req train.SubmitRequest) train.SubmitResult {
	b.t.Helper()
	res, err := b.svc.Submit(b.ctx, req)
	if err != nil {
		b.t.Fatalf("Submit(%s to %s): %v", req.Unit, req.Target, err)
	}
	return res
}

// entry returns the unit's latest entry record.
func (b *bench) entry(unit ids.ItemID) store.EntryRecord {
	b.t.Helper()
	got, err := b.store.Entries(b.ctx, nil, store.EntryFilter{
		Projects: []ids.ProjectID{projectOne}, Units: []ids.ItemID{unit}, NewestFirst: true, Limit: 1,
	})
	if err != nil || len(got) != 1 {
		b.t.Fatalf("Entries(%s) = %+v, %v; want one entry", unit, got, err)
	}
	return got[0]
}

// seedTip records a tip for target, which the first segment on it takes as
// its base.
func (b *bench) seedTip(target string) {
	b.t.Helper()
	err := b.store.Transact(b.ctx, func(ctx context.Context, tx *gorm.DB) error {
		return b.store.PutTarget(ctx, tx, store.TargetRecord{
			Project: projectOne, Target: target, Tip: commit('0'), TargetExists: true,
		})
	})
	if err != nil {
		b.t.Fatalf("seed target %s: %v", target, err)
	}
}

// report submits unit to target and drives it to a report about a replay
// conflict, and returns the report's number.
func (b *bench) report(unit ids.ItemID, approval ids.ApprovalID, target string) train.ReportNumber {
	b.t.Helper()
	b.seedTip(target)
	b.submit(request(unit, approval, target))
	fetch, _ := last[core.Fetch](b.rec)
	b.deliver(target, core.FetchDone{Key: fetch.Key(), Tip: core.CommitRef(commit('0'))})
	replay, _ := last[core.Replay](b.rec)
	b.deliver(target, core.ReplayConflict{Key: replay.Key(), Commits: []core.CommitRef{"c1"}, Files: []string{"a.go"}})
	e := b.entry(unit)
	if e.Report == 0 {
		b.t.Fatalf("entry %d has no report after the conflict", e.Seq)
	}
	return e.Report
}

func (b *bench) deliver(target string, in core.Input) {
	b.t.Helper()
	if err := b.lines.Deliver(b.ctx, projectOne, target, in, nil); err != nil {
		b.t.Fatalf("Deliver(%T): %v", in, err)
	}
}

// land rewrites the unit's latest entry as landed, ended now.
func (b *bench) land(unit ids.ItemID) {
	b.t.Helper()
	e := b.entry(unit)
	e.State, e.EndedAt, e.StateSince, e.Build, e.Fix = train.EntryLanded, epoch, epoch, nil, nil
	err := b.store.Transact(b.ctx, func(ctx context.Context, tx *gorm.DB) error {
		return b.store.PutEntry(ctx, tx, e)
	})
	if err != nil {
		b.t.Fatalf("land entry %d: %v", e.Seq, err)
	}
}

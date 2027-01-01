package executor

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

// TestReissueKeepsStoredRecord checks that a reissue renews the record as the transaction reads it: the attempts,
// the blocked fields and the last error written since the caller's snapshot was read are kept.
func TestReissueKeepsStoredRecord(t *testing.T) {
	env := newTestEnv(t)
	deliver(t, env, env.line(t), submit(), nil)
	snapshot := env.record(t, "fetch/4/7")
	unreachable := classify(port.ErrUnreachable)
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		_, err := env.repo.UpdateAction(ctx, tx, outcome{failure: &unreachable}.tried(snapshot, testStart))
		return err
	})
	stored := env.record(t, "fetch/4/7")
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		_, err := env.exec.reissue(ctx, tx, snapshot, testStart.Add(time.Minute))
		return err
	})
	got := env.record(t, "fetch/4/7")
	if got.Attempts != stored.Attempts || got.BlockedClass != stored.BlockedClass || got.LastError != stored.LastError ||
		!got.FirstFailedAt.Equal(stored.FirstFailedAt) {
		t.Errorf("record after the reissue: %+v; want the attempts and failures stored before it: %+v", got, stored)
	}
	if got.Seq <= stored.Seq || !got.FinishedAt.IsZero() {
		t.Errorf("record after the reissue: Seq %d, finished %v; want it renewed under a later Seq", got.Seq, got.FinishedAt)
	}
}

// TestReissueInSettle checks that a handler answering not applied gets its record renewed in the settle, that the
// next try runs under the new platform key with the attempts kept, and that the snapshot read before the renewal
// starts no try.
func TestReissueInSettle(t *testing.T) {
	env := newRunEnv(t)
	var tries atomic.Int32
	var snapshot store.ActionRecord
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionRetryCheck: env.handle(func(_ context.Context, r store.ActionRecord) result {
			if tries.Add(1) == 1 {
				snapshot = r
			}
			return result{reissue: tries.Load() == 1}
		}),
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "retry", Kind: train.ActionRetryCheck})
	snapshotClaimed := make(chan bool, 1)
	env.exec.afterTry = func(ids.IdempotencyKey) {
		if tries.Load() != 1 {
			return
		}
		env.exec.mu.Lock()
		rn := env.exec.runners[runnerKey{tenant: "tenant-one", project: testProject}]
		env.exec.mu.Unlock()
		_, claimed := env.exec.claim(rn, snapshot, env.clk.Now())
		snapshotClaimed <- claimed
	}
	env.start(t, env.exec)
	first, second := env.called(t), env.called(t)
	env.waitIdle(t, env.exec)
	if second.Seq <= first.Seq || platformKey(second.ActionRecord) == platformKey(first.ActionRecord) {
		t.Errorf("second try at Seq %d with key %q; want a later Seq and a new platform key than %d, %q",
			second.Seq, platformKey(second.ActionRecord), first.Seq, platformKey(first.ActionRecord))
	}
	if r := env.record(t, "retry"); r.FinishedAt.IsZero() || r.Seq != second.Seq {
		t.Errorf("record after the second try: %+v; want it finished at Seq %d", r, second.Seq)
	}
	select {
	case claimed := <-snapshotClaimed:
		if claimed {
			t.Error("the snapshot read before the renewal was claimed for a try")
		}
	default:
		t.Error("the end of the first try was not observed")
	}
	env.noCall(t)
}

// TestProgressDuringTry checks that progress is written to the unfinished record and read by a new executor on the
// same database, keeps the command when none is given, and is refused with errStale after the record was finished
// or renewed.
func TestProgressDuringTry(t *testing.T) {
	env := newTestEnv(t)
	deliver(t, env, env.line(t), submit(), nil)
	first := env.record(t, "fetch/4/7")
	if err := env.exec.progress(env.ctx, first, "cmd-1", "following"); err != nil {
		t.Fatalf("progress: %v", err)
	}
	restarted, err := store.New(store.Config{DB: env.db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	read := func() store.ActionRecord {
		got, err := restarted.Actions(env.ctx, nil, store.ActionFilter{Keys: []ids.IdempotencyKey{"fetch/4/7"}})
		if err != nil || len(got) != 1 {
			t.Fatalf("read the record: %v, %v", got, err)
		}
		return got[0]
	}
	if r := read(); r.CommandID != "cmd-1" || r.Step != "following" {
		t.Errorf("record after progress: command %q, step %q; want cmd-1 and following", r.CommandID, r.Step)
	}
	if err := env.exec.progress(env.ctx, first, "", "reading"); err != nil {
		t.Fatalf("progress without a command: %v", err)
	}
	if r := read(); r.CommandID != "cmd-1" || r.Step != "reading" {
		t.Errorf("record after progress without a command: command %q, step %q; want cmd-1 and reading", r.CommandID, r.Step)
	}

	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		_, err := env.exec.reissue(ctx, tx, first, testStart)
		return err
	})
	renewed := read()
	if err := env.exec.progress(env.ctx, first, "cmd-2", "late"); !errors.Is(err, errStale) {
		t.Errorf("progress of a record renewed since: %v, want errStale", err)
	}
	env.commit(t, env.exec.finish(renewed, outcome{}, testStart))
	finished := read()
	if err := env.exec.progress(env.ctx, renewed, "cmd-3", "late"); !errors.Is(err, errStale) {
		t.Errorf("progress of a record finished since: %v, want errStale", err)
	}
	if got := read(); !reflect.DeepEqual(got, finished) {
		t.Errorf("record after refused progress: %+v, want it unchanged %+v", got, finished)
	}
}

// TestFailureNamesFailingCall checks that a failure naming the call that failed leaves its kind in Step, and that a
// success, or a failure naming none, clears it.
func TestFailureNamesFailingCall(t *testing.T) {
	failed := classify(port.ErrUnreachable)
	failed.call = train.ActionCheckContains
	anonymous := classify(port.ErrUnreachable)
	r := store.ActionRecord{Kind: train.ActionReadTip, Step: "progress"}
	named := outcome{failure: &failed}.tried(r, testStart)
	if named.Step != string(train.ActionCheckContains) {
		t.Errorf("step after a failure naming check-contains: %q", named.Step)
	}
	for name, o := range map[string]outcome{"success": {}, "failure naming none": {failure: &anonymous}} {
		if got := o.tried(named, testStart.Add(time.Second)); got.Step != "" {
			t.Errorf("step after a %s: %q, want it cleared", name, got.Step)
		}
	}
}

// wakeLine is a line that keeps the Wake calls it gets.
type wakeLine struct {
	*syncLine
	mu    sync.Mutex
	wakes []ids.ProjectID
}

func (l *wakeLine) Wake(_ context.Context, project ids.ProjectID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.wakes = append(l.wakes, project)
}

func (l *wakeLine) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.wakes)
}

// TestWakeAfterFinish checks that a result without an input that asks for a wake wakes the line once its record
// is finished, and that no wake follows a finish that failed.
func TestWakeAfterFinish(t *testing.T) {
	env := newRunEnv(t)
	line := &wakeLine{syncLine: env.ln}
	env.exec.handlers = map[train.ActionKind]handler{
		train.ActionReadCapacity: env.handle(func(context.Context, store.ActionRecord) result { return result{wake: true} }),
		train.ActionStartCheck:   env.handle(func(context.Context, store.ActionRecord) result { return result{} }),
	}
	if err := env.exec.Start(env.ctx, line); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(env.ctx), bound)
		defer cancel()
		if err := env.exec.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	env.add(t, env.ctx, store.ActionRecord{Key: "quiet", Kind: train.ActionStartCheck})
	env.exec.wakeProject(env.ctx, testProject)
	env.called(t)
	env.waitIdle(t, env.exec)
	if n := line.count(); n != 0 {
		t.Errorf("wakes after a result that asked for none: %d", n)
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "woken", Kind: train.ActionReadCapacity})
	env.exec.wakeProject(env.ctx, testProject)
	env.called(t)
	env.waitIdle(t, env.exec)
	if n := line.count(); n != 1 || env.record(t, "woken").FinishedAt.IsZero() {
		t.Errorf("after a finished result that asked for a wake: %d wakes; want 1", n)
	}
	env.add(t, env.ctx, store.ActionRecord{Key: "unwritten", Kind: train.ActionReadCapacity})
	env.repo.FailNext("UpdateAction", errBoom, 1)
	env.exec.wakeProject(env.ctx, testProject)
	env.called(t)
	env.waitIdle(t, env.exec)
	if n := line.count(); n != 1 {
		t.Errorf("wakes after a finish that failed: %d, want the one before", n)
	}
}

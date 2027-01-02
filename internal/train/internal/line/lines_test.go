package line

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

var (
	epoch         = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	errProcessing = errors.New("processing failed")
)

type visit struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// rig is a Lines on a manual clock whose timed processing and work record
// what ran, in order, and whether two runs overlapped.
type rig struct {
	t     *testing.T
	clock *clocktest.Manual
	lines *Lines
	logs  *syncBuffer

	mu       sync.Mutex
	order    []string
	active   int
	overlaps int
	poll     time.Duration
	failures map[ids.ProjectID]int
	hook     func(ctx context.Context, project ids.ProjectID) (time.Duration, error)
	starts   []visit
}

func newRig(t *testing.T) *rig {
	r := &rig{
		t:        t,
		clock:    clocktest.New(epoch),
		logs:     &syncBuffer{},
		poll:     10 * time.Second,
		failures: map[ids.ProjectID]int{},
	}
	enter := func(ctx context.Context, id tenant.ID) (context.Context, error) {
		return tenanttest.Enter(t, ctx, id), nil
	}
	r.lines = newLines(options{clock: r.clock, timed: r.timed, projects: r.each, enter: enter})
	return r
}

func (r *rig) ctx(id tenant.ID) context.Context {
	logger := slog.New(slog.NewTextHandler(r.logs, nil))
	return tenanttest.Enter(r.t, log.WithLogger(r.t.Context(), logger), id)
}

func (r *rig) stop() {
	if err := r.lines.Stop(context.Background()); err != nil {
		r.t.Errorf("Stop: %v", err)
	}
}

func (r *rig) each(ctx context.Context, visitFn func(context.Context, ids.ProjectID)) error {
	for _, v := range r.starts {
		visitFn(tenanttest.Enter(r.t, ctx, v.tenant), v.project)
	}
	return nil
}

func (r *rig) begin(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.order = append(r.order, name)
	r.active++
	if r.active > 1 {
		r.overlaps++
	}
}

func (r *rig) end() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active--
}

func (r *rig) timed(ctx context.Context, project ids.ProjectID) (time.Duration, error) {
	id, _ := tenant.FromContext(ctx)
	r.begin(fmt.Sprintf("timed %s/%s", id, project))
	defer r.end()
	r.mu.Lock()
	fail := r.failures[project] > 0
	if fail {
		r.failures[project]--
	}
	hook, poll := r.hook, r.poll
	r.mu.Unlock()
	switch {
	case hook != nil:
		return hook(ctx, project)
	case fail:
		return 0, errProcessing
	}
	return poll, nil
}

// work returns a piece of work named name that waits for gate when it is
// not nil and reports poll.
func (r *rig) work(name string, gate <-chan struct{}, poll time.Duration) work {
	return func(context.Context) (time.Duration, error) {
		r.begin(name)
		defer r.end()
		if gate != nil {
			<-gate
		}
		return poll, nil
	}
}

func (r *rig) enqueue(ctx context.Context, project ids.ProjectID, w work) func() error {
	r.t.Helper()
	p, j, err := r.lines.enqueue(ctx, project, w)
	if err != nil {
		r.t.Fatalf("enqueue: %v", err)
	}
	return func() error { return p.wait(j) }
}

func (r *rig) doAsync(ctx context.Context, project ids.ProjectID, w work) <-chan error {
	done := make(chan error, 1)
	go func() { done <- r.lines.do(ctx, project, w) }()
	return done
}

func (r *rig) wantOrder(want ...string) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.order, want) {
		r.t.Fatalf("ran %q, want %q", r.order, want)
	}
}

func (r *rig) wantDeadlines(want ...time.Time) {
	r.t.Helper()
	if got := r.clock.Deadlines(); !slices.Equal(got, want) {
		r.t.Fatalf("timers due at %v, want %v", got, want)
	}
}

// syncBuffer is a log destination safe for concurrent use; after each write
// it signals written when that is set, without waiting.
type syncBuffer struct {
	mu      sync.Mutex
	b       strings.Builder
	written chan<- struct{}
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	n, err := s.b.Write(p)
	s.mu.Unlock()
	if s.written != nil {
		select {
		case s.written <- struct{}{}:
		default:
		}
	}
	return n, err
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestOneLinePerProjectSerializes checks that the work and the timed
// processings of one project never overlap, whatever context they come with.
func TestOneLinePerProjectSerializes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		gate := make(chan struct{})
		first := r.enqueue(r.ctx("tenant-one"), "p", r.work("first", gate, 0))
		synctest.Wait()
		var done []<-chan error
		for i := range 5 {
			done = append(done, r.doAsync(r.ctx("tenant-one"), "p", r.work(fmt.Sprint("job", i), nil, 0)))
			r.lines.Wake(r.ctx("tenant-one"), "p")
		}
		synctest.Wait()
		r.wantOrder("first")
		close(gate)
		if err := first(); err != nil {
			t.Fatalf("first: %v", err)
		}
		for _, d := range done {
			if err := <-d; err != nil {
				t.Fatalf("do: %v", err)
			}
		}
		synctest.Wait()
		r.mu.Lock()
		defer r.mu.Unlock()
		if len(r.order) != 7 || r.overlaps != 0 {
			t.Fatalf("ran %q with %d overlaps, want 7 runs and none", r.order, r.overlaps)
		}
	})
}

// TestLinesOfProjectsRunConcurrently checks that Start starts a line for
// each project it lists and that lines of different projects, and of one
// project in different tenants, run at the same time.
func TestLinesOfProjectsRunConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		r.starts = []visit{{"tenant-one", "p"}, {"tenant-two", "p"}, {"tenant-one", "q"}}
		gate := make(chan struct{})
		r.hook = func(context.Context, ids.ProjectID) (time.Duration, error) {
			<-gate
			return 0, nil
		}
		if err := r.lines.Start(r.t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		synctest.Wait()
		r.mu.Lock()
		got := slices.Sorted(slices.Values(r.order))
		r.mu.Unlock()
		want := []string{"timed tenant-one/p", "timed tenant-one/q", "timed tenant-two/p"}
		if !slices.Equal(got, want) {
			t.Fatalf("running together %q, want %q", got, want)
		}
		close(gate)
		synctest.Wait()
	})
}

// TestWorkInArrivalOrder checks that work and timed processings of a
// project run in the order they were given.
func TestWorkInArrivalOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		ctx := r.ctx("tenant-one")
		gate := make(chan struct{})
		waits := []func() error{r.enqueue(ctx, "p", r.work("a", gate, 0))}
		synctest.Wait()
		waits = append(waits, r.enqueue(ctx, "p", r.work("b", nil, 0)))
		r.lines.Wake(ctx, "p")
		r.lines.Wake(ctx, "p")
		waits = append(waits, r.enqueue(ctx, "p", r.work("c", nil, 0)))
		close(gate)
		for _, wait := range waits {
			if err := wait(); err != nil {
				t.Fatalf("work: %v", err)
			}
		}
		synctest.Wait()
		r.wantOrder("a", "b", "timed tenant-one/p", "c")
	})
}

// TestTimedProcessingEveryPollInterval checks that a line asks for a timed
// processing once the poll interval reported by its last run has passed,
// and that a new interval re-arms the timer.
func TestTimedProcessingEveryPollInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		ctx := r.ctx("tenant-one")
		const timed = "timed tenant-one/p"
		r.lines.Wake(ctx, "p")
		synctest.Wait()
		r.wantOrder(timed)
		r.wantDeadlines(epoch.Add(10 * time.Second))
		r.clock.Advance(10*time.Second - time.Nanosecond)
		synctest.Wait()
		r.wantOrder(timed)
		r.clock.Advance(time.Nanosecond)
		synctest.Wait()
		r.wantOrder(timed, timed)
		r.wantDeadlines(epoch.Add(20 * time.Second))
		if err := r.lines.do(ctx, "p", r.work("params", nil, 3*time.Second)); err != nil {
			t.Fatalf("do: %v", err)
		}
		r.wantDeadlines(epoch.Add(13 * time.Second))
		if err := r.lines.do(ctx, "p", r.work("unknown", nil, 0)); err != nil {
			t.Fatalf("do: %v", err)
		}
		r.wantDeadlines(epoch.Add(13 * time.Second))
		r.clock.Advance(3 * time.Second)
		synctest.Wait()
		r.wantOrder(timed, timed, "params", "unknown", timed)
		r.wantDeadlines(epoch.Add(23 * time.Second))
	})
}

// TestWorkContextEndsBeforeStart checks that work whose context ends before
// it starts is dropped and its caller gets the context's error.
func TestWorkContextEndsBeforeStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		ctx := r.ctx("tenant-one")
		gate := make(chan struct{})
		first := r.enqueue(ctx, "p", r.work("first", gate, 0))
		synctest.Wait()

		watched, cancelWatched := context.WithCancel(ctx)
		done := r.doAsync(watched, "p", r.work("watched", nil, 0))
		unwatched, cancelUnwatched := context.WithCancel(ctx)
		queued := r.enqueue(unwatched, "p", r.work("unwatched", nil, 0))
		synctest.Wait()
		cancelWatched()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("watched work: %v, want context.Canceled", err)
		}
		if err := r.lines.do(watched, "p", r.work("late", nil, 0)); !errors.Is(err, context.Canceled) {
			t.Fatalf("work given with an ended context: %v, want context.Canceled", err)
		}
		cancelUnwatched()
		close(gate)
		if err := first(); err != nil {
			t.Fatalf("first: %v", err)
		}
		if err := queued(); !errors.Is(err, context.Canceled) {
			t.Fatalf("unwatched work: %v, want context.Canceled", err)
		}
		if err := r.lines.do(ctx, "p", r.work("next", nil, 0)); err != nil {
			t.Fatalf("next: %v", err)
		}
		r.wantOrder("first", "next")
	})
}

// TestStopWaitsForRunningWork checks that Stop ends the context of a running
// timed processing, returns only after it has returned, stops the timers and
// refuses queued and later work.
func TestStopWaitsForRunningWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		ctx := r.ctx("tenant-one")
		ended, release := make(chan struct{}), make(chan struct{})
		r.hook = func(ctx context.Context, project ids.ProjectID) (time.Duration, error) {
			if project != "p" {
				return time.Minute, nil
			}
			<-ctx.Done()
			close(ended)
			<-release
			r.begin("finished")
			r.end()
			return 0, ctx.Err()
		}
		r.lines.Wake(ctx, "q")
		r.lines.Wake(ctx, "p")
		synctest.Wait()
		queued := r.enqueue(ctx, "p", r.work("queued", nil, 0))
		stopped := make(chan error, 1)
		go func() { stopped <- r.lines.Stop(context.Background()) }()
		<-ended
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("Stop returned %v while work was running", err)
		default:
		}
		close(release)
		if err := <-stopped; err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := queued(); !errors.Is(err, ErrStopped) {
			t.Fatalf("queued work: %v, want ErrStopped", err)
		}
		if err := r.lines.do(ctx, "p", r.work("late", nil, 0)); !errors.Is(err, ErrStopped) {
			t.Fatalf("work after Stop: %v, want ErrStopped", err)
		}
		if err := r.lines.Start(ctx); !errors.Is(err, ErrStopped) {
			t.Fatalf("Start after Stop: %v, want ErrStopped", err)
		}
		r.lines.Wake(ctx, "r")
		synctest.Wait()
		r.mu.Lock()
		got := slices.Sorted(slices.Values(r.order))
		r.mu.Unlock()
		want := []string{"finished", "timed tenant-one/p", "timed tenant-one/q"}
		if !slices.Equal(got, want) {
			t.Fatalf("ran %q, want %q", got, want)
		}
		if n := r.clock.Waiters(); n != 0 {
			t.Fatalf("%d timers left after Stop", n)
		}
	})
}

// TestLogsCarryNoErrorText checks that the log holds a class of the errors
// the lines meet, not their text: agent sessions read the log, and the text
// of a lower error can carry host paths.
func TestLogsCarryNoErrorText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		const path = "/srv/deepflow/train.db"
		r.hook = func(context.Context, ids.ProjectID) (time.Duration, error) {
			return 0, fmt.Errorf("open %s: %w", path, store.ErrConflict)
		}
		r.lines.Wake(r.ctx("tenant-one"), "p")
		synctest.Wait()
		noTenant := log.WithLogger(t.Context(), slog.New(slog.NewTextHandler(r.logs, nil)))
		r.lines.Wake(noTenant, "q")
		logs := r.logs.String()
		for _, text := range []string{path, store.ErrConflict.Error(), tenant.ErrNoTenantInContext.Error()} {
			if strings.Contains(logs, text) {
				t.Errorf("the log holds error text %q:\n%s", text, logs)
			}
		}
		for _, want := range []string{"train line: timed processing failed: conflict", `error="no tenant"`} {
			if !strings.Contains(logs, want) {
				t.Errorf("the log lacks %q:\n%s", want, logs)
			}
		}
	})
}

// TestLineStartedByCallLogsAsTrain checks that a line a call starts after
// Start runs its timed processings with the values of Start's context, in the
// caller's tenant: the failure of one is logged through Start's logger and
// not through the caller's.
func TestLineStartedByCallLogsAsTrain(t *testing.T) {
	b := newBench(t)
	written := make(chan struct{}, 1)
	module, caller := &syncBuffer{written: written}, &syncBuffer{written: written}
	if err := b.lines.Start(log.WithLogger(t.Context(), slog.New(slog.NewTextHandler(module, nil)))); err != nil {
		t.Fatalf("Start: %v", err)
	}
	b.ctx = tenanttest.Enter(t, log.WithLogger(t.Context(), slog.New(slog.NewTextHandler(caller, nil))), tenantOne)
	b.mustSubmit("main", "x")
	b.rec.mu.Lock()
	b.rec.grantFail = errRecord
	b.rec.mu.Unlock()
	b.lines.Wake(b.ctx, benchProject)
	const failure = "train line: timed processing failed"
	for !strings.Contains(module.String()+caller.String(), failure) {
		select {
		case <-written:
		case <-time.After(time.Minute):
			t.Fatal("the failed timed processing was not logged")
		}
	}
	if got := module.String(); !strings.Contains(got, failure+": failed") || !strings.Contains(got, "tenant_id="+string(tenantOne)) ||
		strings.Contains(caller.String(), failure) {
		t.Errorf("Start's log:\n%s\nthe caller's log:\n%s\nwant the failure in Start's log only, in %s", got, caller.String(), tenantOne)
	}
}

func TestErrorClass(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline"},
		{fmt.Errorf("a: %w", ErrStopped), "stopped"},
		{fmt.Errorf("a: %w", tenant.ErrNoTenantInContext), "no tenant"},
		{fmt.Errorf("a: %w", train.ErrProjectUnknown), "project unknown"},
		{fmt.Errorf("a: %w", store.ErrNotFound), "not found"},
		{fmt.Errorf("a: %w", store.ErrConflict), "conflict"},
		{fmt.Errorf("a: %w", store.ErrInvalid), "invalid"},
		{fmt.Errorf("a: %w", store.ErrOutsideTransact), "outside transaction"},
		{errors.New("open /srv/deepflow/train.db"), "failed"},
	} {
		if got := errorClass(c.err); got != c.want {
			t.Errorf("errorClass(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}

// TestFailedProcessingRetried checks that a failed timed processing is
// logged and retried with growing back-off while other lines go on, and
// that work which panics fails its caller.
func TestFailedProcessingRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		defer r.stop()
		ctx := r.ctx("tenant-one")
		const timed = "timed tenant-one/p"
		r.failures["p"] = 2
		r.lines.Wake(ctx, "p")
		synctest.Wait()
		r.wantOrder(timed)
		r.wantDeadlines(epoch.Add(minBackoff))
		if err := r.lines.do(ctx, "q", r.work("other", nil, 0)); err != nil {
			t.Fatalf("other project: %v", err)
		}
		r.clock.Advance(minBackoff)
		synctest.Wait()
		r.wantOrder(timed, "other", timed)
		r.wantDeadlines(epoch.Add(3 * minBackoff))
		r.clock.Advance(2 * minBackoff)
		synctest.Wait()
		r.wantOrder(timed, "other", timed, timed)
		r.wantDeadlines(epoch.Add(3*minBackoff + r.poll))
		if got := strings.Count(r.logs.String(), "train line: timed processing failed: failed"); got != 2 {
			t.Fatalf("failure logged %d times, want 2:\n%s", got, r.logs.String())
		}
		panics := func(context.Context) (time.Duration, error) { panic("work failed") }
		if err := r.lines.do(ctx, "q", panics); !errors.Is(err, errPanicked) {
			t.Fatalf("work that panics: %v, want errPanicked", err)
		}
	})
}

package changeseq_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

const bound = 10 * time.Second

type waitResult struct {
	v   uint64
	err error
}

func startWait(ctx context.Context, s changeseq.Waiter, seen uint64) <-chan waitResult {
	ch := make(chan waitResult, 1)
	go func() {
		v, err := s.WaitChange(ctx, seen)
		ch <- waitResult{v, err}
	}()
	return ch
}

func receive(t *testing.T, ch <-chan waitResult) waitResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(bound):
		t.Fatal("WaitChange did not return")
		return waitResult{}
	}
}

// requireUnwrapped checks the contract that WaitChange returns ctx.Err()
// itself: it is the expected error and nothing wraps it.
func requireUnwrapped(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("%s: err = %v; errors.Is(err, %v) is false", what, err, want)
	}
	if errors.Unwrap(err) != nil {
		t.Fatalf("%s: err = %v is wrapped (Unwrap = %v); want the unwrapped %v", what, err, errors.Unwrap(err), want)
	}
}

func TestSeqWaitReturnsOnBump(t *testing.T) {
	s := changeseq.New()
	if got := s.ChangeSeq(); got != 0 {
		t.Fatalf("initial ChangeSeq = %d, want 0", got)
	}
	seen := s.ChangeSeq()
	ch := startWait(context.Background(), s, seen)
	select {
	case r := <-ch:
		t.Fatalf("WaitChange returned before Bump: %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
	s.Bump()
	r := receive(t, ch)
	if r.err != nil || r.v <= seen {
		t.Fatalf("WaitChange = %d, %v; want a value above %d and no error", r.v, r.err, seen)
	}
}

func TestSeqWaitReturnsAtOnceWhenAhead(t *testing.T) {
	s := changeseq.New()
	s.Bump()
	s.Bump()

	v, err := s.WaitChange(context.Background(), 0)
	if err != nil || v != 2 {
		t.Fatalf("WaitChange = %d, %v; want 2, nil", v, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	v, err = s.WaitChange(ctx, 1)
	if err != nil || v != 2 {
		t.Fatalf("WaitChange with ended ctx = %d, %v; want 2, nil", v, err)
	}
}

func TestSeqBumpReleasesEveryWaiter(t *testing.T) {
	s := changeseq.New()
	const waiters = 16
	seen := s.ChangeSeq()
	chans := make([]<-chan waitResult, waiters)
	for i := range chans {
		chans[i] = startWait(context.Background(), s, seen)
	}
	time.Sleep(50 * time.Millisecond)
	s.Bump()
	for i, ch := range chans {
		r := receive(t, ch)
		if r.err != nil || r.v <= seen {
			t.Fatalf("waiter %d: WaitChange = %d, %v", i, r.v, r.err)
		}
	}
}

func TestSeqNoLostWakeUp(t *testing.T) {
	s := changeseq.New()
	for round := 0; round < 2000; round++ {
		seen := s.ChangeSeq()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			s.Bump()
		}()
		ch := make(chan waitResult, 1)
		go func() {
			<-start
			v, err := s.WaitChange(context.Background(), seen)
			ch <- waitResult{v, err}
		}()
		close(start)
		r := receive(t, ch)
		if r.err != nil || r.v <= seen {
			t.Fatalf("round %d: WaitChange = %d, %v; want above %d", round, r.v, r.err, seen)
		}
		wg.Wait()
	}
}

func TestSeqSeenFromWaitChange(t *testing.T) {
	s := changeseq.New()
	ch := startWait(context.Background(), s, s.ChangeSeq())
	time.Sleep(20 * time.Millisecond)
	s.Bump()
	first := receive(t, ch)
	if first.err != nil {
		t.Fatal(first.err)
	}

	ch = startWait(context.Background(), s, first.v)
	time.Sleep(20 * time.Millisecond)
	s.Bump()
	second := receive(t, ch)
	if second.err != nil || second.v <= first.v {
		t.Fatalf("second WaitChange = %d, %v; want above %d", second.v, second.err, first.v)
	}
}

func TestSeqWaitHonoursContext(t *testing.T) {
	s := changeseq.New()

	ctx, cancel := context.WithCancel(context.Background())
	ch := startWait(ctx, s, s.ChangeSeq())
	time.Sleep(20 * time.Millisecond)
	cancel()
	r := receive(t, ch)
	requireUnwrapped(t, "after cancel", r.err, context.Canceled)
	if r.v != 0 {
		t.Fatalf("after cancel: WaitChange = %d; want 0", r.v)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	r = receive(t, startWait(ctx, s, s.ChangeSeq()))
	requireUnwrapped(t, "after deadline", r.err, context.DeadlineExceeded)
	if r.v != 0 {
		t.Fatalf("after deadline: WaitChange = %d; want 0", r.v)
	}
}

func TestSeqWaitLeavesNoGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := changeseq.New()

		ctx, cancel := context.WithCancel(context.Background())
		cancelled := startWait(ctx, s, s.ChangeSeq())
		satisfied := startWait(context.Background(), s, s.ChangeSeq())
		synctest.Wait()

		cancel()
		s.Bump()
		synctest.Wait()

		if r := <-cancelled; r.err != nil {
			requireUnwrapped(t, "cancelled waiter", r.err, context.Canceled)
		}
		if r := <-satisfied; r.err != nil {
			t.Fatalf("satisfied waiter: %v", r.err)
		}

		ctx, cancel = context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		r := <-startWait(ctx, s, s.ChangeSeq())
		requireUnwrapped(t, "deadline waiter", r.err, context.DeadlineExceeded)
	})
}

func TestSeqMonotonic(t *testing.T) {
	s := changeseq.New()
	if got := s.ChangeSeq(); got != 0 {
		t.Fatalf("initial ChangeSeq = %d, want 0", got)
	}
	const bumpers, bumps, readers = 8, 200, 4
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errs := make(chan string, readers)
	var readWG sync.WaitGroup
	for i := 0; i < readers; i++ {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			var last uint64
			for {
				v := s.ChangeSeq()
				if v < last {
					errs <- "sequence decreased"
					return
				}
				last = v
				select {
				case <-stop:
					return
				default:
				}
			}
		}()
	}
	for i := 0; i < bumpers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < bumps; j++ {
				s.Bump()
			}
		}()
	}
	wg.Wait()
	close(stop)
	readWG.Wait()
	select {
	case msg := <-errs:
		t.Fatal(msg)
	default:
	}
	if got := s.ChangeSeq(); got != bumpers*bumps {
		t.Fatalf("ChangeSeq = %d, want %d", got, bumpers*bumps)
	}
}

package token

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

const sourceForge = "https://source.test"

// scriptedRun replaces the keeper's command run: it counts calls and answers
// from a queue of tokens, errors or functions called for the answer, repeating
// the last one; a blocked run waits on release.
type scriptedRun struct {
	calls   atomic.Int32
	mu      sync.Mutex
	answers []any
	release chan struct{}
}

func (s *scriptedRun) push(a ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answers = append(s.answers, a...)
}

func (s *scriptedRun) run(_ context.Context, _ forge.Forge) (string, error) {
	s.calls.Add(1)
	if s.release != nil {
		<-s.release
	}
	s.mu.Lock()
	a := s.answers[0]
	if len(s.answers) > 1 {
		s.answers = s.answers[1:]
	}
	s.mu.Unlock()
	switch a := a.(type) {
	case func() (string, error):
		return a()
	case error:
		return "", a
	default:
		return a.(string), nil
	}
}

func newSourceKeeper(t *testing.T, answers ...any) (*Keeper, *scriptedRun) {
	t.Helper()
	clk := clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	k := New(Options{Clock: clk})
	k.AddForge(forgetest.NewForge(sourceForge, clk))
	s := &scriptedRun{}
	s.push(answers...)
	k.run = s.run
	return k, s
}

func TestSourceTokenRunsOnceThenHolds(t *testing.T) {
	k, s := newSourceKeeper(t, "tok-1", "tok-2")
	for range 3 {
		got, err := k.Source().Token(context.Background(), sourceForge)
		if err != nil || got != "tok-1" {
			t.Fatalf("Token: err %v, token matches first: %v", err, got == "tok-1")
		}
	}
	if n := s.calls.Load(); n != 1 {
		t.Fatalf("runs: got %d, want 1", n)
	}
}

func TestSourceRefreshAlwaysRuns(t *testing.T) {
	k, s := newSourceKeeper(t, "tok-1", "tok-2")
	src := k.Source()
	if _, err := src.Token(context.Background(), sourceForge); err != nil {
		t.Fatal(err)
	}
	got, err := src.Refresh(context.Background(), sourceForge)
	if err != nil || got != "tok-2" {
		t.Fatalf("Refresh: err %v, second token: %v", err, got == "tok-2")
	}
	held, err := src.Token(context.Background(), sourceForge)
	if err != nil || held != "tok-2" {
		t.Fatalf("held token not replaced: err %v", err)
	}
	if n := s.calls.Load(); n != 2 {
		t.Fatalf("runs: got %d, want 2", n)
	}
}

// TestSourceSharesConcurrentRuns checks that Token and Refresh calls arriving
// while a run is in flight all share that one run.
func TestSourceSharesConcurrentRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k, s := newSourceKeeper(t, "tok-1")
		s.release = make(chan struct{})
		src := k.Source()
		const callers = 20
		var wg sync.WaitGroup
		results := make([]string, callers)
		errs := make([]error, callers)
		for i := range callers {
			wg.Go(func() {
				if i%2 == 0 {
					results[i], errs[i] = src.Token(context.Background(), sourceForge)
				} else {
					results[i], errs[i] = src.Refresh(context.Background(), sourceForge)
				}
			})
		}
		synctest.Wait()
		close(s.release)
		wg.Wait()
		for i := range callers {
			if errs[i] != nil || results[i] != "tok-1" {
				t.Fatalf("caller %d: err %v", i, errs[i])
			}
		}
		if n := s.calls.Load(); n != 1 {
			t.Fatalf("runs: got %d, want 1", n)
		}
	})
}

func TestSourceFailureClearsToken(t *testing.T) {
	failure := &external.TokenError{Failure: external.TokenUnobtainable, Text: "no login"}
	k, s := newSourceKeeper(t, "tok-1", failure, "tok-3")
	src := k.Source()
	if _, err := src.Token(context.Background(), sourceForge); err != nil {
		t.Fatal(err)
	}
	if _, ok := k.held(sourceForge); !ok {
		t.Fatal("token not held after success")
	}
	_, err := src.Refresh(context.Background(), sourceForge)
	var te *external.TokenError
	if !errors.As(err, &te) || te.Failure != external.TokenUnobtainable {
		t.Fatalf("want unobtainable token error, got %v", err)
	}
	if _, ok := k.held(sourceForge); ok {
		t.Fatal("token still held after a failed refresh")
	}
	got, err := src.Token(context.Background(), sourceForge)
	if err != nil || got != "tok-3" {
		t.Fatalf("Token after failure should run again: err %v", err)
	}
	if n := s.calls.Load(); n != 3 {
		t.Fatalf("runs: got %d, want 3", n)
	}
}

// TestSourceCallerContext checks that a caller whose context ends stops waiting
// while the run it shares completes for the other callers.
func TestSourceCallerContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k, s := newSourceKeeper(t, "tok-1")
		s.release = make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-s.release:
			default:
				close(s.release)
			}
		})
		src := k.Source()

		ctx, cancel := context.WithCancel(context.Background())
		first := make(chan error, 1)
		go func() {
			_, err := src.Token(ctx, sourceForge)
			first <- err
		}()
		other := make(chan string, 1)
		go func() {
			tok, _ := src.Token(context.Background(), sourceForge)
			other <- tok
		}()
		synctest.Wait()
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled caller: got %v", err)
		}
		close(s.release)
		if tok := <-other; tok != "tok-1" {
			t.Fatal("the run did not complete for the other caller")
		}
		if n := s.calls.Load(); n != 1 {
			t.Fatalf("runs: got %d, want 1", n)
		}
	})
}

func TestSourceUnknownForge(t *testing.T) {
	k, s := newSourceKeeper(t, "tok-1")
	for _, call := range []func(context.Context, string) (string, error){k.Source().Token, k.Source().Refresh} {
		_, err := call(context.Background(), "https://other.test")
		if !errors.Is(err, external.ErrUnknownForge) {
			t.Fatalf("want ErrUnknownForge, got %v", err)
		}
	}
	if n := s.calls.Load(); n != 0 {
		t.Fatalf("runs: got %d, want 0", n)
	}
}

func TestKeeperSatisfiesSPI(t *testing.T) {
	k := New(Options{Clock: clocktest.New(time.Unix(0, 0))})
	takesSPI(k.Source(), k.Gate())
	if k.Gate() != k.Gate() {
		t.Fatal("Gate must return one gate")
	}
}

func takesSPI(forge.TokenSource, forge.Gate) {}

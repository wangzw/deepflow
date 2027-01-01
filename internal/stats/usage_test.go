package stats_test

import (
	"errors"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/stats"
)

func mustAdd(t *testing.T, a, b stats.Usage) stats.Usage {
	t.Helper()
	got, err := a.Add(b)
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	return got
}

func sum(t *testing.T, us []stats.Usage) stats.Usage {
	t.Helper()
	var acc stats.Usage
	for _, u := range us {
		acc = mustAdd(t, acc, u)
	}
	return acc
}

func TestUsageAdd(t *testing.T) {
	a := stats.Usage{
		Tokens:   stats.TokenCounts{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4},
		Cost:     10,
		Runs:     1,
		Duration: time.Second,
	}
	b := stats.Usage{
		Tokens:   stats.TokenCounts{Input: 10, Output: 20, CacheRead: 30, CacheWrite: 40},
		Cost:     5,
		Runs:     2,
		Duration: 2 * time.Second,
	}
	want := stats.Usage{
		Tokens:   stats.TokenCounts{Input: 11, Output: 22, CacheRead: 33, CacheWrite: 44},
		Cost:     15,
		Runs:     3,
		Duration: 3 * time.Second,
	}
	if got := mustAdd(t, a, b); got != want {
		t.Fatalf("a+b = %+v, want %+v", got, want)
	}
	if got := mustAdd(t, a, stats.Usage{}); got != a {
		t.Fatalf("a+0 = %+v, want %+v", got, a)
	}
	if got := mustAdd(t, stats.Usage{}, a); got != a {
		t.Fatalf("0+a = %+v, want %+v", got, a)
	}

	t.Run("order and grouping do not matter", func(t *testing.T) {
		var us []stats.Usage
		for i := 0; i < 1000; i++ {
			us = append(us, stats.Usage{Cost: 1, Runs: 1, Tokens: stats.TokenCounts{Input: 3}})
		}
		us = append(us, stats.Usage{Cost: 9_000_000_000_000_001, Runs: 1})
		rng := rand.New(rand.NewSource(1844))
		want := sum(t, us)
		if want.Cost != 9_000_000_000_001_001 {
			t.Fatalf("cost = %d", want.Cost)
		}
		for i := 0; i < 50; i++ {
			rng.Shuffle(len(us), func(x, y int) { us[x], us[y] = us[y], us[x] })
			if got := sum(t, us); got != want {
				t.Fatalf("shuffle %d: %+v, want %+v", i, got, want)
			}
			k := 1 + rng.Intn(len(us)-1)
			if got := mustAdd(t, sum(t, us[:k]), sum(t, us[k:])); got != want {
				t.Fatalf("split at %d: %+v, want %+v", k, got, want)
			}
		}
	})

	t.Run("cost overflow is an error", func(t *testing.T) {
		_, err := stats.Usage{Cost: math.MaxInt64}.Add(stats.Usage{Cost: 1})
		if !errors.Is(err, money.ErrOverflow) {
			t.Fatalf("err = %v, want money.ErrOverflow", err)
		}
	})

	t.Run("token total", func(t *testing.T) {
		if got := (stats.TokenCounts{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}).Total(); got != 10 {
			t.Fatalf("Total = %d, want 10", got)
		}
		if got := (stats.TokenCounts{}).Total(); got != 0 {
			t.Fatalf("Total of zero = %d", got)
		}
	})

	t.Run("is zero", func(t *testing.T) {
		if !(stats.Usage{}).IsZero() || a.IsZero() || (stats.Usage{Cost: money.MicroUSD(1)}).IsZero() {
			t.Fatal("IsZero wrong")
		}
	})
}

func TestCategoriesOrder(t *testing.T) {
	want := []stats.Category{
		stats.CategoryImplementation, stats.CategoryReview,
		stats.CategoryArchitect, stats.CategoryCoordination,
	}
	got := stats.Categories()
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	got[0] = "changed"
	again := stats.Categories()
	if again[0] != stats.CategoryImplementation {
		t.Fatalf("mutation leaked: %v", again)
	}
}

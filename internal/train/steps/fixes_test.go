package steps

import (
	"context"
	"testing"
)

const skipped1 = "order1=skipped(fixed base differs from the base)"

// fixBase is the unit of the fix cells: W1 changes line 2 of b.txt and W2 line 3 of
// c.txt; the target is still at t0.
func fixBase(s *scene) ReplayRequest {
	s.work("W1", "b.txt", 2, "W1")
	s.work("W2", "c.txt", 3, "W2")
	return s.request("b-1")
}

// fixesOf returns the new commits an earlier build replayed as fixes.
func fixesOf(d Document) []string {
	var fixes []string
	for _, c := range d.Replay.Replayed {
		if c.Role == roleFix {
			fixes = append(fixes, c.Commit)
		}
	}
	return fixes
}

// fixF2 is a build on t0, a fix X1 adding d.txt on its tip, and T1 on the target.
func fixF2(s *scene) ReplayRequest {
	pt := s.build(fixBase(s), "prev").Replay.Tip
	x1 := s.workOn(pt, "X1", "d.txt", 1, "X1")
	s.target("T1", "a.txt", 1, "T1")
	return withFix(s.request("b-1"), s.t0, x1, x1)
}

// fixF10 is fixF2 with the approved commits on the target, and with onBase the fix too.
func fixF10(onBase bool) func(*scene) ReplayRequest {
	return func(s *scene) ReplayRequest {
		pt := s.build(fixBase(s), "prev").Replay.Tip
		x1 := s.workOn(pt, "X1", "d.txt", 1, "X1")
		s.target("T1", "b.txt", 2, "W1")
		s.target("T2", "c.txt", 3, "W2")
		if onBase {
			s.target("T3", "d.txt", 1, "X1")
		}
		return withFix(s.request("b-1"), s.t0, x1, x1)
	}
}

// fixF4 is a unit built on U, a fix X1 adapting line 5 of c.txt to U, and a new base t0
// without U; with restore the fix is X1b, which puts the line back.
func fixF4(restore bool) func(*scene) ReplayRequest {
	return func(s *scene) ReplayRequest {
		fixBase(s)
		b1 := s.target("U", "c.txt", 5, "U5")
		pt := s.build(s.request("prev"), "prev").Replay.Tip
		x := s.workOn(pt, "X1", "c.txt", 5, "U5-adapted")
		if restore {
			x = s.workOn(pt, "X1b", "c.txt", 5, "c5")
		}
		q := withFix(s.request("b-1"), b1, x, x)
		q.Base = s.t0
		return q
	}
}

// fixF5 has the conflict of W1 with T1 resolved in the fixed segment's W1, and T2 on the
// target changing line n of path.
func fixF5(path string, n int, text string) func(*scene) ReplayRequest {
	return func(s *scene) ReplayRequest {
		s.work("W1", "c.txt", 5, "W")
		w2 := s.work("W2", "b.txt", 3, "W2")
		t1 := s.target("T1", "c.txt", 5, "T")
		w1p := s.workOn(t1, "W1", "c.txt", 5, "R")
		x1 := s.workOn(s.pick(w1p, w2), "X1", "d.txt", 1, "X1")
		s.target("T2", path, n, text)
		return withFix(s.request("b-1"), t1, x1, x1)
	}
}

// fixF8 has the fix X1, changing line n of path, between the fixed segment's W2 and W3.
func fixF8(path string, n int) func(*scene) ReplayRequest {
	return func(s *scene) ReplayRequest {
		w1 := s.work("W1", "b.txt", 2, "W1")
		w2 := s.work("W2", "c.txt", 3, "W2")
		s.work("W3", "c.txt", 5, "W3")
		xp := s.workOn(s.pick(s.pick(s.t0, w1), w2), "X1", path, n, "X1")
		w3p := s.workOn(xp, "W3", "c.txt", 5, "W3")
		s.target("T1", "a.txt", 1, "T1")
		return withFix(s.request("b-1"), s.t0, w3p, xp)
	}
}

// TestFixStrategies checks the three fix orders: order 1 re-commits a linear fixed
// segment on its own base, order 2 carries the listed fixes after the approved commits
// and drops those that became empty, order 3 replays the whole segment, and when orders 2
// and 3 both conflict order 3's conflict is reported.
func TestFixStrategies(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"F1b", func(s *scene) ReplayRequest {
			pt := s.build(fixBase(s), "prev").Replay.Tip
			topic := s.workOn(s.git(s.loc, "rev-parse", pt+"~1"), "TOPIC", "f.txt", 1, "topic")
			s.git(s.loc, "switch", "-q", "--detach", pt)
			if _, err := s.run(s.loc, s.identity(), "merge", "-q", "--no-ff", "-m", "M1", topic); err != nil {
				s.t.Fatal(err)
			}
			m := s.git(s.loc, "rev-parse", "HEAD")
			s.git(s.loc, "switch", "-q", "unit")
			return withFix(s.request("b-1"), s.t0, m, m)
		}, "ok order=order2 attempts=order1=skipped(fixed segment contains a merge commit),order2=ok replayed=approved:W1,approved:W2,fix:M1+merge dropped=- dropped-fixes=- files=b.txt,c.txt,f.txt conflict=-", nil},
		{
			"F2", fixF2, "ok order=order2 attempts=" + skipped1 + ",order2=ok replayed=approved:W1,approved:W2,fix:X1 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-",
			map[string]string{"a.txt:1": "T1", "d.txt:1": "X1"},
		},
		{
			"F3", func(s *scene) ReplayRequest {
				q := fixF2(s)
				s.git(s.other, "reset", "-q", "--hard", s.t0)
				q.Base = s.target("T1-has-the-fix", "d.txt", 1, "X1")
				return q
			}, "ok order=order2 attempts=" + skipped1 + ",order2=ok replayed=approved:W1,approved:W2 dropped=- dropped-fixes=X1 files=b.txt,c.txt conflict=-",
			map[string]string{"d.txt:1": "X1"},
		},
		{"F4", fixF4(false), "conflict order=- attempts=" + skipped1 + ",order2=conflict(X1),order3=conflict(X1) replayed=segment:W1,segment:W2 dropped=- dropped-fixes=- files= conflict=order3/X1:c.txt[123=content]", nil},
		{
			"F4b", fixF4(true), "ok order=order2 attempts=" + skipped1 + ",order2=ok replayed=approved:W1,approved:W2 dropped=- dropped-fixes=X1b files=b.txt,c.txt conflict=-",
			map[string]string{"c.txt:5": "c5"},
		},
		{
			"F5", fixF5("a.txt", 1, "T2"), "ok order=order3 attempts=" + skipped1 + ",order2=conflict(W1),order3=ok replayed=segment:W1,segment:W2,segment:X1 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-",
			map[string]string{"c.txt:5": "R", "b.txt:3": "W2", "d.txt:1": "X1"},
		},
		{"F6", fixF5("b.txt", 3, "T2b"), "conflict order=- attempts=" + skipped1 + ",order2=conflict(W1),order3=conflict(W2) replayed=segment:W1 dropped=- dropped-fixes=- files= conflict=order3/W2:b.txt[123=content]", nil},
		{
			"F8a", fixF8("d.txt", 1), "ok order=order2 attempts=" + skipped1 + ",order2=ok replayed=approved:W1,approved:W2,approved:W3,fix:X1 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-",
			map[string]string{"c.txt:3": "W2", "c.txt:4": "c4", "c.txt:5": "W3", "d.txt:1": "X1"},
		},
		{
			"F8b", fixF8("c.txt", 4), "ok order=order3 attempts=" + skipped1 + ",order2=conflict(X1),order3=ok replayed=segment:W1,segment:W2,segment:X1,segment:W3 dropped=- dropped-fixes=- files=b.txt,c.txt conflict=-",
			map[string]string{"c.txt:3": "W2", "c.txt:4": "X1", "c.txt:5": "W3"},
		},
	})

	t.Run("F1", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		pt := s.build(fixBase(s), "prev").Replay.Tip
		x1 := s.workOn(pt, "X1", "d.txt", 1, "X1")
		q := withFix(s.request("b-1"), s.t0, x1, x1)
		d := s.replay(q)
		want := "ok order=order1 attempts=order1=ok replayed=segment:W1,segment:W2,segment:X1 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-"
		if got := s.summary(q, d); got != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
		for _, c := range d.Replay.Replayed {
			if c.Commit == c.Source || s.git(s.loc, "rev-parse", c.Commit+"^{tree}") != s.git(s.loc, "rev-parse", c.Source+"^{tree}") {
				t.Errorf("%s re-committed as %s: want a new id with the same tree", c.Source, c.Commit)
			}
		}
		p := replayerFor(t, s, q)
		segment, f := p.chain(context.Background(), q.FixedBase, q.FixedTip, ReasonFixedSegmentInvalid, "")
		if f != nil {
			t.Fatal(f.detail)
		}
		order3, f := p.order3(context.Background(), segment)
		if f != nil || order3.conflict != nil || order3.tip != d.Replay.Tip {
			t.Fatalf("order 3 on the same base ended at %s (%v), order 1 at %s", order3.tip, f, d.Replay.Tip)
		}
	})
}

// TestFixListRounds checks rounds of reports and answers: each answer lists every fix of
// its fixed segment, so no earlier fix is lost and the build never grows past the
// segment; an answer listing only the new fix loses the earlier one.
func TestFixListRounds(t *testing.T) {
	t.Parallel()
	// rounds builds the first round's answer and returns it with the first fix.
	rounds := func(s *scene) (ReplayRequest, string) {
		pt := s.build(fixBase(s), "r1").Replay.Tip
		x1 := s.workOn(pt, "X1", "d.txt", 1, "X1")
		s.target("T1", "a.txt", 1, "T1")
		return withFix(s.request("b-1"), s.t0, x1, x1), x1
	}
	// second builds the second round and returns the base of its build, the fix it
	// replayed and the fix X2 on its tip.
	second := func(s *scene) (t1, x1b, x2 string) {
		q, _ := rounds(s)
		r2 := s.build(q, "r2")
		x2 = s.workOn(r2.Replay.Tip, "X2", "e.txt", 1, "X2")
		s.target("T2", "a.txt", 2, "T2")
		return q.Base, fixesOf(r2)[0], x2
	}
	prefix := "ok order=order2 attempts=" + skipped1 + ",order2=ok replayed=approved:W1,approved:W2,"
	runCells(t, []replayCell{
		{
			"F7a", func(s *scene) ReplayRequest {
				q, _ := rounds(s)
				return q
			}, prefix + "fix:X1 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-",
			map[string]string{"a.txt:1": "T1", "d.txt:1": "X1", "e.txt:1": "-"},
		},
		{
			"F7b", func(s *scene) ReplayRequest {
				t1, _, x2 := second(s)
				return withFix(s.request("b-1"), t1, x2, x2)
			}, prefix + "fix:X2 dropped=- dropped-fixes=- files=b.txt,c.txt,e.txt conflict=-",
			map[string]string{"a.txt:2": "T2", "d.txt:1": "-", "e.txt:1": "X2"},
		},
		{
			"F7c", func(s *scene) ReplayRequest {
				t1, x1b, x2 := second(s)
				return withFix(s.request("b-1"), t1, x2, x1b, x2)
			}, prefix + "fix:X1,fix:X2 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt,e.txt conflict=-",
			map[string]string{"d.txt:1": "X1", "e.txt:1": "X2"},
		},
		{
			"F7d", func(s *scene) ReplayRequest {
				t1, x1b, x2 := second(s)
				q3 := withFix(s.request("b-1"), t1, x2, x1b, x2)
				r3 := s.build(q3, "r3")
				x3 := s.workOn(r3.Replay.Tip, "X3", "f.txt", 1, "X3")
				s.target("T3", "a.txt", 3, "T3")
				return withFix(s.request("b-1"), q3.Base, x3, append(fixesOf(r3), x3)...)
			}, prefix + "fix:X1,fix:X2,fix:X3 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt,e.txt,f.txt conflict=-",
			map[string]string{"d.txt:1": "X1", "e.txt:1": "X2", "f.txt:1": "X3"},
		},
	})
}

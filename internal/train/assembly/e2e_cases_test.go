package assembly_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/steps"
)

// TestBaseCheckLostInsert runs the basic checks of two target branches on the same base with the same command at
// once, with different results. The result belongs to the base commit and the project's targets on it share it: the
// store keeps the first, the second target follows it and its own differing result is not used, and the processings
// after it change no decision made.
func TestBaseCheckLostInsert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newE2ERig(t, map[string]string{"main": tipT0, "release": tipT0})
		r.w.gate(steps.BasicCheck)
		u, w := newUnit("u"), newUnit("w")
		tipP, tipQ := commit('3'), commit('4')
		const flaky = "FAIL: flaky test\n"
		r.w.replays(u.location, []string{"a.go"}, tipP)
		r.w.replays(w.location, []string{"b.go"}, tipQ)
		for _, c := range [][2]string{{u.location, tipP}, {w.location, tipQ}, {u.location, tipT0}} {
			r.w.failCheck(c[0], c[1], flaky)
		}
		r.submit(u, "main", train.PriorityNormal)
		r.submit(w, "release", train.PriorityNormal)
		onBase := func(loc string) func(stepCall) bool {
			return func(c stepCall) bool { return c.args["location"] == loc && c.args["commit"] == tipT0 }
		}
		onTip := func(loc string) func(stepCall) bool {
			return func(c stepCall) bool { return c.args["location"] == loc && c.args["commit"] != tipT0 }
		}
		r.w.release(steps.BasicCheck, onTip(u.location))
		r.settle()
		r.w.release(steps.BasicCheck, onTip(w.location))
		r.settle()
		want(t, r.actionCount(train.ActionBasicCheck) == 4, "basic check records %d, want both tips and both bases", r.actionCount(train.ActionBasicCheck))

		// The first to finish fails on the base: the failure names no file u changes, so u boards with it.
		var seen int64
		r.w.release(steps.BasicCheck, onBase(u.location))
		r.settle()
		r.newEvents(&seen, "main", train.EventBoarded)
		checks, err := r.store.BaseChecks(r.ctx, nil, r.project, store.DigestCommand(checkCommand), []train.Commit{tipT0})
		want(t, err == nil && len(checks) == 1 && !checks[0].Passed, "base checks %+v, %v; want the failure on %s", checks, err, tipT0)

		// The second passes on the base: release follows the recorded failure, which names no file w changes either, so
		// w boards with no report; its pass is not stored.
		r.w.release(steps.BasicCheck, onBase(w.location))
		r.settle()
		r.newEvents(&seen, "release", train.EventBoarded)
		e := r.entry(w)
		want(t, e.State == train.EntryOnTrain && e.OpenReport == nil, "entry of w %+v, want on the train with no report", e.EntryView)
		checks, err = r.store.BaseChecks(r.ctx, nil, r.project, store.DigestCommand(checkCommand), []train.Commit{tipT0})
		want(t, err == nil && len(checks) == 1 && !checks[0].Passed, "base checks %+v, %v; want the first, a failure", checks, err)
		want(t, len(r.titles("train.report", nil)) == 0, "reports %v, want none", r.titles("train.report", nil))

		// Later processings load the stored failure and change neither decision.
		for range 3 {
			r.poll()
		}
		for _, ev := range r.events(seen) {
			switch ev.Kind {
			case train.EventNeedsAuthor, train.EventNeedsJudgement, train.EventVoided, train.EventBoarded:
				t.Errorf("event %s of %s after both decisions", ev.Kind, ev.Entry.Unit)
			}
		}
		for _, x := range []e2eUnit{u, w} {
			e = r.entry(x)
			want(t, e.State == train.EntryOnTrain && e.OpenReport == nil && len(e.Segments) == 1,
				"entry of %s %+v, want still on the train with its one segment and no report", x.location, e.EntryView)
		}
		want(t, len(r.titles("train.report", nil)) == 0 && r.actionCount(train.ActionBasicCheck) == 4,
			"reports %v, %d basic check records; want no report and no more than the four", r.titles("train.report", nil), r.actionCount(train.ActionBasicCheck))
	})
}

// TestGrantsAfterVoid shares a check capacity of one between two target branches and voids, in the steps before the
// checks start, a granted segment of main: its share goes to a later segment of main, which starts its check ahead of
// release's segment earlier in the order (Q-4).
func TestGrantsAfterVoid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tipR0 := commit('5')
		r := newE2ERig(t, map[string]string{"main": tipT0, "release": tipR0}, func(r *e2eRig) {
			r.ext.SetCapacity(r.project, external.Capacity{Provided: true})
		})
		b1, a0, f, a1 := newUnit("b1"), newUnit("a0"), newUnit("f"), newUnit("a1")
		for i, u := range []e2eUnit{b1, a0, f, a1} {
			r.w.replays(u.location, []string{u.location[len("/srv/worktrees/"):] + ".go"}, commit(byte('6'+i)))
		}
		// In the order of the claims: f and a1 are high priority, then b1 and a0 by sequence number. a0, f and a1 board
		// on main in that order.
		r.submit(b1, "release", train.PriorityNormal)
		r.submit(a0, "main", train.PriorityNormal)
		r.submit(f, "main", train.PriorityHigh)
		// A reading of one check: f starts alone. Its start ends after the reading began, so the reading does not
		// reflect it.
		r.ext.SetCapacity(r.project, external.Capacity{Provided: true, Available: 1})
		r.hold(externaltest.MethodStartCheck)
		r.poll()
		r.ext.SetCapacity(r.project, external.Capacity{Provided: true})
		r.clock.Advance(time.Second)
		r.release(externaltest.MethodStartCheck)
		want(t, r.segmentOf(f).State == train.SegmentChecking && len(r.calls(externaltest.MethodStartCheck)) == 1,
			"f %s after a reading of one, want it alone checking", r.segmentOf(f).State)
		r.submit(a1, "main", train.PriorityHigh)
		r.conclude(f, external.ConclusionFailed, external.Evidence{
			Check: "ci", Class: external.FailureCode, Retryable: true, Locations: []external.Location{{Path: "f.go"}},
		})
		r.poll()
		report := r.entry(f).OpenReport
		if report == nil {
			t.Fatalf("f %+v, want a report", r.entry(f).EntryView)
		}
		for _, u := range []e2eUnit{b1, a0, a1} {
			want(t, r.segmentOf(u).State == train.SegmentAwaitingCheck, "segment of %s %s, want awaiting its check", u.location, r.segmentOf(u).State)
		}

		// While the project is paused, the rebuild answer waits and a reading of one check is taken.
		if err := r.instance().Pause(r.ctx, r.project); err != nil {
			t.Fatalf("Pause: %v", err)
		}
		if _, err := r.instance().Answer(r.ctx, train.AnswerRequest{Project: r.project, Report: report.Number, Answer: train.RebuildAnswer{}}); err != nil {
			t.Fatalf("Answer: %v", err)
		}
		r.ext.SetCapacity(r.project, external.Capacity{Provided: true, Available: 1})
		r.poll()
		r.ext.SetCapacity(r.project, external.Capacity{Provided: true})
		r.clock.Advance(time.Second)
		starts, seen := len(r.calls(externaltest.MethodStartCheck)), r.lastEvent()

		// The resume's processing grants a1, the first claim, to main; its round then carries out the answer, voiding f
		// and a1, and a0 takes main's share ahead of b1. The rebuilds wait at their fetch.
		r.w.gate(steps.Fetch)
		if err := r.instance().Resume(r.ctx, r.project); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		r.settle()
		r.newEvents(&seen, "main", train.EventVoided, train.EventVoided)
		want(t, r.segmentOf(f).VoidReason == train.VoidAnswered && r.segmentOf(a1).VoidReason == train.VoidCascaded,
			"f voided for %q, a1 for %q; want the answer and cascaded", r.segmentOf(f).VoidReason, r.segmentOf(a1).VoidReason)
		want(t, r.segmentOf(a0).State == train.SegmentChecking && r.segmentOf(b1).State == train.SegmentAwaitingCheck,
			"a0 %s, b1 %s; want a0 checking ahead of b1", r.segmentOf(a0).State, r.segmentOf(b1).State)
		calls := r.calls(externaltest.MethodStartCheck)
		want(t, len(calls) == starts+1 && calls[len(calls)-1].Args[0] == r.segmentOf(a0).Branch,
			"StartCheck calls %+v, want one more, for a0", calls[starts:])
		r.poll()
		want(t, r.segmentOf(b1).State == train.SegmentAwaitingCheck && r.segmentOf(b1).CheckQueuePosition == 1,
			"b1 %+v, want first in the queue for capacity", r.segmentOf(b1))
	})
}

// TestRestartDuringReplay stops the module while the replay of the first walkthrough table runs and starts a new
// instance on the same database and doubles: the executor follows the command by its id, with no second start for
// its key, and the table goes on to landing (design-train "服务重启", first bullet).
func TestRestartDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newE2ERig(t, map[string]string{"main": tipT0})
		r.w.gate(steps.Replay)
		u := newUnit("u")
		r.w.replays(u.location, []string{"a.go"}, tipU1)
		r.submit(u, "main", train.PriorityNormal)
		r.running(steps.Replay)

		r.stop()
		r.start()
		r.settle()
		c := r.w.release(steps.Replay, nil)
		r.settle()
		replays := 0
		for _, o := range r.x.CommandRecords() {
			if callOf(o.Request.Argv).step == steps.Replay {
				replays++
			}
		}
		want(t, r.w.started(c.Request.Key) == 1 && replays == 1, "replay started %d times, %d replay commands; want one of each", r.w.started(c.Request.Key), replays)
		e, g := r.entry(u), r.segmentOf(u)
		want(t, e.State == train.EntryOnTrain && g.Base == tipT0 && g.Tip == tipU1, "entry %s, segment %+v; want on the train from %s to %s", e.State, g, tipT0, tipU1)

		r.poll()
		r.conclude(u, external.ConclusionPassed)
		r.poll()
		want(t, r.entry(u).State == train.EntryLanded && r.branch("main").Tip == tipU1, "entry %s, main at %s; want landed at %s", r.entry(u).State, r.branch("main").Tip, tipU1)
		r.quiet()
	})
}

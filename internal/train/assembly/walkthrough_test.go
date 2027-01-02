package assembly_test

import (
	"fmt"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/steps"
)

// The commits of the walkthrough besides tipT0.
const (
	tipU1 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	tipU2 = "cccccccccccccccccccccccccccccccccccccccc"
	tipU3 = "dddddddddddddddddddddddddddddddddddddddd"
	tipV1 = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	tipV3 = "ffffffffffffffffffffffffffffffffffffffff"
)

// TestWalkthrough drives the three tables of design-train "走查" through the module's operations and the doubles, and
// checks each row against the reader, the query kinds and the calls the doubles received.
func TestWalkthrough(t *testing.T) {
	t.Run("U alone", func(t *testing.T) { synctest.Test(t, walkAlone) })
	t.Run("segment 1 fails", func(t *testing.T) { synctest.Test(t, walkFailure) })
	t.Run("U held", func(t *testing.T) { synctest.Test(t, walkHold) })
}

// want fails t with the formatted message unless ok.
func want(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	if !ok {
		t.Errorf(format, args...)
	}
}

// segmentOf returns the last segment of u.
func (r *e2eRig) segmentOf(u e2eUnit) train.SegmentView {
	r.t.Helper()
	h := r.history(u)
	if len(h) == 0 {
		r.t.Fatalf("no segment of %s", u.id)
	}
	return h[len(h)-1]
}

func walkAlone(t *testing.T) {
	r := newE2ERig(t, map[string]string{"main": tipT0})
	r.w.gate(steps.Fetch, steps.Replay, steps.BasicCheck, steps.Push)
	u := newUnit("u")
	r.w.replays(u.location, []string{"a.go"}, tipU1)
	var seen int64

	// Rows 1 and 2 commit in the processing of the submit: the queue head starts building at once (property 16).
	res := r.submit(u, "main", train.PriorityNormal)
	e := r.entry(u)
	want(t, res.Seq == 1 && e.Seq == 1 && e.State == train.EntryBuilding, "entry after submit %+v, %+v; want sequence 1 building", res, e.EntryView)
	want(t, r.running(steps.Fetch)["target"] == "main" && r.actionCount(train.ActionFetch) == 1, "fetch of main not recorded and running")
	r.step(steps.Fetch)
	a := r.running(steps.Replay)
	want(t, a["base"] == tipT0 && a["location"] == u.location && r.actionCount(train.ActionReplay) == 1, "replay %v, want onto %s in %s", a, tipT0, u.location)
	r.newEvents(&seen, "main")

	// Row 3: the replay ends at U1, the basic check runs on U1.
	r.step(steps.Replay)
	a = r.running(steps.BasicCheck)
	want(t, a["commit"] == tipU1 && a["command"] == checkCommand && r.actionCount(train.ActionBasicCheck) == 1, "basic check %v, want on %s", a, tipU1)

	// Row 4: the basic check passes, U1 is pushed to the build's own branch.
	r.step(steps.BasicCheck)
	a = r.running(steps.Push)
	branch := a["branch"]
	want(t, a["commit"] == tipU1 && branch == steps.SegmentBranch(a["build"]) && r.actionCount(train.ActionPush) == 1, "push %v, want %s to its build's branch", a, tipU1)

	// Row 5: on the train; the next base is U1 in the view, the recorded tip stays T0.
	r.step(steps.Push)
	e, g, b := r.entry(u), r.segmentOf(u), r.branch("main")
	want(t, e.State == train.EntryOnTrain && len(e.Segments) == 1, "entry %+v, want on the train with one segment", e.EntryView)
	want(t, g.Position == 1 && g.Base == tipT0 && g.Tip == tipU1 && g.Branch == branch && g.State == train.SegmentAwaitingCheck,
		"segment %+v, want 1 from %s to %s awaiting its check", g, tipT0, tipU1)
	want(t, b.Tip == tipT0 && b.NextBase == tipU1, "main at %s with next base %s, want %s and %s", b.Tip, b.NextBase, tipT0, tipU1)
	link := fmt.Sprintf("https://forge.example/%s/branches/%s", r.project, branch)
	if es := r.newEvents(&seen, "main", train.EventBoarded); len(es) == 1 {
		p, ok := es[0].Payload.(train.BoardedPayload)
		want(t, ok && p.Branch == branch && p.BranchLink == link && g.BranchLink == link, "boarded %+v, segment link %s; want %s", es[0].Payload, g.BranchLink, link)
	}

	// Row 6: the check starts.
	r.hold(externaltest.MethodStartCheck)
	r.poll()
	g = r.segmentOf(u)
	want(t, g.State == train.SegmentChecking && g.CheckRequest == nil && r.actionCount(train.ActionStartCheck) == 1, "segment %+v, want checking with its start recorded", g)

	// Row 7: the segment keeps the request's reference and link.
	r.release(externaltest.MethodStartCheck)
	g = r.segmentOf(u)
	want(t, g.CheckRequest != nil && g.CheckRequest.Ref == "request-1" && g.CheckRequest.Link != "", "segment's request %+v, want request-1 with its link", g.CheckRequest)
	starts := r.calls(externaltest.MethodStartCheck)
	want(t, len(starts) == 1 && slices.Equal(starts[0].Args, []any{branch, tipU1, "main"}), "StartCheck calls %+v, want (%s, %s, main)", starts, branch, tipU1)

	// Row 8: passed at the head on main's tip: the landing intent and the fast-forward.
	r.conclude(u, external.ConclusionPassed)
	r.hold(externaltest.MethodFastForward)
	r.poll()
	g = r.segmentOf(u)
	want(t, g.State == train.SegmentPassed && g.LandingIntent && r.actionCount(train.ActionFastForward) == 1, "segment %+v, want passed with a landing intent", g)

	// Row 9: landed; main at U1; the request is closed and the branch deleted.
	r.release(externaltest.MethodFastForward)
	e, g, b = r.entry(u), r.segmentOf(u), r.branch("main")
	want(t, e.State == train.EntryLanded && g.State == train.SegmentLanded && b.Tip == tipU1 && b.LastLanded != nil && b.LastLanded.Unit == u.id,
		"entry %s, segment %s, main at %s, last landed %+v; want both landed at %s", e.State, g.State, b.Tip, b.LastLanded, tipU1)
	if es := r.newEvents(&seen, "main", train.EventLanded); len(es) == 1 {
		p, ok := es[0].Payload.(train.LandedPayload)
		want(t, ok && p.CheckRequest != nil && *p.CheckRequest == *g.CheckRequest && len(p.Checks) == 1 && p.Checks[0].Link != "" && !p.Checks[0].EndedAt.IsZero(),
			"landed %+v, want the request and its run with link and times", es[0].Payload)
	}
	want(t, r.actionCount(train.ActionCloseCheckRequest) == 1 && r.actionCount(train.ActionDeleteBranch) == 1, "close and delete not recorded")
	ff, closes, deletes := r.calls(externaltest.MethodFastForward), r.calls(externaltest.MethodCloseCheckRequest), r.calls(externaltest.MethodDeleteBranch)
	want(t, len(ff) == 1 && slices.Equal(ff[0].Args, []any{"main", tipT0, tipU1}), "FastForward calls %+v, want (main, %s, %s)", ff, tipT0, tipU1)
	want(t, len(closes) == 1 && len(deletes) == 1 && slices.Equal(deletes[0].Args, []any{branch}), "close %+v, delete %+v", closes, deletes)
	r.quiet()
}

// walkOpening builds the start of the second and third tables: U's segment 1 from T0 to U1 and V's segment 2 from U1
// to V1, both checking. The replays after these give U3 and V3. It returns the number of the last event.
func walkOpening(t *testing.T) (r *e2eRig, u, v e2eUnit, seen int64) {
	r = newE2ERig(t, map[string]string{"main": tipT0})
	u, v = newUnit("u"), newUnit("v")
	r.w.replays(u.location, []string{"a.go"}, tipU1, tipU3)
	r.w.replays(v.location, []string{"b.go"}, tipV1, tipV3)
	r.submit(u, "main", train.PriorityNormal)
	r.poll()
	r.submit(v, "main", train.PriorityNormal)
	r.poll()
	for i, c := range []struct {
		u         e2eUnit
		base, tip string
	}{{u, tipT0, tipU1}, {v, tipU1, tipV1}} {
		e, g := r.entry(c.u), r.segmentOf(c.u)
		want(t, e.State == train.EntryOnTrain && e.Seq == int64(i+1) && g.Position == i+1 && g.Base == train.Commit(c.base) &&
			g.Tip == train.Commit(c.tip) && g.State == train.SegmentChecking && g.CheckRequest != nil,
			"entry %+v, segment %+v; want on the train, sequence and position %d from %s to %s, checking", e.EntryView, g, i+1, c.base, c.tip)
	}
	r.newEvents(&seen, "main", train.EventBoarded, train.EventBoarded)
	return r, u, v, seen
}

// walkFailure walks the second table.
func walkFailure(t *testing.T) {
	r, u, v, seen := walkOpening(t)
	voided := []train.SegmentView{r.segmentOf(u), r.segmentOf(v)}
	r.w.gate(steps.Fetch, steps.Replay, steps.BasicCheck, steps.Push)

	// Row 1: segment 1 fails in a file U changes; report 1 goes to the author.
	r.conclude(u, external.ConclusionFailed, external.Evidence{
		Check: "ci", Class: external.FailureCode, Retryable: true, Locations: []external.Location{{Path: "a.go"}},
	})
	r.poll()
	e, g := r.entry(u), r.segmentOf(u)
	want(t, g.State == train.SegmentFailed && e.State == train.EntryAwaitingAnswer && e.OpenReport != nil && e.OpenReport.Number == 1 &&
		e.OpenReport.Reason == train.ReasonCheckFailedRelated && e.OpenReport.Answer == "",
		"segment %s, entry %+v; want failed, awaiting the answer to report 1 of a related failure", g.State, e.EntryView)
	want(t, r.segmentOf(v).State == train.SegmentChecking, "segment 2 %s, want checking", r.segmentOf(v).State)
	r.newEvents(&seen, "main", train.EventNeedsAuthor)
	want(t, len(r.titles("train.report", map[string]any{"unanswered": true})) == 1, "want report 1 unanswered")
	if e.OpenReport == nil {
		t.FailNow()
	}

	// Rows 2 and 3 commit in the processing of the answer: both segments are voided, U is the queue head again and
	// starts building on T0, the base of its fixed segment.
	if _, err := r.instance().Answer(r.ctx, train.AnswerRequest{
		Project: r.project, Report: e.OpenReport.Number, Answer: train.FixAnswer{Base: tipT0, Tip: tipU2},
	}); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	r.settle()
	reasons := map[train.SegmentID]train.VoidReason{voided[0].ID: train.VoidAnswered, voided[1].ID: train.VoidCascaded}
	for _, ev := range r.newEvents(&seen, "main", train.EventVoided, train.EventVoided) {
		p, ok := ev.Payload.(train.VoidedPayload)
		want(t, ok && ev.Segment != nil && p.Reason == reasons[ev.Segment.ID] && p.Next == train.NextQueued, "voided %+v of %+v", ev.Payload, ev.Segment)
	}
	for i, x := range []e2eUnit{u, v} {
		s := r.history(x)[0]
		want(t, s.ID == voided[i].ID && s.State == train.SegmentVoided && s.VoidReason == reasons[s.ID],
			"segment %s %s for %q, want voided for %q", s.ID, s.State, s.VoidReason, reasons[voided[i].ID])
	}
	e, ev := r.entry(u), r.entry(v)
	want(t, e.State == train.EntryBuilding && e.Seq == 1 && ev.State == train.EntryQueued && ev.Seq == 2 && ev.QueuePosition == 1,
		"entries %s with sequence %d and %s with sequence %d at %d; want U building with 1 and V first in the queue with 2",
		e.State, e.Seq, ev.State, ev.Seq, ev.QueuePosition)
	want(t, r.branch("main").NextBase == tipT0 && len(r.titles("train.report", map[string]any{"unanswered": true})) == 0,
		"next base %s with reports unanswered; want %s and report 1 answered", r.branch("main").NextBase, tipT0)
	// Segment 1's check has ended with its failure; only segment 2's, still running, is cancelled.
	var running string
	if voided[1].CheckRequest != nil {
		running = voided[1].CheckRequest.Ref
	}
	var cancelled []string
	for _, c := range r.calls(externaltest.MethodCancelCheck) {
		for _, a := range c.Args {
			ref, _ := a.(external.CheckRequestRef)
			cancelled = append(cancelled, ref.Ref)
		}
	}
	want(t, r.actionCount(train.ActionCancelCheck) == 1 && slices.Equal(cancelled, []string{running}),
		"%d cancel-check records, requests cancelled %v; want only segment 2's check %s cancelled",
		r.actionCount(train.ActionCancelCheck), cancelled, running)
	var deleted []any
	for _, c := range r.calls(externaltest.MethodDeleteBranch) {
		deleted = append(deleted, c.Args...)
	}
	want(t, r.actionCount(train.ActionCloseCheckRequest) == 2 && r.actionCount(train.ActionDeleteBranch) == 2 &&
		len(r.calls(externaltest.MethodCloseCheckRequest)) == 2 && len(deleted) == 2 &&
		slices.ContainsFunc(deleted, func(b any) bool { return b == voided[0].Branch }) &&
		slices.ContainsFunc(deleted, func(b any) bool { return b == voided[1].Branch }),
		"closes %+v, deleted %v; want both requests closed and both branches deleted", r.calls(externaltest.MethodCloseCheckRequest), deleted)
	want(t, r.running(steps.Fetch)["target"] == "main", "no fetch of main")
	r.step(steps.Fetch)
	a := r.running(steps.Replay)
	want(t, a["base"] == tipT0 && a["fixed-base"] == tipT0 && a["fixed-tip"] == tipU2 && a["location"] == u.location,
		"replay %v, want the fixed segment from %s to %s re-committed onto %s", a, tipT0, tipU2, tipT0)

	// Row 4: the re-commit ends at U3, a commit other than U2; the basic check runs on U3.
	r.step(steps.Replay)
	a = r.running(steps.BasicCheck)
	want(t, a["commit"] == tipU3 && a["location"] == u.location, "basic check %v, want on %s", a, tipU3)

	// Row 5: the basic check passes; U3 is pushed.
	r.step(steps.BasicCheck)
	a = r.running(steps.Push)
	want(t, a["commit"] == tipU3 && a["branch"] == steps.SegmentBranch(a["build"]), "push %v, want %s to its build's branch", a, tipU3)

	// Rows 6 and 7: U boards with segment 3 from T0 to U3; V is the queue head and starts building on U3.
	r.step(steps.Push)
	e, g = r.entry(u), r.segmentOf(u)
	want(t, e.State == train.EntryOnTrain && g.ID != voided[0].ID && g.Position == 1 && g.Base == tipT0 && g.Tip == tipU3 &&
		g.State == train.SegmentAwaitingCheck && len(r.branch("main").Train) == 1,
		"entry %s, segment %+v; want on the train alone, a new segment at 1 from %s to %s awaiting its check", e.State, g, tipT0, tipU3)
	r.newEvents(&seen, "main", train.EventBoarded)
	want(t, r.entry(v).State == train.EntryBuilding && r.running(steps.Fetch)["target"] == "main", "V %s, want building with its fetch", r.entry(v).State)
	r.step(steps.Fetch)
	a = r.running(steps.Replay)
	want(t, a["base"] == tipU3 && a["fixed-base"] == "" && a["location"] == v.location, "replay %v, want V's approved commits onto %s", a, tipU3)

	// The steps after these are those of the first table.
	r.step(steps.Replay)
	r.step(steps.BasicCheck)
	r.step(steps.Push)
	r.poll()
	r.conclude(u, external.ConclusionPassed)
	r.conclude(v, external.ConclusionPassed)
	r.poll()
	want(t, r.entry(u).State == train.EntryLanded && r.entry(v).State == train.EntryLanded && r.branch("main").Tip == tipV3,
		"entries %s and %s, main at %s; want both landed at %s", r.entry(u).State, r.entry(v).State, r.branch("main").Tip, tipV3)
	r.newEvents(&seen, "main", train.EventBoarded, train.EventLanded, train.EventLanded)
	ff := r.calls(externaltest.MethodFastForward)
	want(t, len(ff) == 2 && slices.Equal(ff[0].Args, []any{"main", tipT0, tipU3}) && slices.Equal(ff[1].Args, []any{"main", tipU3, tipV3}),
		"FastForward calls %+v, want from %s to %s to %s", ff, tipT0, tipU3, tipV3)
	r.quiet()
}

// walkHold walks the third table.
func walkHold(t *testing.T) {
	r, u, v, seen := walkOpening(t)

	// Row 1: U is held; with a segment on the train it blocks from now on, and with no script step of the train in
	// its build location it yields at once.
	at := r.clock.Now()
	if _, err := r.instance().Hold(r.ctx, r.project, u.id); err != nil {
		t.Fatalf("Hold: %v", err)
	}
	r.settle()
	e := r.entry(u)
	want(t, e.State == train.EntryOnTrain && e.Held && e.HeldSince.Equal(at) && e.BlockingSince.Equal(at),
		"entry %+v, want on the train, held and blocking since %s", e.EntryView, at)
	if es := r.newEvents(&seen, "main", train.EventYielded); len(es) == 1 {
		p, ok := es[0].Payload.(train.YieldedPayload)
		want(t, ok && p.Cause == train.YieldHold && !p.NotRestored, "yielded %+v, want for the hold, restored", es[0].Payload)
	}

	// Row 2: both pass; segment 1 is at the head but U is held, so nothing lands. The view names U as the blocker
	// with one segment behind it.
	r.conclude(u, external.ConclusionPassed)
	r.conclude(v, external.ConclusionPassed)
	r.poll()
	want(t, r.segmentOf(u).State == train.SegmentPassed && r.segmentOf(v).State == train.SegmentPassed && r.actionCount(train.ActionFastForward) == 0,
		"segments %s and %s with a fast-forward; want both passed and none", r.segmentOf(u).State, r.segmentOf(v).State)
	b := r.branch("main")
	want(t, len(b.Blockers) == 1 && b.Blockers[0].Unit == u.id && b.Blockers[0].Place == train.BlockerOnTrain && b.Blockers[0].SegmentsBehind == 1 &&
		b.Blockers[0].Since.Equal(at), "blockers %+v, want U on the train since %s with one segment behind", b.Blockers, at)
	r.newEvents(&seen, "main")

	// Row 3: U is released; both times are cleared; segment 1's base is still main's tip T0, and main is
	// fast-forwarded to U1.
	r.hold(externaltest.MethodFastForward)
	if _, err := r.instance().Release(r.ctx, r.project, u.id); err != nil {
		t.Fatalf("Release: %v", err)
	}
	r.settle()
	e, g := r.entry(u), r.segmentOf(u)
	want(t, !e.Held && e.HeldSince.IsZero() && e.BlockingSince.IsZero() && g.Base == tipT0 && g.LandingIntent && r.actionCount(train.ActionFastForward) == 1,
		"entry %+v, segment %+v; want released with its times cleared and the fast-forward from %s recorded", e.EntryView, g, tipT0)

	// Row 4: landed; segment 2 is the head on main's tip U1, and main is fast-forwarded from U1 to V1.
	r.releaseHeld(externaltest.MethodFastForward)
	e, g, b = r.entry(u), r.segmentOf(v), r.branch("main")
	want(t, e.State == train.EntryLanded && r.segmentOf(u).State == train.SegmentLanded && b.Tip == tipU1 && len(b.Train) == 1 && b.Train[0].ID == g.ID &&
		g.Position == 1 && g.Base == tipU1 && g.LandingIntent && r.actionCount(train.ActionFastForward) == 2,
		"entry %s, main at %s, segment 2 %+v; want U landed at %s and the fast-forward of segment 2 at the head, at 1, recorded", e.State, b.Tip, g, tipU1)
	r.newEvents(&seen, "main", train.EventLanded)
	r.release(externaltest.MethodFastForward)
	want(t, r.entry(v).State == train.EntryLanded && r.branch("main").Tip == tipV1, "V %s, main at %s; want landed at %s", r.entry(v).State, r.branch("main").Tip, tipV1)
	r.newEvents(&seen, "main", train.EventLanded)
	ff := r.calls(externaltest.MethodFastForward)
	want(t, len(ff) == 2 && slices.Equal(ff[0].Args, []any{"main", tipT0, tipU1}) && slices.Equal(ff[1].Args, []any{"main", tipU1, tipV1}),
		"FastForward calls %+v, want from %s to %s to %s", ff, tipT0, tipU1, tipV1)
	r.quiet()
}

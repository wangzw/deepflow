package executor

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/steps"
)

// testEntry returns an unfinished boarding entry seq of project on target, with a build in progress of segment
// build unless it is 0 and a fixed segment when fixed is set.
func testEntry(project ids.ProjectID, seq int64, target string, build int64, fixed bool) store.EntryRecord {
	e := store.EntryRecord{
		Project: project, Seq: seq, Unit: ids.ItemID(fmt.Sprintf("unit-%d", seq)), Approval: "approval", Target: target,
		Priority: train.PriorityNormal, Range: train.CommitRange{From: commitA, To: commitB}, State: train.EntryBuilding,
		StateSince: testStart, SubmittedAt: testStart,
	}
	if build != 0 {
		e.Build = &store.Build{Segment: build, Base: commitA}
	}
	if fixed {
		e.Fix = &store.FixedSegment{Base: commitA, Tip: commitB}
	}
	return e
}

func testSegment(number, entry int64, state train.SegmentState) store.SegmentRecord {
	return store.SegmentRecord{
		Project: testProject, Number: number, Entry: entry, Target: "main", Base: commitA, Tip: commitB,
		Branch: fmt.Sprintf("train/%d", number), State: state, BuildStartedAt: testStart,
	}
}

// TestRefStepsKeepLists checks that a sweep keeps the build refs of the segments on the train and of the builds in
// progress on every target branch of its project and the fixed refs of its unfinished entries with a fixed segment,
// and no other; and that a ref step's failures, the project sandbox's included, keep it running and reach no core.
func TestRefStepsKeepLists(t *testing.T) {
	env := newStepEnv(t)
	landed := testEntry(testProject, 8, "main", 0, true)
	landed.State, landed.EndedAt = train.EntryLanded, testStart
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		for _, e := range []store.EntryRecord{
			testEntry(testProject, 4, "main", 9, true), testEntry(testProject, 5, "main", 0, false),
			testEntry(testProject, 6, "release", 11, false), landed, testEntry(otherProject, 14, "main", 12, true),
		} {
			if err := env.repo.PutEntry(ctx, tx, e); err != nil {
				return err
			}
		}
		for _, g := range []store.SegmentRecord{
			testSegment(7, 5, train.SegmentAwaitingCheck), testSegment(5, 8, train.SegmentLanded), testSegment(6, 5, train.SegmentVoided),
		} {
			if err := env.repo.PutSegment(ctx, tx, g); err != nil {
				return err
			}
		}
		return nil
	})
	res := env.exec.runStep(env.ctx, env.addStep(t, "sweep/build/9", train.ActionSweepRefs, nil), func() {})
	want := steps.SweepRequest{Repo: mainClone, KeepBuilds: []string{"11", "7", "9"}, KeepEntries: []string{"4"}}.Args()
	var got []string
	if starts := env.box.starts(); len(starts) == 1 {
		got = slices.Sorted(slices.Values(starts[0].Args))
	}
	if slices.Sort(want); !slices.Equal(got, want) || res.input != nil || res.failure != nil {
		t.Errorf("sweep started with %q, ending with %#v, %+v; want %q and no input or failure", got, res.input, res.failure, want)
	}

	env.box.script["ResumeProjectSandbox"] = []any{port.ErrBackendUnreachable}
	env.box.ends = func(port.StepRequest) fakeEnd {
		return exited(steps.Hold, steps.OutcomeError, steps.ReasonRefUpdateFailed, nil)
	}
	for _, want := range []train.BlockedClass{train.BlockedSandboxBackend, train.BlockedOther} {
		r := env.addStep(t, ids.IdempotencyKey("hold/4/"+string(want)), train.ActionHoldRef, nil)
		if res := env.exec.runStep(env.ctx, r, func() {}); res.input != nil || res.failure == nil || res.failure.class != want {
			t.Errorf("hold failing as %s: input %#v, failure %+v; want no input and a failure of that class", want, res.input, res.failure)
		}
	}
}

// TestRefStepRedoneAfterFailure checks that a ref step whose command ended without success, with an error document
// or lost, stays running and starts a new command at its next try, under the exec key of that try, and that its
// record ends without an input once the new command succeeds.
func TestRefStepRedoneAfterFailure(t *testing.T) {
	env := newStepEnv(t)
	lost := fakeEnd{status: port.CommandStatus{State: port.CommandEnded, EndReason: port.EndLost, ConfirmedStarted: true}}
	for _, c := range []struct {
		key   ids.IdempotencyKey
		kind  train.ActionKind
		first fakeEnd
	}{
		{"sweep/build/7", train.ActionSweepRefs, exited(steps.Sweep, steps.OutcomeError, steps.ReasonRefDeleteFailed, nil)},
		{"drop/build/7", train.ActionDropRefs, exited(steps.Drop, steps.OutcomeError, steps.ReasonRefDeleteFailed, nil)},
		{"hold/4", train.ActionHoldRef, lost},
	} {
		r := env.addStep(t, c.key, c.kind, nil)
		env.box.ends = func(q port.StepRequest) fakeEnd {
			if q.Key == execKey(r) {
				return c.first
			}
			return okEnd(steps.Name(q.Args[0]))
		}
		env.exec.settle(env.ctx, r, env.exec.runStep(env.ctx, r, func() {}))
		failed := env.record(t, c.key)
		if !failed.FinishedAt.IsZero() || failed.Attempts != r.Attempts+1 || failed.BlockedClass != train.BlockedOther {
			t.Errorf("%s after its command failed: %+v; want it running after one more attempt, class other", c.key, failed)
		}
		before := len(env.box.starts())
		res := env.exec.runStep(env.ctx, failed, func() {})
		env.exec.settle(env.ctx, failed, res)
		starts := env.box.starts()[before:]
		key := ids.IdempotencyKey(fmt.Sprintf("train/%s/%d/%d", testProject, r.Seq, r.Attempts+1))
		if len(starts) != 1 || starts[0].Key != key || res.input != nil || res.failure != nil {
			t.Errorf("%s tried again: starts %+v, input %#v, failure %+v; want one start under %s, no input or failure",
				c.key, starts, res.input, res.failure, key)
		}
		if done := env.record(t, c.key); done.FinishedAt.IsZero() {
			t.Errorf("%s after its new command succeeded: %+v; want it finished", c.key, done)
		}
	}
}

// TestSweepBeforeLaterReplay checks that a replay recorded after a sweep starts its command only after the sweep
// started its own, so that exec runs it after the sweep on the main clone; that the build of a replay started
// before the sweep and still running is among the builds the sweep keeps; and that a started command is written
// into its record before it is followed.
func TestSweepBeforeLaterReplay(t *testing.T) {
	env := newStepEnv(t)
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		return env.repo.PutEntry(ctx, tx, testEntry(testProject, 4, "main", 7, false))
	})
	release := make(chan struct{})
	held := false
	env.box.ends = func(q port.StepRequest) fakeEnd {
		end := okEnd(steps.Name(q.Args[0]))
		if !held {
			held, end.hold = true, release
		}
		return end
	}
	earlier := env.addStep(t, "replay/4/7", train.ActionReplay, nil)
	sweep := env.addStep(t, "sweep/build/8", train.ActionSweepRefs, nil)
	later := env.addStep(t, "replay/5/8", train.ActionReplay, nil)
	tried := make(chan ids.IdempotencyKey, 16)
	env.exec.afterTry = func(key ids.IdempotencyKey) { tried <- key }
	if err := env.exec.Start(env.ctx, &inputLine{repo: env.repo}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(env.ctx), bound)
		defer cancel()
		if err := env.exec.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	for range 3 {
		select {
		case <-tried:
		case <-time.After(bound):
			t.Fatal("the sweep, the later replay and the start sweep were not tried")
		}
	}
	var sources []string
	starts := env.box.starts()
	for _, q := range starts {
		sources = append(sources, q.Source)
	}
	want := []string{platformSource(earlier), platformSource(sweep), platformSource(later)}
	if len(sources) < 3 || !slices.Equal(sources[:3], want) || !slices.Contains(starts[1].Args, "--keep-build=7") {
		t.Errorf("starts %+v; want them from %q in that order, the sweep keeping build 7", starts, want)
	}
	command := ids.CommandID(fmt.Sprintf("cmd/train/%s/%d/0", testProject, earlier.Seq))
	if r := env.record(t, earlier.Key); r.CommandID != command || r.Step != "running" {
		t.Errorf("earlier replay while it runs: command %q, step %q; want %q written before it is followed", r.CommandID, r.Step, command)
	}
	close(release)
	select {
	case key := <-tried:
		if key != earlier.Key {
			t.Errorf("tried %q when the earlier replay was released", key)
		}
	case <-time.After(bound):
		t.Fatal("the earlier replay did not end")
	}
}

func platformSource(r store.ActionRecord) string {
	return fmt.Sprintf("train/%s/%d", r.Project, r.Seq)
}

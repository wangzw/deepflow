package command

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// lookupDefect is the log message of a lookup by key that failed as a defect.
const lookupDefect = "command: defect: looking a command up by key"

// failedLookup is a relaunched step whose lookup by key failed.
type failedLookup struct {
	r    *rig
	sink *logSink
	rec  Record
	req  exec.StartRequest
	// next is the step started after it on the same main clone; empty without a main clone.
	next ids.CommandID
	// res and err answer the Relaunch call of the step.
	res exec.StartResult
	err error
}

// failLookup relaunches a step whose resend is refused, so that it is looked up by key, and makes
// the lookup fail with lookupErr on path: made by the Relaunch call, with or without a main clone,
// made again in the background after the backend was unreachable, or made by the resend at its turn
// in its main clone's queue.
func failLookup(t *testing.T, path string, lookupErr error) failedLookup {
	t.Helper()
	sink := &logSink{}
	r := newRig(t, withLogger(sink))
	step := func(key string) exec.StartRequest {
		req := r.req(key)
		req.Origin = exec.OriginID(key)
		if path != "relaunch without a main clone" {
			req.MainClone = "/repo/main"
		}
		return req
	}
	f := failedLookup{r: r, sink: sink, req: step("resent")}
	r.delivery.refuse("resent", exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent})
	f.rec = r.interrupted(f.req, time.Now().Add(-time.Hour))
	relaunchedUnknown := func(what string) {
		t.Helper()
		if f.err != nil || !f.res.Unknown || f.res.State != exec.CommandStarting {
			t.Fatalf("%s: %+v, %v; want starting with an unknown outcome", what, f.res, f.err)
		}
	}
	queued := func() ids.CommandID {
		t.Helper()
		next := r.start(step("next"))
		if next.State != exec.CommandQueued {
			t.Fatalf("the next step: %+v, want queued", next)
		}
		return next.ID
	}
	switch path {
	case "relaunch", "relaunch without a main clone":
		r.sb.failLookups(lookupErr)
		f.res, f.err = r.svc.Relaunch(r.ctx, f.rec.ID)
		if path == "relaunch" {
			f.next = r.start(step("next")).ID
		}
	case "lookup made again":
		r.sb.setLookupDown(true)
		f.res, f.err = r.svc.Relaunch(r.ctx, f.rec.ID)
		relaunchedUnknown("Relaunch with the lookup unreachable")
		f.next = queued()
		r.sb.failLookups(lookupErr)
	case "resend at its turn":
		head := r.start(step("head"))
		if head.State != exec.CommandRunning {
			t.Fatalf("the head: %+v, want running", head)
		}
		f.res, f.err = r.svc.Relaunch(r.ctx, f.rec.ID)
		relaunchedUnknown("Relaunch behind the head")
		f.next = queued()
		r.sb.failLookups(lookupErr)
		if err := r.fake.Exit(r.record(head.ID).BackendCommandID, 0); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown path %q", path)
	}
	return f
}

// TestPermanentLookupFailure checks a lookup by key for a resend that fails other than because the
// backend is unreachable, on every path that makes one. An answer that the backend sandbox or the
// command is not there ends the step lost and never confirmed started, and the next step on the same
// main clone runs. Any other failure is a defect: it is logged once, the lookup is not made again,
// the step stays starting in its place, holding its main clone's queue, and callers are answered as
// starting with an outcome that is not known.
func TestPermanentLookupFailure(t *testing.T) {
	paths := []string{"relaunch", "relaunch without a main clone", "lookup made again", "resend at its turn"}
	for _, path := range paths {
		for _, notThere := range []error{sandbox.ErrSandboxNotFound, sandbox.ErrCommandNotFound} {
			t.Run(path+"/"+className(notThere), func(t *testing.T) {
				f := failLookup(t, path, fmt.Errorf("recordingSandboxes: listing commands: %w", notThere))
				r := f.r
				if strings.HasPrefix(path, "relaunch") && (f.err != nil || f.res.ID != f.rec.ID || f.res.State != exec.CommandFinished) {
					t.Fatalf("Relaunch: %+v, %v; want %s finished", f.res, f.err, f.rec.ID)
				}
				eventually(t, "the step is recorded finished", func() bool { return r.record(f.rec.ID).State == exec.CommandFinished })
				if got := r.record(f.rec.ID); got.Reason != exec.EndLost || got.ConfirmedStarted || got.FinishedAt == nil {
					t.Fatalf("record %+v, want lost and never confirmed started", got)
				}
				if f.next != "" {
					eventually(t, "the next step on the same main clone runs", func() bool {
						return r.record(f.next).State == exec.CommandRunning
					})
				}
			})
		}

		t.Run(path+"/defect", func(t *testing.T) {
			const raw = "recordingSandboxes: listing commands"
			f := failLookup(t, path, fmt.Errorf("%s: %w", raw, sandbox.ErrInvalidRequest))
			r := f.r
			unknown := func(what string, res exec.StartResult, err error) {
				t.Helper()
				if err != nil || res.ID != f.rec.ID || !res.Unknown || res.State != exec.CommandStarting || res.Cause == nil {
					t.Fatalf("%s: %+v, %v; want %s starting with an unknown outcome", what, res, err, f.rec.ID)
				}
				if strings.Contains(res.Cause.Error(), raw) {
					t.Fatalf("%s: the cause carries the sandbox module's text: %v", what, res.Cause)
				}
			}
			eventually(t, "the defect is logged", func() bool { return f.sink.count(lookupDefect, "invalid request") >= 1 })
			if strings.HasPrefix(path, "relaunch") {
				unknown("Relaunch", f.res, f.err)
			}
			res, err := r.svc.Relaunch(r.ctx, f.rec.ID)
			unknown("Relaunch after the defect", res, err)
			res, err = r.svc.Start(r.ctx, f.req)
			unknown("Start under the key after the defect", res, err)
			if err := r.svc.Close(); err != nil {
				t.Fatal(err)
			}
			if n := r.sb.failedLookups(); n != 1 {
				t.Errorf("the failing lookup was made %d times, want 1", n)
			}
			if n := f.sink.count(lookupDefect, ""); n != 1 {
				t.Errorf("the defect is logged %d times, want 1", n)
			}
			if got := r.record(f.rec.ID); fmt.Sprint(got) != fmt.Sprint(f.rec) {
				t.Errorf("record changed after the defect: %+v, was %+v", got, f.rec)
			}
			if f.next != "" {
				if got := r.record(f.next); got.State != exec.CommandQueued {
					t.Errorf("the next step on the same main clone: %+v, want queued", got)
				}
			}
			if logs := f.sink.all(); strings.Contains(logs, raw) {
				t.Errorf("the log carries the sandbox module's text:\n%s", logs)
			}
		})
	}
}

package command

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// TestQueueOrder checks the main clone queue alone: registration order, the head, skipping a
// command at its turn, placing a resend without a duplicate, behind the head and by creation among
// the rest, and that clones and tenants have queues of their own.
func TestQueueOrder(t *testing.T) {
	var qs queues
	x := queueKey{tenant: "tenant-a", clone: "/repo/x"}
	at := func(s int) time.Time { return time.Unix(int64(s), 0) }
	tick := 100
	join := func(k queueKey, id ids.CommandID) bool {
		var busy bool
		tick++
		qs.register(k, at(tick), func(b bool) (ids.CommandID, bool) {
			busy = b
			return id, true
		})
		return busy
	}
	var offered []ids.CommandID
	offer := func(skip ...ids.CommandID) func(ids.CommandID) bool {
		return func(id ids.CommandID) bool {
			offered = append(offered, id)
			return !slices.Contains(skip, id)
		}
	}
	advance := func(k queueKey, ended ids.CommandID, skip ...ids.CommandID) []ids.CommandID {
		offered = nil
		qs.advance(k, ended, offer(skip...))
		return offered
	}
	a, b, c, d, e := ids.CommandID("a"), ids.CommandID("b"), ids.CommandID("c"), ids.CommandID("d"), ids.CommandID("e")

	if join(x, a) {
		t.Fatal("first command: queue busy")
	}
	for _, id := range []ids.CommandID{b, c, d} {
		if !join(x, id) {
			t.Fatalf("command %s: queue not busy", id)
		}
	}
	qs.register(x, at(tick), func(bool) (ids.CommandID, bool) { return "", false })

	if got := advance(x, c); len(got) != 0 {
		t.Fatalf("a command behind the head left: offered %v", got)
	}
	if got := advance(x, a, b); !slices.Equal(got, []ids.CommandID{b, d}) {
		t.Fatalf("head ended: offered %v, want b skipped then d", got)
	}
	if !join(x, e) {
		t.Fatal("e joined while d is the head: queue not busy")
	}
	if got := advance(x, "unknown"); len(got) != 0 {
		t.Fatalf("an unknown command left: offered %v", got)
	}
	if got := advance(x, d); !slices.Equal(got, []ids.CommandID{e}) {
		t.Fatalf("d ended: offered %v, want e", got)
	}
	if got := advance(x, e); len(got) != 0 {
		t.Fatalf("last command ended: offered %v", got)
	}
	if join(x, "f") {
		t.Fatal("empty queue: busy")
	}
	if !qs.place(x, "f", at(1)) {
		t.Fatal("f placed again as the head: not reported the head")
	}
	if qs.place(x, "g", at(2)) {
		t.Fatal("g placed behind the head f: reported the head")
	}
	if got := advance(x, "f"); !slices.Equal(got, []ids.CommandID{"g"}) {
		t.Fatalf("f ended after f was placed again and g placed: offered %v, want g", got)
	}
	if got := advance(x, "g"); len(got) != 0 {
		t.Fatalf("g ended: offered %v, want none", got)
	}

	z := queueKey{tenant: "tenant-a", clone: "/repo/z"}
	if !qs.place(z, "head", at(50)) {
		t.Fatal("a resend placed into an empty queue: not the head")
	}
	join(z, "new")
	for _, p := range []struct {
		id ids.CommandID
		at int
	}{{"r30", 30}, {"r10", 10}, {"r40", 40}} {
		if qs.place(z, p.id, at(p.at)) {
			t.Fatalf("%s placed behind a head created later: reported the head", p.id)
		}
	}
	var order []ids.CommandID
	for head := ids.CommandID("head"); ; {
		got := advance(z, head)
		if len(got) == 0 {
			break
		}
		order = append(order, got...)
		head = got[len(got)-1]
	}
	if want := []ids.CommandID{"r10", "r30", "r40", "new"}; !slices.Equal(order, want) {
		t.Fatalf("turns after the head %v, want %v", order, want)
	}

	for _, k := range []queueKey{{tenant: "tenant-a", clone: "/repo/y"}, {tenant: "tenant-b", clone: "/repo/x"}} {
		if join(k, "g") {
			t.Fatalf("queue %+v is busy with another queue's command", k)
		}
	}
}

// TestStartQueuesBehindMainClone checks that a second step of one main clone is queued and not
// requested, while steps of another clone or of no clone start at once.
func TestStartQueuesBehindMainClone(t *testing.T) {
	r := newRig(t)
	step := func(key, clone string) exec.StartRequest {
		req := r.req(key)
		req.MainClone = clone
		return req
	}
	if res := r.start(step("a", "/repo/main")); res.State != exec.CommandRunning {
		t.Fatalf("first step: %+v, want running", res)
	}
	second := r.start(step("b", "/repo/main"))
	if second.State != exec.CommandQueued {
		t.Fatalf("second step: %+v, want queued", second)
	}
	if rec := r.record(second.ID); rec.State != exec.CommandQueued || !rec.Queued || rec.BackendCommandID != "" {
		t.Fatalf("second step's record %+v, want queued", rec)
	}
	if again := r.start(step("b", "/repo/main")); again.ID != second.ID || again.State != exec.CommandQueued {
		t.Fatalf("second step again: %+v, want %s queued", again, second.ID)
	}
	if n := len(r.sb.runs()); n != 1 {
		t.Fatalf("Run called %d times, want 1", n)
	}
	for _, req := range []exec.StartRequest{step("c", "/repo/other"), step("d", "")} {
		if res := r.start(req); res.State != exec.CommandRunning {
			t.Fatalf("step %s of clone %q: %+v, want running", req.Key, req.MainClone, res)
		}
	}
	if res := r.start(step("e", "/repo/main")); res.State != exec.CommandQueued {
		t.Fatalf("third step of the first clone: %+v, want queued", res)
	}
	if n := len(r.sb.runs()); n != 3 {
		t.Fatalf("Run called %d times, want 3", n)
	}
}

// TestQueueAdvancesOnNotStarted checks that the next queued step is requested when the head
// definitely did not start, reading its sandbox and changing its record again when they fail.
func TestQueueAdvancesOnNotStarted(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	gate := r.delivery.hold("head")
	r.delivery.refuse("head", exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent})
	head := r.req("head")
	head.Origin, head.MainClone, head.Credentials = "head", clone, []string{"BUILD_TOKEN"}
	headErr := make(chan error, 1)
	go func() {
		_, err := r.svc.Start(r.ctx, head)
		headErr <- err
	}()
	eventually(t, "the head takes its launch environment", func() bool { return len(r.delivery.calls()) == 1 })

	next := r.req("next")
	next.MainClone = clone
	queued := r.start(next)
	if queued.State != exec.CommandQueued {
		t.Fatalf("next step: %+v, want queued", queued)
	}
	r.records.FailNext("Sandbox", errors.New("database unavailable"))
	r.records.FailNext("UpdateCommand", errors.New("database unavailable"))
	close(gate)
	wantNotStarted(t, <-headErr, exec.NotStartedCredentials)

	eventually(t, "the next step runs", func() bool { return r.record(queued.ID).State == exec.CommandRunning })
	if rec := r.record(queued.ID); !rec.Queued || !rec.ConfirmedStarted || rec.BackendCommandID == "" || rec.BackendSandboxID != r.backend {
		t.Fatalf("next step's record %+v, want queued before, confirmed, with both backend ids", rec)
	}
	if recs := r.listed(); len(recs) != 1 {
		t.Fatalf("records %v, want only the next step", recs)
	}
	if n := len(r.sb.runs()); n != 1 {
		t.Fatalf("Run called %d times, want 1", n)
	}
}

// TestRelaunchHeadsMainCloneQueue checks that a relaunched step goes to the head of its main clone's
// queue. In an empty queue it is requested at once and steps started later wait behind it. In a queue
// with a head, which may already run, it waits behind that head only: a Start under its key does not
// request it, and when the head did not start it is requested ahead of the step queued before it was
// relaunched.
func TestRelaunchHeadsMainCloneQueue(t *testing.T) {
	const clone = "/repo/main"
	step := func(r *rig, key string) exec.StartRequest {
		req := r.req(key)
		req.Origin, req.MainClone = exec.OriginID(key), clone
		return req
	}

	t.Run("empty queue", func(t *testing.T) {
		r := newRig(t)
		rec := r.interrupted(step(r, "resent"), time.Now().Add(-time.Hour))
		if res, err := r.svc.Relaunch(r.ctx, rec.ID); err != nil || res.State != exec.CommandRunning {
			t.Fatalf("Relaunch: %+v, %v; want running", res, err)
		}
		if res := r.start(step(r, "later")); res.State != exec.CommandQueued {
			t.Fatalf("a step started after the relaunch: %+v, want queued", res)
		}
		if n := len(r.sb.runs()); n != 1 {
			t.Fatalf("Run called %d times, want 1", n)
		}
	})

	t.Run("queue with a head", func(t *testing.T) {
		r := newRig(t)
		gate := r.delivery.hold("head")
		r.delivery.refuse("head", exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent})
		head := step(r, "head")
		head.Credentials = []string{"BUILD_TOKEN"}
		headErr := make(chan error, 1)
		go func() {
			_, err := r.svc.Start(r.ctx, head)
			headErr <- err
		}()
		eventually(t, "the head takes its launch environment", func() bool { return len(r.delivery.calls()) == 1 })
		queued := r.start(step(r, "queued"))
		if queued.State != exec.CommandQueued {
			t.Fatalf("a second step: %+v, want queued", queued)
		}

		resent := step(r, "resent")
		rec := r.interrupted(resent, time.Now().Add(-time.Hour))
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		if err != nil || res.ID != rec.ID || res.State != exec.CommandStarting || !res.Unknown || res.Cause == nil {
			t.Fatalf("Relaunch behind the head: %+v, %v; want %s starting with an unknown outcome", res, err, rec.ID)
		}
		if again := r.start(resent); again.ID != rec.ID || again.State != exec.CommandStarting || !again.Unknown {
			t.Fatalf("Start under the relaunched step's key: %+v, want %s starting with an unknown outcome", again, rec.ID)
		}
		if launches, runs := len(r.delivery.calls()), len(r.sb.runs()); launches != 1 || runs != 0 {
			t.Fatalf("launch environment taken %d times, Run called %d times: want only the head's launch environment", launches, runs)
		}

		close(gate)
		wantNotStarted(t, <-headErr, exec.NotStartedCredentials)
		eventually(t, "the relaunched step runs", func() bool { return r.record(rec.ID).State == exec.CommandRunning })
		if got := r.record(queued.ID); got.State != exec.CommandQueued {
			t.Fatalf("the step queued before the relaunch: %+v, want still queued", got)
		}
		if runs := r.sb.runs(); len(runs) != 1 || runs[0].IdempotencyKey != string(rec.ID) {
			t.Fatalf("Run calls %+v, want one for %s", runs, rec.ID)
		}
	})
}

// TestRelaunchSerialisesByCreation checks steps of one main clone that are all past the queue after a
// restart, which breaks the queue's rule: they run one at a time, and of two waiting behind the head
// the one created earlier runs first, although it was relaunched second.
func TestRelaunchSerialisesByCreation(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	step := func(key string) exec.StartRequest {
		req := r.req(key)
		req.Origin, req.MainClone = exec.OriginID(key), clone
		return req
	}
	now := time.Now()
	missing := exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent}
	gate := r.delivery.hold("first")
	r.delivery.refuse("first", missing)
	firstReq := step("first")
	firstReq.Credentials = []string{"BUILD_TOKEN"}
	first := r.interrupted(firstReq, now.Add(-3*time.Hour))
	earlier := r.interrupted(step("earlier"), now.Add(-2*time.Hour))
	later := r.interrupted(step("later"), now.Add(-time.Hour))

	firstErr := make(chan error, 1)
	go func() {
		_, err := r.svc.Relaunch(r.ctx, first.ID)
		firstErr <- err
	}()
	eventually(t, "the first step takes its launch environment", func() bool { return len(r.delivery.calls()) == 1 })
	for _, rec := range []Record{later, earlier} {
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		if err != nil || res.ID != rec.ID || res.State != exec.CommandStarting || !res.Unknown {
			t.Fatalf("Relaunch %s behind the first step: %+v, %v; want starting with an unknown outcome", rec.Key, res, err)
		}
	}
	if n := len(r.sb.runs()); n != 0 {
		t.Fatalf("Run called %d times while the first step is the head, want 0", n)
	}

	close(gate)
	wantNotStarted(t, <-firstErr, exec.NotStartedCredentials)
	eventually(t, "the step created earlier runs", func() bool { return r.record(earlier.ID).State == exec.CommandRunning })
	if got := r.record(later.ID); got.State != exec.CommandStarting || got.BackendCommandID != "" {
		t.Fatalf("the step created later: %+v, want starting without a backend command id", got)
	}
	if runs := r.sb.runs(); len(runs) != 1 || runs[0].IdempotencyKey != string(earlier.ID) {
		t.Fatalf("Run calls %+v, want one for %s", runs, earlier.ID)
	}
	for _, l := range r.delivery.calls() {
		if l.Command == later.ID {
			t.Fatalf("launch environment taken for %s while %s runs", later.ID, earlier.ID)
		}
	}
}

// unreadableSandboxes is a recordsFake whose sandbox records cannot be read while it is down.
type unreadableSandboxes struct {
	*recordsFake
	mu     sync.Mutex
	down   bool
	failed int
}

func (u *unreadableSandboxes) Sandbox(ctx context.Context, id ids.SandboxID) (Sandbox, error) {
	u.mu.Lock()
	down := u.down
	if down {
		u.failed++
	}
	u.mu.Unlock()
	if down {
		return Sandbox{}, errors.New("database unavailable")
	}
	return u.recordsFake.Sandbox(ctx, id)
}

func (u *unreadableSandboxes) setDown(down bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.down = down
}

func (u *unreadableSandboxes) failedReads() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.failed
}

// TestRelaunchRetriesSandboxRead checks a relaunched step whose sandbox record cannot be read: the
// read is made again in the background, the step stays starting at the head of its main clone's
// queue with an outcome that is not known, nothing is requested for it or for a step relaunched
// behind it meanwhile, and once the record can be read it runs while the step behind it waits.
func TestRelaunchRetriesSandboxRead(t *testing.T) {
	var records *unreadableSandboxes
	r := newRig(t, func(o *Options) {
		fake, ok := o.Records.(*recordsFake)
		if !ok {
			t.Fatalf("the rig's records are %T", o.Records)
		}
		records = &unreadableSandboxes{recordsFake: fake}
		o.Records = records
	})
	const clone = "/repo/main"
	step := func(key string) exec.StartRequest {
		req := r.req(key)
		req.Origin, req.MainClone = exec.OriginID(key), clone
		return req
	}
	now := time.Now()
	head := r.interrupted(step("head"), now.Add(-2*time.Hour))
	behind := r.interrupted(step("behind"), now.Add(-time.Hour))

	records.setDown(true)
	res, err := r.svc.Relaunch(r.ctx, head.ID)
	eventually(t, "the sandbox record is read again", func() bool { return records.failedReads() >= 3 })
	if err != nil || res.ID != head.ID || res.State != exec.CommandStarting || !res.Unknown || res.Cause == nil {
		t.Fatalf("Relaunch while the sandbox record cannot be read: %+v, %v; want %s starting with an unknown outcome", res, err, head.ID)
	}
	for _, rec := range []Record{behind, head} {
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		if err != nil || res.ID != rec.ID || res.State != exec.CommandStarting || !res.Unknown {
			t.Fatalf("Relaunch %s while the head's sandbox record cannot be read: %+v, %v; want starting with an unknown outcome", rec.Key, res, err)
		}
	}
	for _, rec := range []Record{head, behind} {
		if got := r.record(rec.ID); fmt.Sprint(got) != fmt.Sprint(rec) {
			t.Fatalf("record changed while the sandbox record cannot be read: %+v, was %+v", got, rec)
		}
	}
	if launches, runs := len(r.delivery.calls()), len(r.sb.runs()); launches != 0 || runs != 0 {
		t.Fatalf("launch environment taken %d times, Run called %d times while the sandbox record cannot be read, want none", launches, runs)
	}

	records.setDown(false)
	eventually(t, "the head runs", func() bool { return r.record(head.ID).State == exec.CommandRunning })
	if got := r.record(behind.ID); got.State != exec.CommandStarting || got.BackendCommandID != "" {
		t.Fatalf("the step behind the head: %+v, want starting without a backend command id", got)
	}
	if runs := r.sb.runs(); len(runs) != 1 || runs[0].IdempotencyKey != string(head.ID) {
		t.Fatalf("Run calls %+v, want one for %s", runs, head.ID)
	}
}

// TestQueuedNotStartedEndsLost checks that a queued step that cannot start at its turn ends lost and
// never confirmed started, keeps its record and key, and that the step behind it is requested.
func TestQueuedNotStartedEndsLost(t *testing.T) {
	r := newRig(t)
	const clone = "/repo/main"
	missing := exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent}
	gate := r.delivery.hold("head")
	r.delivery.refuse("head", missing)
	r.delivery.refuse("second", missing)
	step := func(key string) exec.StartRequest {
		req := r.req(key)
		req.Origin, req.MainClone, req.Credentials = exec.OriginID(key), clone, []string{"BUILD_TOKEN"}
		return req
	}
	headErr := make(chan error, 1)
	go func() {
		_, err := r.svc.Start(r.ctx, step("head"))
		headErr <- err
	}()
	eventually(t, "the head takes its launch environment", func() bool { return len(r.delivery.calls()) == 1 })
	second := r.start(step("second"))
	third := r.start(step("third"))
	if second.State != exec.CommandQueued || third.State != exec.CommandQueued {
		t.Fatalf("second %+v, third %+v: want both queued", second, third)
	}
	close(gate)
	wantNotStarted(t, <-headErr, exec.NotStartedCredentials)

	eventually(t, "the third step runs", func() bool { return r.record(third.ID).State == exec.CommandRunning })
	lost := r.record(second.ID)
	if lost.State != exec.CommandFinished || lost.Reason != exec.EndLost || lost.ConfirmedStarted || lost.FinishedAt == nil {
		t.Fatalf("second step's record %+v, want finished lost, never confirmed started", lost)
	}
	if again := r.start(step("second")); again.ID != second.ID || again.State != exec.CommandFinished {
		t.Fatalf("second step again: %+v, want %s finished", again, second.ID)
	}
	if n := len(r.sb.runs()); n != 1 {
		t.Fatalf("Run called %d times, want 1", n)
	}
}

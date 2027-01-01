package executor

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
)

// capPoll is the poll interval of the project in the capacity tests.
const capPoll = time.Minute

// capacityEnv is a runEnv whose executor runs only the reading of the check capacity, on a platform that reports
// reading or fails with fail, and hands its results to line.
type capacityEnv struct {
	*runEnv
	ext     *porttest.External
	line    *wakeLine
	mu      sync.Mutex
	reading port.Capacity
	fail    error
}

// newCapacityEnv returns a capacityEnv whose platform reports reading, with its executor started.
func newCapacityEnv(t *testing.T, reading port.Capacity) *capacityEnv {
	t.Helper()
	env := &capacityEnv{runEnv: newRunEnv(t), reading: reading}
	env.ext = &porttest.External{CheckCapacityFunc: func(context.Context, ids.ProjectID) (port.Capacity, error) {
		env.mu.Lock()
		defer env.mu.Unlock()
		return env.reading, env.fail
	}}
	env.line = &wakeLine{syncLine: env.ln}
	env.launch(t, env.exec)
	return env
}

// launch makes e env's executor, running only the capacity handlers on env's platform, starts it with env's line
// and stops it at the end of the test.
func (env *capacityEnv) launch(t *testing.T, e *Executor) {
	t.Helper()
	e.external, e.handlers = env.ext, e.capacityHandlers()
	env.exec = e
	if err := e.Start(env.ctx, env.line); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { env.stop(t, e) })
}

func (env *capacityEnv) stop(t *testing.T, e *Executor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(env.ctx), bound)
	defer cancel()
	if err := e.Stop(ctx); err != nil {
		t.Errorf("Stop: %v", err)
	}
}

// set makes the platform report reading, or fail with fail when it is not nil.
func (env *capacityEnv) set(reading port.Capacity, fail error) {
	env.mu.Lock()
	defer env.mu.Unlock()
	env.reading, env.fail = reading, fail
}

// grants returns the grants env's executor gives states at the clock's time, in a transaction of their own, once
// the executor is idle again.
func (env *capacityEnv) grants(t *testing.T, states ...*core.State) map[string]core.CapacityGrant {
	t.Helper()
	byName := make(map[string]*core.State, len(states))
	for _, s := range states {
		byName[string(s.Branch.Name)] = s
	}
	var got map[string]core.CapacityGrant
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		got, err = env.exec.Grants(ctx, tx, testProject, byName, env.clk.Now())
		return err
	})
	env.waitIdle(t, env.exec)
	return got
}

// reread makes the platform report available, lets the last reading age by a poll interval and returns once the
// reading of available is in force.
func (env *capacityEnv) reread(t *testing.T, available int, states ...*core.State) {
	t.Helper()
	env.set(port.Capacity{Provided: true, Available: available}, nil)
	env.clk.Advance(capPoll)
	env.grants(t, states...)
}

// reads returns how many readings of the check capacity the platform was asked for.
func (env *capacityEnv) reads() int {
	n := 0
	for _, c := range env.ext.Calls() {
		if c.Method == "CheckCapacity" {
			n++
		}
	}
	return n
}

// wakes returns the projects the line was woken for.
func (env *capacityEnv) wakes() []ids.ProjectID {
	env.line.mu.Lock()
	defer env.line.mu.Unlock()
	return slices.Clone(env.line.wakes)
}

// addStart records a check start of kind on target under key, created at created and finished at finished, or
// unfinished when finished is zero.
func (env *capacityEnv) addStart(t *testing.T, key ids.IdempotencyKey, kind train.ActionKind, target string,
	created, finished time.Time,
) {
	t.Helper()
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		r, _, err := env.repo.AddAction(ctx, tx, store.ActionRecord{
			Project: testProject, Key: key, Kind: kind, Target: target, Payload: json.RawMessage(`{}`), CreatedAt: created,
		})
		if err != nil || finished.IsZero() {
			return err
		}
		r.FinishedAt = finished
		_, err = env.repo.UpdateAction(ctx, tx, r)
		return err
	})
}

// capClaim is a segment awaiting its check, or checking, with the sequence number of its boarding entry.
type capClaim struct {
	seq      core.SequenceNumber
	urgent   bool
	priority bool
	checking bool
}

// capBranch returns the state of target branch name, whose checks are estimated at usage each, with a boarding
// entry and a segment numbered by its sequence number for each of claims.
func capBranch(name string, usage int, claims ...capClaim) *core.State {
	s := &core.State{
		Branch: core.TargetBranch{Name: core.BranchRef(name), CheckUsage: usage},
		Params: core.TrainParams{PollInterval: capPoll},
	}
	for _, c := range claims {
		e := core.BoardingEntry{Sequence: c.seq, Priority: core.PriorityRegular}
		if c.priority {
			e.Priority = core.PriorityHigh
		}
		g := core.Segment{ID: core.SegmentID(c.seq), Entry: c.seq, Status: core.SegmentAwaitingCheck, Urgent: c.urgent}
		if c.checking {
			g.Status = core.SegmentChecking
		}
		s.Entries, s.Segments = append(s.Entries, e), append(s.Segments, g)
	}
	return s
}

// granted returns provided grants of the given usage by branch.
func granted(usage map[string]int) map[string]core.CapacityGrant {
	g := make(map[string]core.CapacityGrant, len(usage))
	for name, n := range usage {
		g[name] = core.CapacityGrant{Provided: true, Grant: n}
	}
	return g
}

// TestCapacityAcrossTargets checks that the claims of every target branch of a project share one reading in one
// strict order: no claim overtakes one that does not fit, a claim above the whole capacity starts only first and
// while no check of the project runs, and check starts the reading does not reflect are counted at the estimate
// of their branch.
func TestCapacityAcrossTargets(t *testing.T) {
	main := capBranch("main", 2, capClaim{seq: 1}, capClaim{seq: 3})
	release := capBranch("release", 3, capClaim{seq: 2})
	env := newCapacityEnv(t, port.Capacity{Provided: true, Available: 5})
	env.grants(t, main, release)
	for _, c := range []struct {
		name      string
		available int
		states    []*core.State
		want      map[string]int
	}{
		{"in order across the branches", 5, []*core.State{main, release}, map[string]int{"main": 2, "release": 3}},
		{
			"a smaller claim of the other branch does not overtake", 4,
			[]*core.State{main, release},
			map[string]int{"main": 2, "release": 0},
		},
		{
			"an urgent segment first", 3,
			[]*core.State{main, capBranch("release", 3, capClaim{seq: 2, urgent: true})},
			map[string]int{"main": 0, "release": 3},
		},
		{
			"priority before sequence", 3,
			[]*core.State{main, capBranch("release", 3, capClaim{seq: 5, priority: true})},
			map[string]int{"main": 0, "release": 3},
		},
		{
			"a claim above the capacity first and alone", 2,
			[]*core.State{capBranch("main", 6, capClaim{seq: 1}), capBranch("release", 1, capClaim{seq: 2})},
			map[string]int{"main": 6, "release": 0},
		},
		{
			"a claim above the capacity while a segment checks", 2,
			[]*core.State{capBranch("main", 6, capClaim{seq: 1}), capBranch("release", 1, capClaim{seq: 2, checking: true})},
			map[string]int{"main": 0, "release": 0},
		},
	} {
		env.reread(t, c.available, c.states...)
		if got, want := env.grants(t, c.states...), granted(c.want); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: grants %v; want %v", c.name, got, want)
		}
	}

	docs := capBranch("docs", 0)
	env.reread(t, 10, main, release, docs)
	read := env.clk.Now()
	env.addStart(t, "check/90", train.ActionStartCheck, "release", read.Add(-2*time.Minute), read.Add(-time.Minute))
	env.addStart(t, "check/91", train.ActionStartCheck, "release", read.Add(-2*time.Minute), time.Time{})
	env.addStart(t, "retry/1/92", train.ActionRetryCheck, "main", read.Add(-2*time.Minute), read.Add(time.Second))
	env.addStart(t, "check/93", train.ActionStartCheck, "docs", read.Add(time.Second), time.Time{})
	env.addStart(t, "cancel/94", train.ActionCancelCheck, "main", read.Add(time.Second), time.Time{})
	if got, want := env.grants(t, main, release, docs), granted(map[string]int{"main": 2, "release": 0, "docs": 0}); !reflect.DeepEqual(got, want) {
		t.Errorf("grants with unreflected check starts: %v; want %v", got, want)
	}
	big := capBranch("main", 9, capClaim{seq: 1})
	env.reread(t, 6, big, release, docs)
	if got, want := env.grants(t, big, release, docs), granted(map[string]int{"main": 0, "release": 0, "docs": 0}); !reflect.DeepEqual(got, want) {
		t.Errorf("a claim above the capacity while an unreflected check runs: %v; want %v", got, want)
	}
}

// TestCapacityReading checks when the check capacity is read: a reading that does not provide capacity once per
// start, a provided one again each poll interval with the last reading in force until the new one is read, and a
// failed reading kept running as a blocked action while the last reading stays in force; the reading's key is of
// no form the core writes.
func TestCapacityReading(t *testing.T) {
	if form, _, _ := strings.Cut(string(capacityKey), "/"); slices.Contains(core.ActionKeyForms(), form) {
		t.Errorf("the key %q of the reading has the form of a core action", capacityKey)
	}
	main := capBranch("main", 1, capClaim{seq: 1}, capClaim{seq: 2}, capClaim{seq: 3})

	env := newCapacityEnv(t, port.Capacity{})
	env.grants(t, main)
	for range 2 {
		if got := env.grants(t, main); !reflect.DeepEqual(got, map[string]core.CapacityGrant{"main": {}}) {
			t.Errorf("grants after a reading without capacity: %v; want main unlimited", got)
		}
		env.clk.Advance(10 * capPoll)
	}
	if n := env.reads(); n != 1 {
		t.Errorf("readings without capacity after one start: %d, want 1", n)
	}

	env = newCapacityEnv(t, port.Capacity{Provided: true, Available: 3})
	env.grants(t, main)
	env.set(port.Capacity{Provided: true, Available: 1}, nil)
	env.clk.Advance(capPoll - time.Second)
	if got := env.grants(t, main); !reflect.DeepEqual(got, granted(map[string]int{"main": 3})) || env.reads() != 1 {
		t.Errorf("grants within the poll interval: %v after %d readings; want 3 after 1", got, env.reads())
	}
	env.clk.Advance(time.Second)
	if got := env.grants(t, main); !reflect.DeepEqual(got, granted(map[string]int{"main": 3})) || env.reads() != 2 {
		t.Errorf("grants as the poll interval ends: %v after %d readings; want the last reading's 3, a second read", got, env.reads())
	}
	if got := env.grants(t, main); !reflect.DeepEqual(got, granted(map[string]int{"main": 1})) {
		t.Errorf("grants after the second reading: %v; want its 1", got)
	}

	env.set(port.Capacity{Provided: true, Available: 2}, port.ErrUnreachable)
	env.clk.Advance(capPoll)
	woken := len(env.wakes())
	for range 2 {
		if got := env.grants(t, main); !reflect.DeepEqual(got, granted(map[string]int{"main": 1})) {
			t.Errorf("grants while the reading fails: %v; want the last reading's 1", got)
		}
	}
	r := env.record(t, capacityKey)
	if !r.FinishedAt.IsZero() || r.Attempts != 1 || r.BlockedClass != train.BlockedPlatformUnreadable || env.reads() != 3 ||
		len(env.wakes()) != woken {
		t.Errorf("reading after a failed try: %+v after %d readings, %d more wakes; want it running, blocked, tried once, no wake",
			r, env.reads(), len(env.wakes())-woken)
	}
	env.set(port.Capacity{Provided: true, Available: 2}, nil)
	env.clk.Advance(firstRetryDelay)
	env.waitIdle(t, env.exec)
	if got := env.grants(t, main); !reflect.DeepEqual(got, granted(map[string]int{"main": 2})) {
		t.Errorf("grants after the reading succeeded again: %v; want its 2", got)
	}
	if r := env.record(t, capacityKey); r.FinishedAt.IsZero() || r.BlockedClass != "" || r.Kind != train.ActionReadCapacity ||
		r.Target != "" || r.Entry != 0 || r.Segment != 0 {
		t.Errorf("reading after its retry succeeded: %+v; want a finished read-capacity record of the project, not blocked", r)
	}
}

// TestCapacityAfterStart checks that no branch is granted capacity until the first reading after a start, a
// restart included, that the reading wakes the processing line, and that a project without a target branch gets
// an empty table.
func TestCapacityAfterStart(t *testing.T) {
	env := newCapacityEnv(t, port.Capacity{Provided: true, Available: 3})
	if got := env.grants(t); len(got) != 0 || env.reads() != 0 {
		t.Errorf("grants of a project without a target branch: %v after %d readings; want an empty table, none read", got, env.reads())
	}
	main, release := capBranch("main", 1, capClaim{seq: 1}), capBranch("release", 1)
	nothing := granted(map[string]int{"main": 0, "release": 0})
	for i, e := range []*Executor{env.exec, env.newExecutor(t, env.repo)} {
		if i > 0 {
			env.stop(t, env.exec)
			env.clk.Advance(time.Second)
			env.launch(t, e)
		}
		if got := env.grants(t, main, release); !reflect.DeepEqual(got, nothing) {
			t.Errorf("start %d: grants before the first reading: %v; want %v", i+1, got, nothing)
		}
		if n, wakes := env.reads(), env.wakes(); n != i+1 || len(wakes) != i+1 || wakes[i] != testProject {
			t.Errorf("start %d: %d readings, wakes %v; want %d of each, for %s", i+1, n, wakes, i+1, testProject)
		}
		if got, want := env.grants(t, main, release), granted(map[string]int{"main": 1, "release": 0}); !reflect.DeepEqual(got, want) {
			t.Errorf("start %d: grants after the first reading: %v; want %v", i+1, got, want)
		}
	}
}

// TestCapacityReadingSurvivesPruning checks that a reading without capacity is still read once per start after
// the finished action records older than the retention are pruned: the reading's record is kept, so every branch
// stays unlimited and the platform is not asked again.
func TestCapacityReadingSurvivesPruning(t *testing.T) {
	main := capBranch("main", 1, capClaim{seq: 1})
	env := newCapacityEnv(t, port.Capacity{})
	env.grants(t, main)
	read := env.clk.Now()
	env.addStart(t, "check/1", train.ActionStartCheck, "main", read, read)
	env.clk.Advance(retention + pruneInterval)
	env.exec.wakeProject(env.ctx, testProject)
	env.waitIdle(t, env.exec)
	if got := env.grants(t, main); !reflect.DeepEqual(got, map[string]core.CapacityGrant{"main": {}}) || env.reads() != 1 {
		t.Errorf("grants after the prune: %v after %d readings; want main unlimited after 1", got, env.reads())
	}
}

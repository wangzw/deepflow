package query

import (
	"context"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/mapping"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// fakeSnapshots serves the states a scenario seeded for each project and
// records the transactions it is given.
type fakeSnapshots struct {
	states map[ids.ProjectID][]core.State
	txs    []*gorm.DB
}

func (s *fakeSnapshots) Branches(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]core.State, error) {
	s.txs = append(s.txs, tx)
	return slices.Clone(s.states[project]), nil
}

// scenario is one project's records. seed writes them and serves the states
// mapping.States builds from the unfinished entries with their segments and
// reports, as the line's loader does, after adjust has set on them what the
// mapping does not carry yet.
type scenario struct {
	project  ids.ProjectID
	paused   time.Time
	sandbox  *store.SandboxRecord
	targets  []store.TargetRecord
	entries  []store.EntryRecord
	segments []store.SegmentRecord
	reports  []store.ReportRecord
	actions  []store.ActionRecord
	periods  []store.PeriodRecord
	adjust   func(states []core.State)
}

func (f *fixture) seed(ctx context.Context, sc scenario) {
	f.t.Helper()
	var records []any
	for _, rs := range [][]any{anys(sc.targets), anys(sc.entries), anys(sc.segments), anys(sc.reports), anys(sc.actions), anys(sc.periods)} {
		records = append(records, rs...)
	}
	f.put(ctx, records...)
	err := f.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		if err := f.store.SetPaused(ctx, tx, sc.project, sc.paused); err != nil {
			return err
		}
		return f.store.SetSandbox(ctx, tx, sc.project, sc.sandbox)
	})
	if err != nil {
		f.t.Fatalf("seed project: %v", err)
	}
	snap := mapping.Snapshot{
		Project: store.ProjectRecord{Project: sc.project, Known: true, Params: train.DefaultParams(), PausedSince: sc.paused, Sandbox: sc.sandbox},
		Targets: sc.targets,
	}
	loaded := map[int64]bool{}
	for _, e := range sc.entries {
		if e.EndedAt.IsZero() {
			snap.Entries, loaded[e.Seq] = append(snap.Entries, e), true
		}
	}
	for _, g := range sc.segments {
		if loaded[g.Entry] {
			snap.Segments = append(snap.Segments, g)
		}
	}
	for _, r := range sc.reports {
		if loaded[r.Entry] {
			snap.Reports = append(snap.Reports, r)
		}
	}
	states, err := mapping.States(snap)
	if err != nil {
		f.t.Fatalf("mapping.States: %v", err)
	}
	if sc.adjust != nil {
		sc.adjust(states)
	}
	f.snaps.states[sc.project] = states
}

func anys[T any](rs []T) []any {
	out := make([]any, len(rs))
	for i, r := range rs {
		out[i] = r
	}
	return out
}

// with returns r changed by change.
func with[T any](r T, change func(*T)) T {
	change(&r)
	return r
}

// target is an existing target branch of project whose tip is commit('0').
func target(project ids.ProjectID, name string) store.TargetRecord {
	return store.TargetRecord{Project: project, Target: name, Tip: commit('0'), TargetExists: true, LastPassingCommit: commit('0')}
}

// on puts e on target name.
func on(name string, e store.EntryRecord) store.EntryRecord {
	e.Target = name
	return e
}

// onTrain is segment number of entry at position, in state since minute at.
func onTrain(project ids.ProjectID, number, entry int64, position int, state train.SegmentState, at int) store.SegmentRecord {
	return with(segment(project, number, entry), func(g *store.SegmentRecord) {
		g.Position, g.State, g.Tip = position, state, commit(byte('0'+number))
		g.StateTimes = store.StateTimes{state: minutes(at)}
	})
}

// queued is entry seq queued since minute seq.
func queued(project ids.ProjectID, seq int64) store.EntryRecord {
	return with(entry(project, seq), func(e *store.EntryRecord) { e.StateSince = minutes(int(seq)) })
}

// state is entry seq in state since minute seq.
func state(project ids.ProjectID, seq int64, s train.EntryState) store.EntryRecord {
	return with(queued(project, seq), func(e *store.EntryRecord) { e.State = s })
}

// action is an unfinished action of entry created at minute at.
func action(project ids.ProjectID, key ids.IdempotencyKey, kind train.ActionKind, target string, entry int64, at int) store.ActionRecord {
	return store.ActionRecord{Project: project, Key: key, Kind: kind, Target: target, Entry: entry, Payload: []byte(`{}`), CreatedAt: minutes(at)}
}

func entryIDs(vs []train.EntryView) []train.EntryID {
	out := make([]train.EntryID, len(vs))
	for i, v := range vs {
		out[i] = v.ID
	}
	return out
}

func segmentIDs(vs []train.SegmentView) []train.SegmentID {
	out := make([]train.SegmentID, len(vs))
	for i, v := range vs {
		out[i] = v.ID
	}
	return out
}

// checkWaits reports got unless it equals want, comparing times with Equal.
func checkWaits(t *testing.T, what string, got, want []train.Wait) {
	t.Helper()
	checkEqual(t, what+" waits", got, want)
}

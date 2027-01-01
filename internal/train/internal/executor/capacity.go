package executor

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// capacityKey is the key of a project's reading of the check capacity, a form the core never writes.
const capacityKey ids.IdempotencyKey = "capacity"

// capacityReading is the result of a reading of the check capacity: whether the platform provides it, how many
// more checks it can run at once, and when the reading began.
type capacityReading struct {
	Provided  bool      `json:"provided"`
	Available int       `json:"available"`
	ReadAt    time.Time `json:"read_at"`
}

// capacityPayload is the payload of a reading's record: the reading before it, in force until this one is read.
type capacityPayload struct {
	Last *capacityReading `json:"last,omitempty"`
}

type branchClaim struct {
	branch string
	claim  core.CapacityClaim
}

// capacityHandlers returns the handlers of the reading of the check capacity by action kind.
func (e *Executor) capacityHandlers() map[train.ActionKind]handler {
	return map[train.ActionKind]handler{train.ActionReadCapacity: e.readCapacity}
}

// readCapacity reads the check capacity of r's project and finishes r with the reading, asking for a processing of
// the project; a failed reading keeps r running.
func (e *Executor) readCapacity(ctx context.Context, r store.ActionRecord, started func()) result {
	started()
	at := e.clock.Now()
	c, err := e.external.CheckCapacity(ctx, r.Project)
	if err != nil {
		return callFailed(err, "")
	}
	data, err := json.Marshal(capacityReading{Provided: c.Provided, Available: c.Available, ReadAt: at})
	if err != nil {
		f := defective
		return result{outcome: outcome{failure: &f}}
	}
	return result{outcome: outcome{result: data}, wake: true}
}

// Grants returns the check capacity each target branch of project may use in the rounds of a processing at now,
// with a grant for every key of states, the state of each target branch by name, which it does not modify. Until
// the project's first reading after Start every branch gets a provided grant of zero, and a reading without
// capacity limits no branch; otherwise the claims of all branches, in the order of core.CompareClaims, share what
// the reading leaves free after the check starts and retries not finished when it began, each at its branch's
// estimate, as core.AllocateCapacity decides. When the project has no reading since Start, or its last one
// provides capacity and is a poll interval old, Grants records a new one in tx, the last one staying in force
// until it is read, and wakes the executor after tx commits; it records none while a reading is under way. With
// no target branch it returns an empty table and records nothing. ctx and tx are those of the store's Transact;
// its errors are the store's.
func (e *Executor) Grants(ctx context.Context, tx *gorm.DB, project ids.ProjectID, states map[string]*core.State,
	now time.Time,
) (map[string]core.CapacityGrant, error) {
	grants := make(map[string]core.CapacityGrant, len(states))
	if len(states) == 0 {
		return grants, nil
	}
	names := slices.Sorted(maps.Keys(states))
	last, err := e.reading(ctx, tx, project, stateOf(states[names[0]]).Params.PollInterval, now)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		grants[name] = core.CapacityGrant{Provided: last == nil || last.Provided}
	}
	if last == nil || !last.Provided {
		return grants, nil
	}
	used, running, err := e.unreflected(ctx, tx, project, states, last.ReadAt)
	if err != nil {
		return nil, err
	}
	var merged []branchClaim
	for _, name := range names {
		s := stateOf(states[name])
		running = running || slices.ContainsFunc(s.Segments, func(g core.Segment) bool { return g.Status == core.SegmentChecking })
		for _, c := range core.CapacityClaims(s) {
			merged = append(merged, branchClaim{branch: name, claim: c})
		}
	}
	slices.SortStableFunc(merged, func(a, b branchClaim) int { return core.CompareClaims(a.claim, b.claim) })
	claims := make([]core.CapacityClaim, len(merged))
	for i, m := range merged {
		claims[i] = m.claim
	}
	for i, start := range core.AllocateCapacity(claims, last.Available-used, running) {
		if start {
			g := grants[merged[i].branch]
			g.Grant += merged[i].claim.Usage
			grants[merged[i].branch] = g
		}
	}
	return grants, nil
}

// reading returns the project's last reading of the check capacity taken since Start, nil when there is none, and
// records a reading in tx when there is none or the last one provides capacity and is interval old at now, unless
// a reading is under way.
func (e *Executor) reading(ctx context.Context, tx *gorm.DB, project ids.ProjectID, interval time.Duration,
	now time.Time,
) (*capacityReading, error) {
	stored, err := e.repo.Actions(ctx, tx, store.ActionFilter{Projects: []ids.ProjectID{project}, Keys: []ids.IdempotencyKey{capacityKey}})
	if err != nil {
		return nil, err
	}
	var prev *store.ActionRecord
	var kept, last *capacityReading
	if len(stored) > 0 {
		prev = &stored[0]
		kept = lastReading(*prev)
	}
	e.mu.Lock()
	since := e.startedAt
	e.mu.Unlock()
	if kept != nil && !since.IsZero() && !kept.ReadAt.Before(since) {
		last = kept
	}
	due := prev == nil || !prev.FinishedAt.IsZero() && (last == nil || last.Provided && !now.Before(last.ReadAt.Add(interval)))
	if !due {
		return last, nil
	}
	s, err := newSpec(capacityKey, train.ActionReadCapacity, capacityPayload{Last: kept})
	if err != nil {
		return nil, err
	}
	r := store.ActionRecord{Project: project, Key: s.key, Kind: s.kind, Payload: s.payload, CreatedAt: now}
	if _, _, err = e.put(ctx, tx, r, prev); err != nil {
		return nil, err
	}
	return last, db.AfterCommit(ctx, func(ctx context.Context) { e.wake(ctx, project) })
}

// lastReading returns the reading r holds: its result once read, otherwise the reading its payload keeps; nil when
// it holds none.
func lastReading(r store.ActionRecord) *capacityReading {
	var read capacityReading
	if json.Unmarshal(r.Result, &read) == nil && !read.ReadAt.IsZero() {
		return &read
	}
	var p capacityPayload
	if json.Unmarshal(r.Payload, &p) != nil {
		return nil
	}
	return p.Last
}

// unreflected returns the estimated usage of the project's check starts and retries that a reading begun at
// readAt does not reflect, those not finished by then, each at the estimate of its target branch in states, and
// whether there is any.
func (e *Executor) unreflected(ctx context.Context, tx *gorm.DB, project ids.ProjectID, states map[string]*core.State,
	readAt time.Time,
) (int, bool, error) {
	starts, err := e.repo.Actions(ctx, tx, store.ActionFilter{
		Projects: []ids.ProjectID{project}, Kinds: []train.ActionKind{train.ActionStartCheck, train.ActionRetryCheck},
	})
	if err != nil {
		return 0, false, err
	}
	used, counted := 0, false
	for _, r := range starts {
		if !r.FinishedAt.IsZero() && !r.FinishedAt.After(readAt) {
			continue
		}
		used += max(stateOf(states[r.Target]).Branch.CheckUsage, 1)
		counted = true
	}
	return used, counted, nil
}

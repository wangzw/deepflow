package modelcheck_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var _ modelcheck.LedgerModel = (*fixtureLedger)(nil)

// fixtureLedger is a LedgerModel for the framework's own tests. It derives
// the status, the current plan version, the valid submission and its
// approval from the events those tests write and refuses every other write.
// Its values share slices it never changes in place.
type fixtureLedger struct {
	units map[ids.ItemID]port.UnitValues
	tasks map[ids.ItemID]port.TaskValues
	// seq numbers the identifiers the ledger assigns and its changes.
	seq int
	// key is the ledger's key once worked out, until the next write; clones
	// share it, as it is never changed in place.
	key []byte
}

func (l *fixtureLedger) Seed(s *core.Snapshot) error {
	l.key = nil
	l.units, l.tasks = map[ids.ItemID]port.UnitValues{}, map[ids.ItemID]port.TaskValues{}
	for id, u := range s.Units {
		v := u.Ledger
		if len(v.Holds)+len(v.Dependencies)+len(v.Waits)+len(v.Pendings)+len(v.Returns)+len(v.OpenIssues) > 0 {
			return fmt.Errorf("unit %s: the fixture ledger derives no holds, constraints, pending items or returns", id)
		}
		l.units[id] = v
	}
	for id, t := range s.Tasks {
		if len(t.Ledger.Holds)+len(t.Ledger.Pendings) > 0 {
			return fmt.Errorf("task %s: the fixture ledger derives no holds or pending items", id)
		}
		l.tasks[id] = t.Ledger
	}
	return nil
}

func (l *fixtureLedger) next() string {
	l.seq++
	return fmt.Sprintf("0190a0b2-0000-7000-8000-%012d", l.seq)
}

func (l *fixtureLedger) Apply(w port.LedgerWrite, now time.Time) (port.WriteResult, []port.LedgerChange, error) {
	l.key = nil
	var (
		item ids.ItemID
		kind port.EventKind
		res  = port.WriteResult{Applied: true}
	)
	switch x := w.(type) {
	case port.RecordEvent:
		item, kind = x.Item, x.Payload.Kind()
		if err := l.event(x, now, &res); err != nil {
			return port.WriteResult{}, nil, err
		}
	case port.RegisterPlanVersion:
		u, ok := l.units[x.Item]
		if !ok {
			return port.WriteResult{}, nil, fmt.Errorf("fixture ledger: no unit %s", x.Item)
		}
		item, kind, res.Version = x.Item, port.EventPlanRegistered, len(u.Versions)+1
		u.Versions = append(slices.Clip(u.Versions), port.PlanVersion{
			Version: res.Version, Digest: x.Digest, NeedsWorktree: x.NeedsWorktree, ChangesCode: x.ChangesCode,
			State: port.PlanVersionStatePending, RegisteredAt: now,
		})
		l.units[x.Item] = u
	case port.RegisterSubmission:
		u, ok := l.units[x.Unit]
		if !ok {
			return port.WriteResult{}, nil, fmt.Errorf("fixture ledger: no unit %s", x.Unit)
		}
		item, kind, res.Submission = x.Unit, port.EventSubmitted, ids.SubmissionID(l.next())
		u.Submissions = append(slices.Clip(u.Submissions), port.Submission{ID: res.Submission, PlanVersion: x.PlanVersion, RegisteredAt: now})
		u.ValidSubmission, u.ValidApproval = res.Submission, nil
		l.units[x.Unit] = u
	default:
		return port.WriteResult{}, nil, fmt.Errorf("fixture ledger: %s is not handled", w.Op())
	}
	res.Event, res.Changed = ids.EventID(l.next()), []ids.ItemID{item}
	change := port.LedgerChange{
		Project: l.project(item), Item: item, Kind: port.LedgerChangeEvent,
		Records: []port.RecordRef{{Kind: port.RecordKindEvent, ID: string(res.Event)}},
		At:      now, Detail: port.ChangeDetail{EventKind: kind},
	}
	l.seq++
	change.Number = int64(l.seq)
	return res, []port.LedgerChange{change}, nil
}

func (l *fixtureLedger) project(item ids.ItemID) ids.ProjectID {
	if u, ok := l.units[item]; ok {
		return u.Project
	}
	return l.tasks[item].Project
}

func (l *fixtureLedger) event(x port.RecordEvent, now time.Time, res *port.WriteResult) error {
	if t, ok := l.tasks[x.Item]; ok {
		switch x.Payload.(type) {
		case port.Completed:
			t.Status = port.StatusCompleted
		case port.Cancelled:
			t.Status = port.StatusCancelled
		default:
			return fmt.Errorf("fixture ledger: %s on a task is not handled", x.Payload.Kind())
		}
		t.StatusSince, l.tasks[x.Item] = now, t
		return nil
	}
	u, ok := l.units[x.Item]
	if !ok {
		return fmt.Errorf("fixture ledger: no item %s", x.Item)
	}
	switch p := x.Payload.(type) {
	case port.Started:
		l.status(&u, port.StatusStarted, now)
	case port.Completed:
		l.status(&u, port.StatusCompleted, now)
	case port.Cancelled:
		l.status(&u, port.StatusCancelled, now)
	case port.PlanActivated:
		u.Versions, u.Current = slices.Clone(u.Versions), p.Version
		for i := range u.Versions {
			if u.Versions[i].Version == p.Version {
				u.Versions[i].State = port.PlanVersionStateCurrent
			}
		}
	case port.Approved:
		res.Approval = ids.ApprovalID(l.next())
		u.ValidApproval = &port.Approval{ID: res.Approval, Submission: p.Submission, At: now}
	default:
		return fmt.Errorf("fixture ledger: %s on a unit is not handled", x.Payload.Kind())
	}
	l.units[x.Item] = u
	return nil
}

// status sets the unit's status and its entry in its task's units.
func (l *fixtureLedger) status(u *port.UnitValues, s port.Status, now time.Time) {
	u.Status, u.StatusSince = s, now
	t, ok := l.tasks[u.Task]
	if !ok {
		return
	}
	t.Units = slices.Clone(t.Units)
	i := slices.IndexFunc(t.Units, func(e port.ItemInfo) bool { return e.ID == u.ID })
	if i < 0 {
		t.Units, i = append(t.Units, port.ItemInfo{ID: u.ID, Kind: port.ItemKindUnit, Project: u.Project, Task: u.Task}), len(t.Units)
	}
	t.Units[i].Status = s
	t.UnitsEnded = !slices.ContainsFunc(t.Units, func(e port.ItemInfo) bool {
		return e.Status != port.StatusCompleted && e.Status != port.StatusCancelled
	})
	l.tasks[u.Task] = t
}

func (l *fixtureLedger) Fill(s *core.Snapshot) error {
	for id, v := range l.units {
		if s.Units[id] == nil {
			s.Units[id] = &core.UnitView{}
		}
		s.Units[id].Ledger = v
	}
	for id, v := range l.tasks {
		if s.Tasks[id] == nil {
			s.Tasks[id] = &core.TaskView{}
		}
		s.Tasks[id].Ledger = v
	}
	for id, r := range s.Reports {
		r.Tasks = nil
		for _, t := range slices.Sorted(maps.Keys(l.tasks)) {
			if l.tasks[t].Origin.Report == id {
				r.Tasks = append(r.Tasks, t)
			}
		}
	}
	return nil
}

func (l *fixtureLedger) Clone() modelcheck.LedgerModel {
	return &fixtureLedger{units: maps.Clone(l.units), tasks: maps.Clone(l.tasks), seq: l.seq, key: l.key}
}

func (l *fixtureLedger) AppendKey(buf []byte) []byte {
	if l.key == nil {
		b, err := json.Marshal(struct {
			Units map[ids.ItemID]port.UnitValues
			Tasks map[ids.ItemID]port.TaskValues
			Seq   int
		}{l.units, l.tasks, l.seq})
		if err != nil {
			panic(err)
		}
		l.key = b
	}
	return append(buf, l.key...)
}

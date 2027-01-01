package reconcile

import "time"

// SnapshotPeriods returns the excluded periods of s: its stored Periods,
// unchanged and first, then one period for each dispatch stop, pause, hold
// and target-branch fault among its facts. A dispatch stop without a project
// is service wide. A fact whose end is before its start gives no period. The
// result is a new slice; s is not modified.
func SnapshotPeriods(s Snapshot) []Period {
	out := make([]Period, 0, len(s.Periods)+len(s.Flow.DispatchStops)+
		len(s.Flow.Pauses)+len(s.Ledger.Holds)+len(s.Train.BranchFaults))
	out = append(out, s.Periods...)
	add := func(kind PeriodKind, scope Object, start time.Time, end *time.Time) {
		if end != nil && end.Before(start) {
			return
		}
		out = append(out, Period{Kind: kind, Scope: scope, Start: start, End: end})
	}
	for _, f := range s.Flow.DispatchStops {
		var scope Object
		if f.Project != "" {
			scope = Object{Project: f.Project, Kind: ObjectProject}
		}
		add(PeriodDispatchStopped, scope, f.Since, f.End)
	}
	for _, f := range s.Flow.Pauses {
		add(PeriodProjectPaused, Object{Project: f.Project, Kind: ObjectProject}, f.Since, f.End)
	}
	for _, f := range s.Ledger.Holds {
		add(PeriodHold, Object{Project: f.Project, Kind: ObjectItem, ID: string(f.Item)}, f.At, f.ReleasedAt)
	}
	for _, f := range s.Train.BranchFaults {
		add(PeriodTargetBranchFault, Object{Project: f.Project, Kind: ObjectProject, ID: f.Branch}, f.Start, f.End)
	}
	return out
}

// ElapsedOf returns the Elapsed of s at s.Now over SnapshotPeriods(s).
func ElapsedOf(s Snapshot) Elapsed {
	return NewElapsed(s.Now, SnapshotPeriods(s))
}

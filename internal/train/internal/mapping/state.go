package mapping

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Snapshot is the stored part of one project that a processing reads and
// writes: the project's row, its target branches, the boarding entries the
// rules read with their segments and reports, and results of the basic check
// on bases.
type Snapshot struct {
	Project    store.ProjectRecord
	Targets    []store.TargetRecord
	Entries    []store.EntryRecord
	Segments   []store.SegmentRecord
	Reports    []store.ReportRecord
	BaseChecks []store.BaseCheckRecord
}

// States returns one core state per target of s, in target name order. A
// state holds its target's entries and segments, the reports of those
// entries, the project's params, pause, sandbox condition and counters, the
// results of the basic check on bases whose command is the project's current
// one, in base order, and in ForeignLanded, for each dependency unit whose
// latest entry in s is on another target, whether that entry has landed. An
// unknown constant, an entry or segment whose target has no row and a report
// whose entry is not in s are errors naming the record.
func States(s Snapshot) ([]core.State, error) {
	states, err := toStates(s)
	if err != nil {
		return nil, fmt.Errorf("mapping: project %s: %w", s.Project.Project, err)
	}
	return states, nil
}

func toStates(s Snapshot) ([]core.State, error) {
	shared := projectState(s.Project)
	shared.BaseChecks = baseChecks(s)
	targets := sortedBy(s.Targets, func(r store.TargetRecord) string { return r.Target })
	states := make([]core.State, len(targets))
	index := make(map[string]int, len(targets))
	for i, r := range targets {
		states[i] = shared.Clone()
		states[i].Branch = targetBranch(r)
		if p := r.YieldPreparation; p != nil {
			states[i].YieldPreparation = &core.YieldPreparation{
				Entry: core.SequenceNumber(p.Entry), Segment: core.SegmentID(p.Segment), ResumeKey: core.ActionKey(p.ResumeKey),
				Resumed: p.Resumed, CredentialsKey: core.ActionKey(p.CredentialsKey), CredentialsChecked: p.CredentialsChecked,
			}
		}
		index[r.Target] = i
	}
	stateOf := func(record, target string) (*core.State, error) {
		i, ok := index[target]
		if !ok {
			return nil, fmt.Errorf("%s is on target %q, which has no row", record, target)
		}
		return &states[i], nil
	}
	entryTargets := make(map[int64]string, len(s.Entries))
	for _, r := range sortedBy(s.Entries, entrySeq) {
		record := fmt.Sprintf("entry %d", r.Seq)
		st, err := stateOf(record, r.Target)
		if err != nil {
			return nil, err
		}
		e, err := boardingEntry(r)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", record, err)
		}
		st.Entries = append(st.Entries, e)
		entryTargets[r.Seq] = r.Target
	}
	for _, r := range sortedBy(s.Segments, segmentNumber) {
		record := fmt.Sprintf("segment %d", r.Number)
		st, err := stateOf(record, r.Target)
		if err != nil {
			return nil, err
		}
		g, err := segment(r)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", record, err)
		}
		st.Segments = append(st.Segments, g)
	}
	for _, r := range sortedBy(s.Reports, reportNumber) {
		target, ok := entryTargets[r.Entry]
		if !ok {
			return nil, fmt.Errorf("report %d names entry %d, which is not loaded", r.Number, r.Entry)
		}
		rep, err := trainReport(r)
		if err != nil {
			return nil, fmt.Errorf("report %d: %w", r.Number, err)
		}
		states[index[target]].Reports = append(states[index[target]].Reports, rep)
	}
	latest := latestEntries(s.Entries)
	for i := range states {
		states[i].ForeignLanded = foreignLanded(states[i], latest)
	}
	return states, nil
}

// Records returns the records of states written back over loaded, with the
// project's params, pause, sandbox condition and counters taken from the last
// state and the results of the basic check on bases as loaded. A loaded
// record keeps every field the core does not carry; a build keeps the digest
// of its check on the base while that check's key stays. A new target exists
// unless its state says it is missing, a new entry was submitted at its Since,
// a new segment's build started when its entry, as loaded, entered building, a
// new report names its entry's segment on the train (0 when none) and a new
// answer was given at now; a waive's stored answer holds its report's
// evidence. An entry is ended at its Since when it is landed, or alighted with
// no build. An unknown constant, a pause without its time, more than one
// conflict commit and a new segment whose entry was not loaded building it are
// errors naming the record.
func Records(loaded Snapshot, states []core.State, now time.Time) (Snapshot, error) {
	records, err := toRecords(loaded, states, now)
	if err != nil {
		return Snapshot{}, fmt.Errorf("mapping: project %s: %w", loaded.Project.Project, err)
	}
	return records, nil
}

type writeBack struct {
	project  ids.ProjectID
	now      time.Time
	targets  map[string]store.TargetRecord
	entries  map[int64]store.EntryRecord
	segments map[int64]store.SegmentRecord
	reports  map[train.ReportNumber]store.ReportRecord
}

func toRecords(loaded Snapshot, states []core.State, now time.Time) (Snapshot, error) {
	out := Snapshot{Project: loaded.Project, BaseChecks: slices.Clone(loaded.BaseChecks)}
	if len(states) == 0 {
		return out, nil
	}
	if err := writeProject(&out.Project, states[len(states)-1]); err != nil {
		return Snapshot{}, err
	}
	w := writeBack{
		project:  loaded.Project.Project,
		now:      now,
		targets:  byKey(loaded.Targets, func(r store.TargetRecord) string { return r.Target }),
		entries:  byKey(loaded.Entries, entrySeq),
		segments: byKey(loaded.Segments, segmentNumber),
		reports:  byKey(loaded.Reports, reportNumber),
	}
	for _, s := range states {
		target := string(s.Branch.Name)
		out.Targets = append(out.Targets, w.target(s))
		for _, e := range s.Entries {
			r, err := w.entry(target, e)
			if err != nil {
				return Snapshot{}, fmt.Errorf("entry %d: %w", e.Sequence, err)
			}
			out.Entries = append(out.Entries, r)
		}
		for _, g := range s.Segments {
			r, err := w.segment(target, g)
			if err != nil {
				return Snapshot{}, fmt.Errorf("segment %d: %w", g.ID, err)
			}
			out.Segments = append(out.Segments, r)
		}
		for _, rep := range s.Reports {
			r, err := w.report(s, rep)
			if err != nil {
				return Snapshot{}, fmt.Errorf("report %d: %w", rep.Number, err)
			}
			out.Reports = append(out.Reports, r)
		}
	}
	out.Targets = sortedBy(out.Targets, func(r store.TargetRecord) string { return r.Target })
	out.Entries = sortedBy(out.Entries, entrySeq)
	out.Segments = sortedBy(out.Segments, segmentNumber)
	out.Reports = sortedBy(out.Reports, reportNumber)
	return out, nil
}

func projectState(p store.ProjectRecord) core.State {
	s := core.State{
		Params: core.TrainParams{
			BasicCheckCommand: p.Params.BasicCheckCommand,
			BuildCredentials:  clone(p.Params.BuildCredentials),
			MaxSegments:       p.Params.MaxSegments,
			PollInterval:      p.Params.CheckPollInterval,
			MaxCheckRetries:   p.Params.MaxCheckRetries,
			MaxStepFailures:   p.Params.MaxLocalFailures,
			StepTimeout:       p.Params.StepTimeout,
			FailureDeadline:   p.Params.FailureDeadline,
		},
		Paused:       !p.PausedSince.IsZero(),
		PausedAt:     p.PausedSince,
		NextSequence: core.SequenceNumber(p.Counters.NextEntrySeq),
		NextReport:   core.ReportNumber(p.Counters.NextReportNumber),
		NextSegment:  core.SegmentID(p.Counters.NextSegmentNumber),
	}
	if p.Sandbox != nil {
		s.Sandbox = core.SandboxCondition{RefusedMount: p.Sandbox.Directory, MissingCredentials: clone(p.Sandbox.Credentials)}
	}
	return s
}

// baseChecks returns the results of s whose command is the project's current
// one, in base order.
func baseChecks(s Snapshot) []core.BaseCheck {
	digest := store.DigestCommand(s.Project.Params.BasicCheckCommand)
	var checks []core.BaseCheck
	for _, r := range sortedBy(s.BaseChecks, func(r store.BaseCheckRecord) train.Commit { return r.Base }) {
		if r.CommandDigest == digest {
			checks = append(checks, core.BaseCheck{Base: core.CommitRef(r.Base), Passed: r.Passed})
		}
	}
	return checks
}

func writeProject(p *store.ProjectRecord, s core.State) error {
	if s.Paused && s.PausedAt.IsZero() {
		return errors.New("the project is paused but the pause has no time")
	}
	p.Params = train.Params{
		BasicCheckCommand: s.Params.BasicCheckCommand,
		BuildCredentials:  clone(s.Params.BuildCredentials),
		MaxSegments:       s.Params.MaxSegments,
		CheckPollInterval: s.Params.PollInterval,
		MaxCheckRetries:   s.Params.MaxCheckRetries,
		MaxLocalFailures:  s.Params.MaxStepFailures,
		StepTimeout:       s.Params.StepTimeout,
		FailureDeadline:   s.Params.FailureDeadline,
	}
	p.PausedSince = time.Time{}
	if s.Paused {
		p.PausedSince = s.PausedAt
	}
	p.Sandbox = nil
	if c := s.Sandbox; c.RefusedMount != "" || len(c.MissingCredentials) > 0 {
		cause := train.SandboxCredentialsMissing
		if c.RefusedMount != "" {
			cause = train.SandboxMountRejected
		}
		p.Sandbox = &store.SandboxRecord{Cause: cause, Directory: c.RefusedMount, Credentials: clone(c.MissingCredentials)}
	}
	p.Counters.NextEntrySeq = int64(s.NextSequence)
	p.Counters.NextReportNumber = train.ReportNumber(s.NextReport)
	p.Counters.NextSegmentNumber = int64(s.NextSegment)
	return nil
}

func targetBranch(r store.TargetRecord) core.TargetBranch {
	b := core.TargetBranch{
		Name:              core.BranchRef(r.Target),
		RecordedTip:       core.CommitRef(r.Tip),
		Broken:            r.Broken,
		FailingCommit:     core.CommitRef(r.FailingCommit),
		LastPassingCommit: core.CommitRef(r.LastPassingCommit),
		WaiveRefused:      r.WaiveRefused,
		CheckUsage:        r.CheckUsage,
		TipFailedChecks:   clone(r.TipFailedChecks),
		TipRetries:        r.TipCheckRetries,
		LandedSincePass:   retype[core.UnitRef](r.LandedSincePass),
		LandedWhileBroken: r.LandedWhileBroken,
		TipRead:           core.ActionKey(r.TipReadKey),
		FetchedTip:        core.CommitRef(r.FetchedTip),
		FetchedAgainst:    core.CommitRef(r.FetchedAgainst),
		Missing:           !r.TargetExists,
		Updates:           core.TipUpdate(r.TipUpdates),
	}
	if w := r.RollbackWalk; w != nil {
		b.Walk = &core.RollbackWalk{
			From: core.CommitRef(w.From), Tip: core.CommitRef(w.Tip), First: core.TipUpdate(w.First),
			Start: core.TipUpdate(w.Start), Below: core.TipUpdate(w.Below),
			Gone: convert(w.Gone, func(g store.GoneUnit) core.GoneUnit {
				return core.GoneUnit{
					Entry: core.SequenceNumber(g.Entry), Unit: core.UnitRef(g.Unit), Approval: core.ApprovalRef(g.Approval),
					LandedTip: core.CommitRef(g.LandedTip), AsLanded: g.AsLanded,
				}
			}),
		}
	}
	return b
}

func (w writeBack) target(s core.State) store.TargetRecord {
	b := s.Branch
	r, ok := w.targets[string(b.Name)]
	if !ok {
		r = store.TargetRecord{Project: w.project, Target: string(b.Name)}
	}
	r.Tip = train.Commit(b.RecordedTip)
	r.TargetExists = !b.Missing
	r.Broken = b.Broken
	r.FailingCommit = train.Commit(b.FailingCommit)
	r.LastPassingCommit = train.Commit(b.LastPassingCommit)
	r.TipCheckRetries = b.TipRetries
	r.WaiveRefused = b.WaiveRefused
	r.TipReadKey = ids.IdempotencyKey(b.TipRead)
	r.TipUpdates = int64(b.Updates)
	r.RollbackWalk = nil
	if k := b.Walk; k != nil {
		r.RollbackWalk = &store.RollbackWalk{
			From: train.Commit(k.From), Tip: train.Commit(k.Tip), Start: int64(k.Start), Below: int64(k.Below), First: int64(k.First),
			Gone: convert(k.Gone, func(g core.GoneUnit) store.GoneUnit {
				return store.GoneUnit{
					Entry: int64(g.Entry), Unit: ids.ItemID(g.Unit), Approval: ids.ApprovalID(g.Approval),
					LandedTip: train.Commit(g.LandedTip), AsLanded: g.AsLanded,
				}
			}),
		}
	}
	r.CheckUsage = b.CheckUsage
	r.TipFailedChecks = clone(b.TipFailedChecks)
	r.LandedSincePass = retype[ids.ItemID](b.LandedSincePass)
	r.LandedWhileBroken = b.LandedWhileBroken
	r.FetchedTip = train.Commit(b.FetchedTip)
	r.FetchedAgainst = train.Commit(b.FetchedAgainst)
	r.YieldPreparation = nil
	if y := s.YieldPreparation; y != nil {
		r.YieldPreparation = &store.YieldPreparation{
			Entry: int64(y.Entry), Segment: int64(y.Segment), ResumeKey: ids.IdempotencyKey(y.ResumeKey), Resumed: y.Resumed,
			CredentialsKey: ids.IdempotencyKey(y.CredentialsKey), CredentialsChecked: y.CredentialsChecked,
		}
	}
	return r
}

func boardingEntry(r store.EntryRecord) (core.BoardingEntry, error) {
	status, err1 := entryStates.toCore(r.State)
	priority, err2 := priorities.toCore(r.Priority)
	build, err3 := coreBuild(r.Build)
	deps := make([]core.Dependency, len(r.Dependencies))
	errs := []error{err1, err2, err3}
	for i, d := range r.Dependencies {
		step, err := dependencySteps.toCore(d.Until)
		deps[i], errs = core.Dependency{Unit: core.UnitRef(d.Unit), Step: step}, append(errs, err)
	}
	slices.SortFunc(deps, func(a, b core.Dependency) int { return cmp.Compare(a.Unit, b.Unit) })
	if len(deps) == 0 {
		deps = nil
	}
	return core.BoardingEntry{
		Sequence:         core.SequenceNumber(r.Seq),
		Unit:             core.UnitRef(r.Unit),
		Approval:         core.ApprovalRef(r.Approval),
		Urgent:           r.Urgent,
		Priority:         priority,
		Commits:          core.CommitRange{From: core.CommitRef(r.Range.From), To: core.CommitRef(r.Range.To)},
		Dependencies:     deps,
		Location:         core.BuildLocationRef(r.Location),
		Status:           status,
		Since:            r.StateSince,
		Held:             r.Held,
		HeldAt:           r.HeldAt,
		HoldYieldPending: r.HoldYieldPending,
		BlockingSince:    r.BlockingSince,
		Fix:              coreFix(r.Fix),
		Report:           core.ReportNumber(r.Report),
		LandAsLandedBase: core.CommitRef(r.LandAsLandedBase),
		Build:            build,
		StepFailures:     r.LocalFailures,
		RestorePending:   r.RestorePending,
		GoneReported:     r.GoneReported,
		LandedAt:         core.TipUpdate(r.LandedTipUpdate),
	}, errors.Join(errs...)
}

func (w writeBack) entry(target string, e core.BoardingEntry) (store.EntryRecord, error) {
	r, ok := w.entries[int64(e.Sequence)]
	if !ok {
		r = store.EntryRecord{Project: w.project, Seq: int64(e.Sequence), Target: target, SubmittedAt: e.Since}
	}
	state, err1 := entryStates.toContract(e.Status)
	priority, err2 := priorities.toContract(e.Priority)
	build, err3 := buildRecord(e.Build)
	if was := r.Build; build != nil && was != nil && build.OnBase && build.StepKey != "" && build.StepKey == was.StepKey {
		build.BaseCheckDigest = was.BaseCheckDigest
	}
	errs := []error{err1, err2, err3}
	r.Dependencies = nil
	for _, d := range e.Dependencies {
		until, err := dependencySteps.toContract(d.Step)
		r.Dependencies, errs = append(r.Dependencies, train.Dependency{Unit: ids.ItemID(d.Unit), Until: until}), append(errs, err)
	}
	r.Unit = ids.ItemID(e.Unit)
	r.Approval = ids.ApprovalID(e.Approval)
	r.Urgent = e.Urgent
	r.Priority = priority
	r.Range = train.CommitRange{From: train.Commit(e.Commits.From), To: train.Commit(e.Commits.To)}
	r.Location = string(e.Location)
	r.State = state
	r.StateSince = e.Since
	r.Held = e.Held
	r.HeldAt = e.HeldAt
	r.HoldYieldPending = e.HoldYieldPending
	r.BlockingSince = e.BlockingSince
	r.Fix = fixRecord(e.Fix)
	r.Report = train.ReportNumber(e.Report)
	r.LandAsLandedBase = train.Commit(e.LandAsLandedBase)
	r.Build = build
	r.LocalFailures = e.StepFailures
	r.RestorePending = e.RestorePending
	r.GoneReported = e.GoneReported
	r.LandedTipUpdate = int64(e.LandedAt)
	r.EndedAt = time.Time{}
	if ended(e) {
		r.EndedAt = e.Since
	}
	return r, errors.Join(errs...)
}

// ended tells whether e is stored as ended: an alighted entry whose script
// step still runs stays unfinished, so its yield can still be appended.
func ended(e core.BoardingEntry) bool {
	return e.Status == core.EntryLanded || e.Status == core.EntryAlighted && e.Build == nil
}

func coreBuild(b *store.Build) (*core.Build, error) {
	if b == nil {
		return nil, nil
	}
	step, err := buildSteps.toCore(b.Step)
	switch {
	case b.OnBase && step == core.StepBasicCheck:
		step = core.StepBaseCheck
	case b.OnBase:
		err = errors.Join(err, fmt.Errorf("build step %q is on the base", b.Step))
	}
	return &core.Build{
		Segment:           core.SegmentID(b.Segment),
		Base:              core.CommitRef(b.Base),
		CompareFetchedTip: b.CompareFetchedTip,
		Step:              step,
		StepKey:           core.ActionKey(b.StepKey),
		Redo:              b.Redo,
		Tip:               core.CommitRef(b.Tip),
		ChangedFiles:      clone(b.ChangedFiles),
		BasicCheckOutput:  b.BasicCheckOutput,
		ContainsKey:       core.ActionKey(b.ContainsKey),
		CredentialsKey:    core.ActionKey(b.CredentialsKey),
		Branch:            core.BranchRef(b.Branch),
		Urgent:            b.Urgent,
	}, err
}

// buildRecord returns b as the store keeps it, the check on the base as the
// basic check marked on the base, without the digest of that check's command.
func buildRecord(b *core.Build) (*store.Build, error) {
	if b == nil {
		return nil, nil
	}
	step, onBase := b.Step, b.Step == core.StepBaseCheck
	if onBase {
		step = core.StepBasicCheck
	}
	kind, err := buildSteps.toContract(step)
	return &store.Build{
		Segment:           int64(b.Segment),
		Base:              train.Commit(b.Base),
		Step:              kind,
		StepKey:           ids.IdempotencyKey(b.StepKey),
		Tip:               train.Commit(b.Tip),
		Branch:            string(b.Branch),
		CompareFetchedTip: b.CompareFetchedTip,
		Redo:              b.Redo,
		ChangedFiles:      clone(b.ChangedFiles),
		BasicCheckOutput:  b.BasicCheckOutput,
		ContainsKey:       ids.IdempotencyKey(b.ContainsKey),
		CredentialsKey:    ids.IdempotencyKey(b.CredentialsKey),
		Urgent:            b.Urgent,
		OnBase:            onBase,
	}, err
}

func coreFix(f *store.FixedSegment) *core.FixedSegment {
	if f == nil {
		return nil
	}
	return &core.FixedSegment{Base: core.CommitRef(f.Base), Tip: core.CommitRef(f.Tip), Fixes: retype[core.CommitRef](f.Fixes)}
}

func fixRecord(f *core.FixedSegment) *store.FixedSegment {
	if f == nil {
		return nil
	}
	return &store.FixedSegment{Base: train.Commit(f.Base), Tip: train.Commit(f.Tip), Fixes: retype[train.Commit](f.Fixes)}
}

func segment(r store.SegmentRecord) (core.Segment, error) {
	status, statusErr := segmentStates.toCore(r.State)
	errs := []error{statusErr}
	var void core.VoidReason
	if r.VoidReason != "" {
		var err error
		void, err = voidReasons.toCore(r.VoidReason)
		errs = append(errs, err)
	}
	var times map[core.SegmentStatus]time.Time
	for state, when := range r.StateTimes {
		st, err := segmentStates.toCore(state)
		if times == nil {
			times = make(map[core.SegmentStatus]time.Time, len(r.StateTimes))
		}
		times[st], errs = when, append(errs, err)
	}
	var waiver *core.Waiver
	if r.WaiverReason != "" || r.WaiverBy != "" || r.WaiverReport != 0 {
		waiver = &core.Waiver{Reason: r.WaiverReason, By: core.RunRef(r.WaiverBy), Report: core.ReportNumber(r.WaiverReport)}
	}
	return core.Segment{
		ID:               core.SegmentID(r.Number),
		Entry:            core.SequenceNumber(r.Entry),
		Position:         r.Position,
		Base:             core.CommitRef(r.Base),
		Tip:              core.CommitRef(r.Tip),
		Branch:           core.BranchRef(r.Branch),
		ChangedFiles:     clone(r.ChangedFiles),
		Status:           status,
		Urgent:           r.Urgent,
		CheckRequest:     core.CheckRequestRef(r.CheckRequestRef),
		CheckRequestLink: r.CheckRequestLink,
		Checks: convert(r.Checks, func(c train.CheckRun) core.Check {
			return core.Check{Ref: core.CheckRef(c.Name), Link: c.Link, Started: c.StartedAt, Finished: c.EndedAt}
		}),
		PolledAt:        r.PolledAt,
		FailedChecks:    clone(r.FailedChecks),
		Retries:         r.Retries,
		RetryDue:        r.RetryDue,
		Waiver:          waiver,
		WaitingForAhead: r.WaitingForAhead,
		VoidReason:      void,
		StatusTimes:     times,
		CheckKey:        core.ActionKey(r.CheckKey),
		Landing:         core.ActionKey(r.LandingKey),
		LandingUnknown:  r.LandingUnknown,
	}, errors.Join(errs...)
}

func (w writeBack) segment(target string, g core.Segment) (store.SegmentRecord, error) {
	r, ok := w.segments[int64(g.ID)]
	if !ok {
		e, loaded := w.entries[int64(g.Entry)]
		if !loaded || e.State != train.EntryBuilding || e.Build == nil || e.Build.Segment != int64(g.ID) {
			return r, fmt.Errorf("the segment is new but entry %d was not loaded building it", g.Entry)
		}
		r = store.SegmentRecord{Project: w.project, Number: int64(g.ID), Target: target, BuildStartedAt: e.StateSince}
	}
	state, stateErr := segmentStates.toContract(g.Status)
	errs := []error{stateErr}
	r.VoidReason = ""
	if g.VoidReason != "" {
		var err error
		r.VoidReason, err = voidReasons.toContract(g.VoidReason)
		errs = append(errs, err)
	}
	r.StateTimes = nil
	for status, when := range g.StatusTimes {
		st, err := segmentStates.toContract(status)
		if r.StateTimes == nil {
			r.StateTimes = make(store.StateTimes, len(g.StatusTimes))
		}
		r.StateTimes[st], errs = when, append(errs, err)
	}
	if g.Waiver == nil {
		r.WaiverReason, r.WaiverBy, r.WaiverReport = "", "", 0
	} else {
		r.WaiverReason, r.WaiverBy, r.WaiverReport = g.Waiver.Reason, ids.RunID(g.Waiver.By), train.ReportNumber(g.Waiver.Report)
	}
	r.Entry = int64(g.Entry)
	r.Position = g.Position
	r.Base = train.Commit(g.Base)
	r.Tip = train.Commit(g.Tip)
	r.Branch = string(g.Branch)
	r.State = state
	r.Urgent = g.Urgent
	r.CheckRequestRef = string(g.CheckRequest)
	r.CheckRequestLink = g.CheckRequestLink
	r.Checks = convert(g.Checks, func(c core.Check) train.CheckRun {
		return train.CheckRun{Name: string(c.Ref), Link: c.Link, StartedAt: c.Started, EndedAt: c.Finished}
	})
	r.ChangedFiles = clone(g.ChangedFiles)
	r.PolledAt = g.PolledAt
	r.FailedChecks = clone(g.FailedChecks)
	r.Retries = g.Retries
	r.RetryDue = g.RetryDue
	r.WaitingForAhead = g.WaitingForAhead
	r.CheckKey = ids.IdempotencyKey(g.CheckKey)
	r.LandingKey = ids.IdempotencyKey(g.Landing)
	r.LandingUnknown = g.LandingUnknown
	return r, errors.Join(errs...)
}

func trainReport(r store.ReportRecord) (core.TrainReport, error) {
	reason, err1 := reportReasons.toCore(r.Reason)
	answer, err2 := coreAnswer(r.AnswerKind, r.Answer)
	evidence, err3 := coreEvidence(r.Evidence, r.CanRetry, r.CanWaive)
	return core.TrainReport{
		Number:       core.ReportNumber(r.Number),
		Entry:        core.SequenceNumber(r.Entry),
		Reason:       reason,
		Evidence:     evidence,
		Answer:       answer,
		IssuedAt:     r.IssuedAt,
		Stopped:      r.Stopped,
		StoppedSince: r.StoppedSince,
	}, errors.Join(err1, err2, err3)
}

// report writes rep back. An answer the core's equal keeps its stored form,
// whose waiver holds the evidence the waive answered.
func (w writeBack) report(s core.State, rep core.TrainReport) (store.ReportRecord, error) {
	r, ok := w.reports[train.ReportNumber(rep.Number)]
	if !ok {
		r = store.ReportRecord{Project: w.project, Number: train.ReportNumber(rep.Number), Segment: segmentOnTrain(s, rep.Entry)}
	}
	reason, err := reportReasons.toContract(rep.Reason)
	if err != nil {
		return r, err
	}
	if r.Evidence, err = evidenceRecord(rep.Evidence); err != nil {
		return r, err
	}
	r.CanRetry, r.CanWaive = rep.Evidence.Retryable, rep.Evidence.Waivable
	stored, storedErr := coreAnswer(r.AnswerKind, r.Answer)
	if storedErr != nil || !reflect.DeepEqual(stored, rep.Answer) {
		if r.AnswerKind, r.Answer, err = answerRecord(rep.Answer, r.Evidence); err != nil {
			return r, err
		}
		switch {
		case rep.Answer == nil:
			r.AnsweredAt = time.Time{}
		case r.AnsweredAt.IsZero():
			r.AnsweredAt = w.now
		}
	}
	r.Entry = int64(rep.Entry)
	r.Kind = reportKind(rep.Reason)
	r.Reason = reason
	r.IssuedAt = rep.IssuedAt
	r.Stopped = rep.Stopped
	r.StoppedSince = rep.StoppedSince
	return r, nil
}

func segmentOnTrain(s core.State, entry core.SequenceNumber) int64 {
	var number int64
	for _, g := range s.Segments {
		switch g.Status {
		case core.SegmentAwaitingCheck, core.SegmentChecking, core.SegmentPassed, core.SegmentFailed:
			if g.Entry == entry {
				number = max(number, int64(g.ID))
			}
		}
	}
	return number
}

func coreAnswer(kind train.AnswerKind, a store.ReportAnswer) (*core.Answer, error) {
	if kind == "" {
		return nil, nil
	}
	k, err := answerKinds.toCore(kind)
	answer := &core.Answer{Kind: k, Fix: coreFix(a.Fix)}
	if a.Waiver != nil {
		answer.Waiver = &core.Waiver{Reason: a.Waiver.Reason, By: core.RunRef(a.Waiver.By), Report: core.ReportNumber(a.Waiver.Report)}
	}
	return answer, err
}

// answerRecord returns a as the store keeps it; a waiver holds evidence, the
// evidence of the report it answers.
func answerRecord(a *core.Answer, evidence train.Evidence) (train.AnswerKind, store.ReportAnswer, error) {
	if a == nil {
		return "", store.ReportAnswer{}, nil
	}
	kind, err := answerKinds.toContract(a.Kind)
	answer := store.ReportAnswer{Fix: fixRecord(a.Fix)}
	if w := a.Waiver; w != nil {
		answer.Waiver = &train.Waiver{Reason: w.Reason, By: ids.RunID(w.By), Report: train.ReportNumber(w.Report), Evidence: evidence}
	}
	return kind, answer, err
}

func coreEvidence(e train.Evidence, retryable, waivable bool) (core.Evidence, error) {
	var errs []error
	ev := core.Evidence{
		Base:          core.CommitRef(e.Base),
		ConflictFiles: clone(e.ConflictFiles),
		Output:        e.BasicCheckOutput,
		Failures: convert(e.FailedChecks, func(f train.FailedCheck) core.CheckFailure {
			class, err := failureClasses.toCore(f.Class)
			errs = append(errs, err)
			return core.CheckFailure{
				Check: f.Name, Test: f.Test, Link: f.Link, Class: class, Retryable: f.Retryable, Files: clone(f.Files), FilesKnown: f.FilesKnown,
			}
		}),
		ChangedFiles:   clone(e.ChangedFiles),
		Basis:          e.Basis,
		Retryable:      retryable,
		Waivable:       waivable,
		UnlandedInBase: e.UnlandedInBase,
		NotRestored:    e.NotRestored,
	}
	if e.ConflictCommit != "" {
		ev.ConflictCommits = []core.CommitRef{core.CommitRef(e.ConflictCommit)}
	}
	return ev, errors.Join(errs...)
}

// evidenceRecord returns e as the contract holds it, without Retryable and
// Waivable, which the report record keeps beside it.
func evidenceRecord(e core.Evidence) (train.Evidence, error) {
	if len(e.ConflictCommits) > 1 {
		return train.Evidence{}, fmt.Errorf("the evidence has %d conflict commits and at most one can be stored", len(e.ConflictCommits))
	}
	var errs []error
	ev := train.Evidence{
		Base:             train.Commit(e.Base),
		ConflictFiles:    clone(e.ConflictFiles),
		BasicCheckOutput: e.Output,
		FailedChecks: convert(e.Failures, func(f core.CheckFailure) train.FailedCheck {
			class, err := failureClasses.toContract(f.Class)
			errs = append(errs, err)
			return train.FailedCheck{
				Name: f.Check, Test: f.Test, Link: f.Link, Class: class, Retryable: f.Retryable, Files: clone(f.Files), FilesKnown: f.FilesKnown,
			}
		}),
		ChangedFiles:   clone(e.ChangedFiles),
		Basis:          e.Basis,
		UnlandedInBase: e.UnlandedInBase,
		NotRestored:    e.NotRestored,
	}
	if len(e.ConflictCommits) == 1 {
		ev.ConflictCommit = train.Commit(e.ConflictCommits[0])
	}
	return ev, errors.Join(errs...)
}

func latestEntries(entries []store.EntryRecord) map[ids.ItemID]store.EntryRecord {
	latest := make(map[ids.ItemID]store.EntryRecord, len(entries))
	for _, r := range entries {
		if l, ok := latest[r.Unit]; !ok || r.Seq > l.Seq {
			latest[r.Unit] = r
		}
	}
	return latest
}

func foreignLanded(s core.State, latest map[ids.ItemID]store.EntryRecord) map[core.UnitRef]bool {
	var landed map[core.UnitRef]bool
	for _, e := range s.Entries {
		for _, d := range e.Dependencies {
			r, ok := latest[ids.ItemID(d.Unit)]
			if !ok || r.Target == string(s.Branch.Name) {
				continue
			}
			if landed == nil {
				landed = make(map[core.UnitRef]bool)
			}
			landed[d.Unit] = r.State == train.EntryLanded
		}
	}
	return landed
}

func entrySeq(r store.EntryRecord) int64 { return r.Seq }

func segmentNumber(r store.SegmentRecord) int64 { return r.Number }

func reportNumber(r store.ReportRecord) train.ReportNumber { return r.Number }

func sortedBy[R any, K cmp.Ordered](rs []R, key func(R) K) []R {
	s := slices.Clone(rs)
	slices.SortStableFunc(s, func(a, b R) int { return cmp.Compare(key(a), key(b)) })
	return s
}

func byKey[R any, K comparable](rs []R, key func(R) K) map[K]R {
	m := make(map[K]R, len(rs))
	for _, r := range rs {
		m[key(r)] = r
	}
	return m
}

// convert maps each element of s with f; an empty s gives nil, as the store
// reads an empty list back.
func convert[S, T any](s []S, f func(S) T) []T {
	if len(s) == 0 {
		return nil
	}
	t := make([]T, len(s))
	for i, v := range s {
		t[i] = f(v)
	}
	return t
}

func retype[T, S ~string](s []S) []T {
	return convert(s, func(v S) T { return T(v) })
}

func clone[T any](s []T) []T {
	return convert(s, func(v T) T { return v })
}

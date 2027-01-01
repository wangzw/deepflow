package core

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// quickParams are the train params of the gate's scenarios.
func quickParams() TrainParams {
	return TrainParams{
		BasicCheckCommand: "make check", MaxSegments: 2, PollInterval: time.Minute, MaxCheckRetries: 2,
		MaxStepFailures: 3, StepTimeout: 10 * time.Minute, FailureDeadline: 24 * time.Hour,
	}
}

type namedScenario struct {
	name string
	scenario
}

func regularUnit(u UnitRef, deps ...Dependency) scenarioUnit {
	return scenarioUnit{unit: u, priority: PriorityRegular, deps: deps}
}

func priorityUnit(u UnitRef, deps ...Dependency) scenarioUnit {
	return scenarioUnit{unit: u, priority: PriorityHigh, deps: deps}
}

// urgentUnit is unit u marked urgent, with priority p.
func urgentUnit(u UnitRef, p Priority, deps ...Dependency) scenarioUnit {
	return scenarioUnit{unit: u, priority: p, urgent: true, deps: deps}
}

// quickParamsWith returns quickParams with change applied.
func quickParamsWith(change func(*TrainParams)) TrainParams {
	p := quickParams()
	change(&p)
	return p
}

// quickScenarios are the gate's scenarios, the largest first; together they produce every variant of
// coverageNames. Each ceiling is at most 1.2 times the states the scenario reached when its bounds were chosen.
func quickScenarios() []namedScenario {
	two := []scenarioUnit{regularUnit("a"), regularUnit("b")}
	credentials := quickParamsWith(func(p *TrainParams) { p.BuildCredentials = []string{"token"} })
	noRetry := quickParams()
	noRetry.MaxCheckRetries = 0
	return []namedScenario{
		{"retry-answers", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			params: noRetry, allAnswers: true, budget: budget{budgetInfrastructure: 1}, ceiling: 10_407,
		}},
		{"capacity", scenario{
			units:    []scenarioUnit{regularUnit("a"), priorityUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			capacity: &platformCapacity{total: 1, usage: 1}, budget: budget{budgetInfrastructure: 1}, ceiling: 2550,
		}},
		{"basic", scenario{units: two, ceiling: 283}},
		{"dependency", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			budget: budget{budgetUnknownLanding: 1}, ceiling: 400,
		}},
		{"alight-resubmit", scenario{units: two, budget: budget{budgetAlight: 1, budgetResubmit: 1}, ceiling: 4538}},
		{"failure-fix", scenario{units: two, budget: budget{budgetCheckFailure: 1}, ceiling: 7363}},
		{"hold", scenario{units: two, budget: budget{budgetHold: 1, budgetConflict: 1}, ceiling: 8016}},
		{"hold-yield", scenario{
			units: []scenarioUnit{regularUnit("a"), priorityUnit("b")}, budget: budget{budgetHold: 1},
			ceiling: 2982,
		}},
		{"external", scenario{units: two, budget: budget{budgetTipPush: 1, budgetUnknownLanding: 1}, ceiling: 1471}},
		{"external-one-unit", scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetExternalPush: 1, budgetTipPush: 1, budgetBranchDeleted: 1, budgetUnknownLanding: 1}, ceiling: 1798,
		}},
		{"update", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			budget: budget{budgetUpdate: 2}, ceiling: 3339,
		}},
		{"landed-resubmit", scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetAlight: 1, budgetResubmit: 1, budgetUnknownLanding: 1}, ceiling: 110,
		}},
		{"step-failures", scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetRemoteFailure: 1, budgetLocalLoss: 2, budgetNeverStarted: 1, budgetHold: 1},
			params: quickParamsWith(func(p *TrainParams) { p.MaxStepFailures = 2 }), ceiling: 2079,
		}},
		{"basic-check", scenario{units: two, budget: budget{budgetBasicCheckFailure: 1}, ceiling: 5436}},
		{"content-on-base", scenario{
			units: []scenarioUnit{regularUnit("a")}, budget: budget{budgetCheckFailure: 1, budgetNoChange: 1}, ceiling: 483,
		}},
		{"content-on-base-rollback", scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetCheckFailure: 1, budgetNoChange: 1, budgetTipPush: 1, budgetRollback: 1}, ceiling: 2880,
		}},
		{"sandbox-credentials", scenario{
			units: two, budget: budget{budgetMountRefused: 1, budgetCredentialsMissing: 1}, params: credentials,
			ceiling: 1692,
		}},
		{"hold-yield-prepare", scenario{
			units: []scenarioUnit{regularUnit("a"), priorityUnit("b")}, budget: budget{budgetHold: 1, budgetMountRefused: 1},
			ceiling: 7783,
		}},
		{"pending-poll", scenario{units: two, budget: budget{budgetPending: 2}, ceiling: 775}},
		{"rollback", scenario{units: two, budget: budget{budgetRollback: 1}, ceiling: 768}},
		{"rollback-one-unit", scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetRollback: 1, budgetTargetDeleted: 1, budgetTipPush: 1}, ceiling: 2353,
		}},
		{"breakage", scenario{units: two, budget: budget{budgetBreakage: 2, budgetTipInfra: 1}, ceiling: 4394}},
		{"urgent", scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh)},
			budget: budget{budgetBreakage: 1}, ceiling: 3243,
		}},
		{"urgent-one-unit", scenario{
			units: []scenarioUnit{urgentUnit("b", PriorityHigh)}, budget: budget{budgetBreakage: 1, budgetHold: 1}, ceiling: 290,
		}},
		{"landing-refused", scenario{units: []scenarioUnit{regularUnit("a")}, budget: budget{budgetLandingRefused: 1}, ceiling: 64}},
		{"pause", scenario{units: two, budget: budget{budgetPause: 1}, ceiling: 849}},
		{"pause-report", scenario{
			units: []scenarioUnit{regularUnit("a")}, budget: budget{budgetPause: 1, budgetCheckFailure: 1}, ceiling: 339,
		}},
	}
}

// landedMark is 1 when every unit of the scenario has landed, 0 otherwise.
func (sc *scenario) landedMark(w world) uint64 {
	for _, u := range sc.units {
		if e := w.State.latestEntry(u.unit); e == nil || e.Status != EntryLanded {
			return 0
		}
	}
	return 1
}

// The variants of input, result and event the coverage check of TestExploreQuick looks for.
const (
	coverSubmit = iota
	coverHold
	coverRelease
	coverAlight
	coverFixAnswer
	coverRebuildAnswer
	coverFetchDone
	coverReplayDone
	coverBasicCheckDone
	coverPushDone
	coverCheckStartDone
	coverCheckConcluded
	coverFastForwardSucceeded
	coverFastForwardUnknown
	coverFastForwardTipMoved
	coverFastForwardProtected
	coverTipReadDone
	coverLandedPageChecked
	coverReplayConflict
	coverCheckFailed
	coverBoarded
	coverLanded
	coverLandedContentGone
	coverTargetBroken
	coverTargetBrokenContinued
	coverTargetRecovered
	coverReportConflict
	coverReportInChange
	coverReportUnclear
	coverReportTargetMissing
	coverReportLandingRefused
	coverVoidCascaded
	coverVoidAnswer
	coverVoidDeadline
	coverVoidAlight
	coverVoidYielded
	coverVoidDisplaced
	coverVoidRebuildAsUrgent
	coverVoidExternalChange
	coverVoidBranchChanged
	coverVoidTargetMissing
	coverYieldHold
	coverYieldAlight
	coverUpdate
	coverSubmitLanded
	coverStepFailedRemote
	coverStepFailedLocal
	coverStepFailedNeverStarted
	coverRestored
	coverNotRestored
	coverNoChange
	coverContainsChecked
	coverContainsElsewhere
	coverBasicCheckFailed
	coverNotSwitchedBack
	coverSandboxResumed
	coverCredentialsPresent
	coverBlockedMount
	coverBlockedCredentials
	coverUnusableMount
	coverUnusableCredentials
	coverVoidDependency
	coverReportBasicCheck
	coverReportContentOnBase
	coverReportStepsFailing
	coverBoardedBasicCheckFailure
	coverYieldNotRestored
	coverRetryAnswer
	coverWaiveAnswer
	coverWaitForAheadAnswer
	coverCheckRetried
	coverCheckPending
	coverCheckCancelled
	coverCheckTimeout
	coverCheckNotStarted
	coverCheckNotRetryable
	coverCheckRequestClosed
	coverReportRetriesExhausted
	coverReportNotRetryable
	coverReportRequestClosed
	coverVoidRequestClosed
	coverLandedWaived
	coverRejectedForReason
	coverRejectedNotRetryable
	coverRejectedWaiveIncomplete
	coverAsRebuild
	coverPause
	coverResume
	coverVariants
)

var coverageNames = [coverVariants]string{
	coverSubmit: "Submit", coverHold: "Hold", coverRelease: "Release", coverAlight: "Alight",
	coverFixAnswer: "FixAnswer", coverRebuildAnswer: "RebuildAnswer", coverFetchDone: "FetchDone",
	coverReplayDone: "ReplayDone", coverBasicCheckDone: "BasicCheckDone", coverPushDone: "PushDone",
	coverCheckStartDone: "CheckStartDone", coverCheckConcluded: "CheckConcluded",
	coverFastForwardSucceeded: "FastForwardDone succeeded", coverFastForwardUnknown: "FastForwardDone unknown",
	coverFastForwardTipMoved: "FastForwardDone tip_moved", coverFastForwardProtected: "FastForwardDone protected",
	coverTipReadDone: "TipReadDone", coverLandedPageChecked: "LandedPageChecked",
	coverReplayConflict: "ReplayConflict", coverCheckFailed: "CheckFailed",
	coverBoarded: "Boarded", coverLanded: "Landed", coverLandedContentGone: "LandedContentGone",
	coverTargetBroken: "TargetBroken new", coverTargetBrokenContinued: "TargetBroken continued",
	coverTargetRecovered: "TargetRecovered",
	coverReportConflict:  "report replay_conflict",
	coverReportInChange:  "report check_failed_in_change", coverReportUnclear: "report check_failed_unclear",
	coverReportTargetMissing: "report target_missing", coverReportLandingRefused: "report landing_refused",
	coverVoidCascaded: "Voided cascaded", coverVoidAnswer: "Voided answer", coverVoidDeadline: "Voided deadline",
	coverVoidAlight: "Voided alight", coverVoidYielded: "Voided yielded_to_priority",
	coverVoidDisplaced: "Voided displaced_by_urgent", coverVoidRebuildAsUrgent: "Voided rebuild_as_urgent", coverYieldHold: "Yielded hold",
	coverYieldAlight: "Yielded alight", coverUpdate: "Update", coverSubmitLanded: "Submit of a landed unit",
	coverStepFailedRemote: "StepFailed fetch or push", coverStepFailedLocal: "StepFailed replay or basic check",
	coverStepFailedNeverStarted: "StepFailed never started", coverRestored: "RestoreDone restored",
	coverNotRestored: "RestoreDone not restored", coverNoChange: "NoChange", coverContainsChecked: "ContainsChecked",
	coverContainsElsewhere: "ContainsChecked away from the recorded tip",
	coverBasicCheckFailed:  "BasicCheckFailed", coverNotSwitchedBack: "BasicCheckDone not switched back",
	coverSandboxResumed: "SandboxResumed", coverCredentialsPresent: "CredentialsPresent",
	coverBlockedMount: "ActionBlocked mount_refused", coverBlockedCredentials: "ActionBlocked credentials_missing",
	coverUnusableMount: "SandboxUnusable mount_refused", coverUnusableCredentials: "SandboxUnusable credentials_missing",
	coverVoidDependency: "Voided dependency_unmet", coverReportBasicCheck: "report basic_check_failed",
	coverReportContentOnBase: "report content_on_base", coverReportStepsFailing: "report steps_keep_failing",
	coverBoardedBasicCheckFailure: "Boarded with a basic check failure", coverYieldNotRestored: "Yielded not restored",
	coverRetryAnswer: "RetryAnswer", coverWaiveAnswer: "WaiveAnswer",
	coverWaitForAheadAnswer: "WaitForAheadAnswer", coverCheckRetried: "CheckRetried",
	coverCheckPending: "CheckConcluded pending", coverCheckCancelled: "CheckFailed cancelled",
	coverCheckTimeout: "CheckFailed timeout", coverCheckNotStarted: "CheckFailed not_started",
	coverCheckNotRetryable: "CheckFailed not retryable", coverCheckRequestClosed: "CheckFailed request closed",
	coverReportRetriesExhausted: "report retries_exhausted", coverReportNotRetryable: "report check_not_retryable",
	coverReportRequestClosed: "report check_request_closed", coverVoidRequestClosed: "Voided check_request_closed",
	coverLandedWaived: "Landed waived", coverRejectedForReason: "rejected not_accepted_for_reason",
	coverRejectedNotRetryable: "rejected not_retryable", coverRejectedWaiveIncomplete: "rejected waive_incomplete",
	coverAsRebuild:          "reply as rebuild",
	coverVoidExternalChange: "Voided external_change", coverVoidBranchChanged: "Voided branch_changed",
	coverVoidTargetMissing: "Voided target_missing",
	coverPause:             "Pause", coverResume: "Resume",
}

var voidCoverage = map[VoidReason]int{
	VoidCascaded: coverVoidCascaded, VoidAnswer: coverVoidAnswer, VoidDeadline: coverVoidDeadline,
	VoidAlight: coverVoidAlight, VoidYieldedToPriority: coverVoidYielded, VoidDisplacedByUrgent: coverVoidDisplaced,
	VoidRebuildAsUrgent: coverVoidRebuildAsUrgent, VoidDependencyUnmet: coverVoidDependency,
	VoidCheckRequestClosed: coverVoidRequestClosed, VoidExternalChange: coverVoidExternalChange,
	VoidBranchChanged: coverVoidBranchChanged,
	VoidTargetMissing: coverVoidTargetMissing,
}

var reportCoverage = map[ReportReason]int{
	ReasonReplayConflict: coverReportConflict, ReasonCheckFailedInChange: coverReportInChange,
	ReasonCheckFailedUnclear: coverReportUnclear, ReasonBasicCheckFailed: coverReportBasicCheck,
	ReasonContentOnBase: coverReportContentOnBase, ReasonStepsKeepFailing: coverReportStepsFailing,
	ReasonRetriesExhausted: coverReportRetriesExhausted, ReasonCheckNotRetryable: coverReportNotRetryable,
	ReasonCheckRequestClosed: coverReportRequestClosed, ReasonTargetMissing: coverReportTargetMissing,
	ReasonLandingRefused: coverReportLandingRefused,
}

var blockCoverage = map[BlockCause][2]int{
	BlockMountRefused:       {coverBlockedMount, coverUnusableMount},
	BlockCredentialsMissing: {coverBlockedCredentials, coverUnusableCredentials},
}

var failureCoverage = map[FailureClass]int{
	FailureCancelled: coverCheckCancelled, FailureTimeout: coverCheckTimeout, FailureNotStarted: coverCheckNotStarted,
}

var rejectionCoverage = map[NotApplicableReason]int{
	NotAcceptedForReason: coverRejectedForReason, NotRetryable: coverRejectedNotRetryable,
	WaiveIncomplete: coverRejectedWaiveIncomplete,
}

// coverSet holds one bit for each variant of coverageNames.
type coverSet [(coverVariants + 63) / 64]uint64

func (c *coverSet) add(i int) { c[i/64] |= 1 << (i % 64) }

func (c *coverSet) has(i int) bool { return c[i/64]&(1<<(i%64)) != 0 }

func (c *coverSet) union(o coverSet) {
	for i := range c {
		c[i] |= o[i]
	}
}

// coverage returns the variants transition s produces, one bit each.
func coverage(s step) coverSet {
	var m coverSet
	in := -1
	switch x := s.input.(type) {
	case Submit:
		in = coverSubmit
		if s.reply != nil && s.reply.Outcome == EntryLanded {
			m.add(coverSubmitLanded)
		}
	case Update:
		in = coverUpdate
	case StepFailed:
		switch form, _, _ := strings.Cut(string(x.Key), "/"); {
		case x.NeverStarted:
			in = coverStepFailedNeverStarted
		case form == string(StepFetch) || form == string(StepPush):
			in = coverStepFailedRemote
		default:
			in = coverStepFailedLocal
		}
	case RestoreDone:
		in = coverRestored
		if !x.Restored {
			in = coverNotRestored
		}
	case NoChange:
		in = coverNoChange
	case ContainsChecked:
		in = coverContainsChecked
		if len(x.On) > 0 && !slices.ContainsFunc(s.events, func(ev Event) bool { _, ok := ev.(Landed); return ok }) {
			in = coverContainsElsewhere
		}
	case BasicCheckFailed:
		in = coverBasicCheckFailed
	case SandboxResumed:
		in = coverSandboxResumed
	case CredentialsPresent:
		in = coverCredentialsPresent
	case ActionBlocked:
		if c, ok := blockCoverage[x.Cause]; ok {
			in = c[0]
		}
	case Hold:
		in = coverHold
	case Release:
		in = coverRelease
	case Pause:
		in = coverPause
	case Resume:
		in = coverResume
	case Alight:
		in = coverAlight
	case FixAnswer:
		in = coverFixAnswer
	case RebuildAnswer:
		in = coverRebuildAnswer
	case RetryAnswer:
		in = coverRetryAnswer
	case WaiveAnswer:
		in = coverWaiveAnswer
	case WaitForAheadAnswer:
		in = coverWaitForAheadAnswer
	case CheckRetried:
		in = coverCheckRetried
	case FetchDone:
		in = coverFetchDone
	case ReplayDone:
		in = coverReplayDone
	case BasicCheckDone:
		in = coverBasicCheckDone
		if x.NotSwitchedBack {
			in = coverNotSwitchedBack
		}
	case PushDone:
		in = coverPushDone
	case CheckStartDone:
		in = coverCheckStartDone
	case CheckConcluded:
		in = coverCheckConcluded
		if x.Conclusion == ConclusionPending {
			in = coverCheckPending
		}
	case FastForwardDone:
		switch x.Outcome {
		case FastForwardUnknown:
			in = coverFastForwardUnknown
		case FastForwardTipMoved:
			in = coverFastForwardTipMoved
		case FastForwardProtected:
			in = coverFastForwardProtected
		default:
			in = coverFastForwardSucceeded
		}
	case TipReadDone:
		in = coverTipReadDone
	case LandedPageChecked:
		in = coverLandedPageChecked
	case ReplayConflict:
		in = coverReplayConflict
	case CheckFailed:
		in = coverCheckFailed
		if x.RequestClosed {
			m.add(coverCheckRequestClosed)
		}
		for _, f := range x.Failures {
			if f.Retryable {
				coverBit(&m, failureCoverage, f.Class)
			} else {
				m.add(coverCheckNotRetryable)
			}
		}
	}
	if in >= 0 {
		m.add(in)
	}
	if r := s.reply; r != nil {
		var na NotApplicableError
		if errors.As(r.Err, &na) {
			coverBit(&m, rejectionCoverage, na.Reason)
		}
		if r.AsRebuild {
			m.add(coverAsRebuild)
		}
	}
	for _, ev := range s.events {
		switch ev := ev.(type) {
		case Boarded:
			m.add(coverBoarded)
			if ev.BasicCheckFailure != "" {
				m.add(coverBoardedBasicCheckFailure)
			}
		case Landed:
			m.add(coverLanded)
			if ev.Waiver != nil {
				m.add(coverLandedWaived)
			}
		case LandedContentGone:
			m.add(coverLandedContentGone)
		case TargetBroken:
			if ev.Continued {
				m.add(coverTargetBrokenContinued)
			} else {
				m.add(coverTargetBroken)
			}
		case TargetRecovered:
			m.add(coverTargetRecovered)
		case AuthorNeeded:
			coverBit(&m, reportCoverage, ev.Reason)
		case JudgementNeeded:
			coverBit(&m, reportCoverage, ev.Reason)
		case Voided:
			coverBit(&m, voidCoverage, ev.Reason)
		case Yielded:
			if ev.Cause == YieldHold {
				m.add(coverYieldHold)
			} else {
				m.add(coverYieldAlight)
			}
			if ev.NotRestored {
				m.add(coverYieldNotRestored)
			}
		case SandboxUnusable:
			if c, ok := blockCoverage[ev.Cause]; ok {
				m.add(c[1])
			}
		}
	}
	return m
}

// coverBit adds to m the variant that variants gives k, if any.
func coverBit[K comparable](m *coverSet, variants map[K]int, k K) {
	if i, ok := variants[k]; ok {
		m.add(i)
	}
}

// runScenario explores q with every checker and logs its statistics; observe is passed to check.
func runScenario(t *testing.T, q namedScenario, observe func(step)) *exploration[world, step] {
	t.Helper()
	if q.params.MaxSegments == 0 {
		q.params = quickParams()
	}
	g, err := q.check(observe)
	t.Logf("%s: %v", q.name, g.stats)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestExploreIsReproducible checks that two searches of the same scenario reach the same configurations in the
// same order.
func TestExploreIsReproducible(t *testing.T) {
	scenarios := quickScenarios()
	q := scenarios[slices.IndexFunc(scenarios, func(q namedScenario) bool { return q.name == "basic" })]
	first, second := runScenario(t, q, nil).stats, runScenario(t, q, nil).stats
	if first.states != second.states || first.edges != second.edges || first.digest != second.digest {
		t.Fatalf("first search %v, second %v", first, second)
	}
}

// TestExploreQuick explores each scenario of the gate's tier exhaustively within its ceiling with every property
// checker and checks the explanation of every state a round returns, after checking that the canonical key covers
// every field of a configuration; when every scenario ran, it also checks that together they produce every input,
// result and event variant the core handles.
func TestExploreQuick(t *testing.T) {
	checkKeyCovers(t)
	scenarios := quickScenarios()
	var mu sync.Mutex
	var covered coverSet
	var done int
	t.Cleanup(func() {
		if done < len(scenarios) {
			return
		}
		for i, name := range coverageNames {
			if !covered.has(i) {
				t.Errorf("no scenario produces %s", name)
			}
		}
	})
	for _, q := range scenarios {
		t.Run(q.name, func(t *testing.T) {
			t.Parallel()
			var seen coverSet
			plain := q.scenario
			explained := explainRounds(&q.scenario)
			g := runScenario(t, q, func(s step) { seen.union(coverage(s)) })
			if err := explained(); err != nil {
				t.Fatal(explainViolation(plain, err))
			}
			if !slices.ContainsFunc(g.marks, func(m uint64) bool { return m&(1<<markAllLanded) != 0 }) {
				t.Fatal("no configuration has every unit landed")
			}
			mu.Lock()
			defer mu.Unlock()
			covered.union(seen)
			done++
		})
	}
}

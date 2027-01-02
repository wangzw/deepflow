//go:build traindeep

package core

import (
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// fullRung is a rung of the scheduled full tier, a scenario of one event group of design-train "算法保持的性质和验证",
// or of fullCombined. A rung without a limit is explored exhaustively within its ceiling with every checker and the
// explanation of every round; a rung with one is explored up to limit states with the state and transition checks
// alone. shard is the scheduled job that runs the rung.
type fullRung struct {
	group, name string
	shard       int
	limit       int
	scenario
}

func (r fullRung) path() string { return r.group + "/" + r.name }

// fullGroups are the event groups of design-train "算法保持的性质和验证" in its order; fullCombined holds the
// combinations of several groups that the design lists.
var fullGroups = []string{"G1", "G2", "G3", "G4", "G5", "G6", "G7", "G8", "G9", "G10", "G11", "G12", "G13"}

const fullCombined = "combined"

// fullMaxStates bounds the ceiling of an exhaustive rung.
const fullMaxStates = 800_000

// fullShards is the number of scheduled jobs that share the full tier, and fullSmallShard the one of them that also
// runs the tests that explore no rung. fullShardEnv names the variable, <n>/<fullShards>, that makes a run take only
// the rungs of shard n.
const (
	fullShards     = 4
	fullSmallShard = 4
	fullShardEnv   = "TRAIN_EXPLORE_SHARD"
)

// fullShard returns the shard that fullShardEnv selects, zero when it is not set. A value that is not <n>/<fullShards>
// with n from 1 to fullShards fails the test.
func fullShard(t *testing.T) int {
	t.Helper()
	v := os.Getenv(fullShardEnv)
	if v == "" {
		return 0
	}
	num, of, ok := strings.Cut(v, "/")
	n, errN := strconv.Atoi(num)
	m, errM := strconv.Atoi(of)
	if !ok || errN != nil || errM != nil || m != fullShards || n < 1 || n > m {
		t.Fatalf("%s=%q: want <n>/%d with n from 1 to %d", fullShardEnv, v, fullShards, fullShards)
	}
	return n
}

// skipOutsideSmallShard skips a test that explores no rung when fullShardEnv selects a shard other than fullSmallShard.
func skipOutsideSmallShard(t *testing.T) {
	t.Helper()
	if n := fullShard(t); n != 0 && n != fullSmallShard {
		t.Skipf("%s selects shard %d; this test runs in shard %d", fullShardEnv, n, fullSmallShard)
	}
}

// fullRungs are the rungs of the full tier, grouped by event group. Each ceiling is at most 1.2 times the states the
// rung reached when its bounds were chosen.
func fullRungs() []fullRung {
	one := []scenarioUnit{regularUnit("a")}
	two := []scenarioUnit{regularUnit("a"), regularUnit("b")}
	prio := []scenarioUnit{regularUnit("a"), priorityUnit("b")}
	twoPrio := []scenarioUnit{priorityUnit("a"), priorityUnit("b")}
	three := []scenarioUnit{regularUnit("a"), regularUnit("b"), regularUnit("c")}
	urgent := []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh)}
	twoUrgent := []scenarioUnit{urgentUnit("a", PriorityRegular), urgentUnit("b", PriorityRegular)}
	onA := func(step DependencyStep) Dependency { return Dependency{Unit: "a", Step: step} }
	boarded := []scenarioUnit{regularUnit("a"), regularUnit("b", onA(DependencyBoarded))}
	landed := []scenarioUnit{regularUnit("a"), regularUnit("b", onA(DependencyLanded))}
	chain := []scenarioUnit{
		regularUnit("a"), regularUnit("b", onA(DependencyLanded)), regularUnit("c", Dependency{Unit: "b", Step: DependencyLanded}),
	}
	credentials := quickParamsWith(func(p *TrainParams) { p.BuildCredentials = []string{"token"} })
	twoFailures := quickParamsWith(func(p *TrainParams) { p.MaxStepFailures = 2 })
	noRetries := quickParamsWith(func(p *TrainParams) { p.MaxCheckRetries = 0 })
	threeSegments := quickParamsWith(func(p *TrainParams) { p.MaxSegments = 3 })
	usages := []scenarioUnit{regularUnit("a"), {unit: "b", priority: PriorityRegular, usage: 3}}
	capacity := &platformCapacity{total: 2, usage: 1}
	return []fullRung{
		{"G1", "two-failures-all-answers", 2, 0, scenario{units: one, budget: budget{budgetCheckFailure: 2}, allAnswers: true, ceiling: 2737}},
		{"G1", "two-failures-all-answers-two-units", 4, 500_000, scenario{units: two, budget: budget{budgetCheckFailure: 2}, allAnswers: true}},
		{"G1", "failure-infrastructure", 1, 0, scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetInfrastructure: 1}, ceiling: 382_994}},
		{"G1", "failure-all-answers", 2, 0, scenario{units: two, budget: budget{budgetCheckFailure: 1}, allAnswers: true, ceiling: 15_864}},
		{"G1", "failure-behind", 1, 0, scenario{
			units: three, budget: budget{budgetCheckFailure: 1, budgetInfrastructure: 1}, failBehind: true, ceiling: 18_787,
		}},
		{"G1", "failure-poll", 1, 0, scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetPending: 1}, pollStep: true, ceiling: 16_060}},
		{"G1", "infrastructure-twice", 4, 0, scenario{units: two, budget: budget{budgetInfrastructure: 2}, ceiling: 199_286}},
		{"G1", "infrastructure-retries-exhausted", 4, 0, scenario{
			units: two, budget: budget{budgetInfrastructure: 1}, allAnswers: true, params: noRetries, ceiling: 16_507,
		}},
		{"G1", "conflict-failure-all-answers", 1, 0, scenario{
			units: one, budget: budget{budgetConflict: 1, budgetCheckFailure: 1}, allAnswers: true, ceiling: 1170,
		}},

		{"G2", "losses-landing-refused", 2, 0, scenario{units: two, budget: budget{
			budgetRemoteFailure: 1, budgetLocalLoss: 1, budgetNeverStarted: 1, budgetLandingRefused: 1,
		}, ceiling: 44_484}},
		{"G2", "local-losses-landing-refused", 3, 0, scenario{units: two, budget: budget{
			budgetLocalLoss: 2, budgetLandingRefused: 1,
		}, params: twoFailures, ceiling: 103_828}},
		{"G2", "waived-landing-refused", 4, 0, scenario{units: two, budget: budget{
			budgetCheckFailure: 1, budgetLandingRefused: 1,
		}, waives: true, ceiling: 225_712}},

		{"G3", "three-hold-pause", 4, 0, scenario{units: three, budget: budget{budgetHold: 1, budgetPause: 1}, ceiling: 31_348}},
		{"G3", "hold-twice-pause", 2, 0, scenario{units: two, budget: budget{budgetHold: 2, budgetPause: 1}, ceiling: 7192}},
		{"G3", "three-hold-twice", 2, 0, scenario{units: three, budget: budget{budgetHold: 2}, ceiling: 24_788}},

		{"G4", "yield-pause", 3, 0, scenario{units: prio, budget: budget{budgetHold: 1, budgetPause: 1}, ceiling: 10_502}},
		{"G4", "yield-update", 1, 0, scenario{units: prio, budget: budget{budgetHold: 1, budgetUpdate: 1}, ceiling: 11_618}},
		{"G4", "yield-breakage", 4, 0, scenario{units: prio, budget: budget{budgetHold: 1, budgetBreakage: 1}, ceiling: 11_000}},
		{"G4", "yield-capacity", 2, 0, scenario{
			units: prio, budget: budget{budgetHold: 1}, capacity: &platformCapacity{total: 1, usage: 1}, ceiling: 2101,
		}},
		{"G4", "yield-external-push", 1, 0, scenario{units: prio, budget: budget{budgetHold: 1, budgetExternalPush: 1}, ceiling: 37_274}},
		{"G4", "yield-unknown-landing", 1, 0, scenario{units: prio, budget: budget{budgetHold: 1, budgetUnknownLanding: 1}, ceiling: 4622}},
		{"G4", "priority-yields-priority", 2, 0, scenario{units: twoPrio, budget: budget{budgetHold: 1, budgetCheckFailure: 1}, ceiling: 168_374}},
		{"G4", "yield-three-segments", 3, 0, scenario{
			units: []scenarioUnit{regularUnit("a"), regularUnit("b"), priorityUnit("c")}, budget: budget{budgetHold: 1},
			params: threeSegments, ceiling: 140_594,
		}},

		{"G5", "alight-resubmit-twice", 2, 0, scenario{units: two, budget: budget{budgetAlight: 2, budgetResubmit: 2}, ceiling: 66_513}},
		{"G5", "alight-resubmit-failure", 2, 0, scenario{units: two, budget: budget{
			budgetAlight: 1, budgetResubmit: 1, budgetCheckFailure: 1,
		}, ceiling: 226_048}},
		{"G5", "dependency-alights-boarded", 2, 0, scenario{units: boarded, budget: budget{budgetAlight: 2, budgetResubmit: 2, budgetUpdate: 1}, ceiling: 388_251}},
		{"G5", "dependency-alights-landed", 1, 0, scenario{units: landed, budget: budget{budgetAlight: 2, budgetResubmit: 2, budgetUpdate: 1}, ceiling: 76_280}},

		{"G6", "landed-hold", 4, 0, scenario{units: landed, budget: budget{budgetHold: 2}, ceiling: 751}},
		{"G6", "landed-pause", 3, 0, scenario{units: landed, budget: budget{budgetPause: 1, budgetHold: 1}, ceiling: 1158}},
		{"G6", "landed-alight", 2, 0, scenario{units: landed, budget: budget{budgetAlight: 1, budgetResubmit: 1, budgetHold: 1}, ceiling: 3661}},
		{"G6", "landed-update", 2, 0, scenario{units: landed, budget: budget{budgetUpdate: 2, budgetHold: 1}, ceiling: 13_346}},
		{"G6", "landed-breakage", 1, 0, scenario{units: landed, budget: budget{budgetBreakage: 1, budgetHold: 1}, ceiling: 1153}},
		{"G6", "landed-external", 2, 0, scenario{units: landed, budget: budget{
			budgetExternalPush: 1, budgetTipPush: 1, budgetHold: 1,
		}, ceiling: 9534}},
		{"G6", "chain-failure", 1, 0, scenario{units: chain, budget: budget{budgetCheckFailure: 1}, ceiling: 4028}},
		{"G6", "chain-hold", 3, 0, scenario{units: chain, budget: budget{budgetHold: 1}, ceiling: 2296}},
		{"G6", "chain-as-landed-rollback", 2, 0, scenario{units: chain, budget: budget{
			budgetNoChange: 1, budgetRollback: 1,
		}, landAsLanded: true, ceiling: 68_304}},

		{"G7", "as-landed-base", 4, 0, scenario{units: boarded, budget: budget{
			budgetNoChange: 1, budgetCheckFailure: 1,
		}, landAsLanded: true, ceiling: 51_391}},
		{"G7", "as-landed-held-base", 4, 0, scenario{units: boarded, budget: budget{
			budgetNoChange: 1, budgetHold: 1,
		}, landAsLanded: true, ceiling: 5913}},
		{"G7", "as-landed-held-base-priority", 3, 0, scenario{
			units:  []scenarioUnit{regularUnit("a"), priorityUnit("b", onA(DependencyBoarded))},
			budget: budget{budgetNoChange: 1, budgetHold: 1}, landAsLanded: true, ceiling: 5913,
		}},
		{"G7", "as-landed-held-base-alight", 3, 0, scenario{units: boarded, budget: budget{
			budgetNoChange: 1, budgetHold: 1, budgetAlight: 1, budgetResubmit: 1,
		}, landAsLanded: true, ceiling: 213_838}},
		{"G7", "as-landed-held-base-breakage", 2, 0, scenario{units: boarded, budget: budget{
			budgetNoChange: 1, budgetHold: 1, budgetBreakage: 1,
		}, landAsLanded: true, ceiling: 18_890}},
		{"G7", "as-landed-held-base-sandbox", 4, 0, scenario{units: boarded, budget: budget{
			budgetNoChange: 1, budgetHold: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, landAsLanded: true, params: credentials, ceiling: 36_157}},
		{"G7", "as-landed-external-rollback", 1, 0, scenario{units: one, budget: budget{
			budgetExternalPush: 1, budgetRollback: 1, budgetNoChange: 1,
		}, landAsLanded: true, ceiling: 5530}},
		{"G7", "as-landed-external-deleted", 1, 0, scenario{units: one, budget: budget{
			budgetExternalPush: 1, budgetTargetDeleted: 1, budgetNoChange: 1,
		}, landAsLanded: true, ceiling: 46_264}},

		{"G8", "external-push-hold", 1, 0, scenario{units: two, budget: budget{budgetExternalPush: 1, budgetHold: 1}, ceiling: 12_968}},
		{"G8", "external-push-pause", 1, 0, scenario{units: two, budget: budget{budgetExternalPush: 1, budgetPause: 1}, ceiling: 8967}},
		{"G8", "external-push-sandbox", 1, 0, scenario{units: two, budget: budget{
			budgetExternalPush: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 19_273}},
		{"G8", "rollback-hold", 3, 0, scenario{units: two, budget: budget{budgetRollback: 1, budgetHold: 1}, ceiling: 3271}},
		{"G8", "rollback-pause", 1, 0, scenario{units: two, budget: budget{budgetRollback: 1, budgetPause: 1}, ceiling: 2304}},
		{"G8", "rollback-yield", 3, 0, scenario{units: prio, budget: budget{budgetRollback: 1, budgetHold: 1}, ceiling: 8239}},
		{"G8", "rollback-sandbox", 2, 0, scenario{units: two, budget: budget{
			budgetRollback: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 4730}},
		{"G8", "rollback-alight", 4, 0, scenario{units: two, budget: budget{budgetRollback: 1, budgetAlight: 1, budgetResubmit: 1}, ceiling: 13_411}},
		{"G8", "rollback-breakage", 1, 0, scenario{units: two, budget: budget{budgetRollback: 1, budgetBreakage: 1}, ceiling: 2606}},
		{"G8", "rollback-update", 4, 0, scenario{units: boarded, budget: budget{budgetRollback: 1, budgetUpdate: 1}, ceiling: 3228}},
		{"G8", "branch-deleted-hold", 4, 0, scenario{units: two, budget: budget{budgetBranchDeleted: 1, budgetHold: 1}, ceiling: 13_881}},
		{"G8", "branch-deleted-pause", 2, 0, scenario{units: two, budget: budget{budgetBranchDeleted: 1, budgetPause: 1}, ceiling: 9482}},
		{"G8", "branch-deleted-yield", 3, 0, scenario{units: prio, budget: budget{budgetBranchDeleted: 1, budgetHold: 1}, ceiling: 40_767}},
		{"G8", "branch-deleted-sandbox", 3, 0, scenario{units: two, budget: budget{
			budgetBranchDeleted: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 20_316}},
		{"G8", "target-deleted-hold", 4, 0, scenario{units: two, budget: budget{budgetTargetDeleted: 1, budgetHold: 1}, ceiling: 250_124}},
		{"G8", "target-deleted-pause", 1, 0, scenario{units: two, budget: budget{budgetTargetDeleted: 1, budgetPause: 1}, ceiling: 183_054}},
		{"G8", "target-deleted-yield", 2, 500_000, scenario{units: prio, budget: budget{budgetTargetDeleted: 1, budgetHold: 1}}},
		{"G8", "target-deleted-sandbox", 3, 0, scenario{units: two, budget: budget{
			budgetTargetDeleted: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 498_092}},
		{"G8", "request-closed-hold", 3, 0, scenario{units: two, budget: budget{budgetInfrastructure: 1, budgetHold: 1}, ceiling: 34_600}},
		{"G8", "request-closed-pause", 3, 0, scenario{units: two, budget: budget{budgetInfrastructure: 1, budgetPause: 1}, ceiling: 24_648}},
		{"G8", "request-closed-yield", 1, 0, scenario{units: prio, budget: budget{budgetInfrastructure: 1, budgetHold: 1}, ceiling: 124_779}},
		{"G8", "request-closed-sandbox", 4, 0, scenario{units: two, budget: budget{
			budgetInfrastructure: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 49_917}},
		{"G8", "voided-tip-hold", 3, 0, scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetTipPush: 1, budgetHold: 1}, ceiling: 223_884}},
		{"G8", "voided-tip-pause", 4, 0, scenario{units: two, budget: budget{budgetCheckFailure: 1, budgetTipPush: 1, budgetPause: 1}, ceiling: 159_614}},
		{"G8", "voided-tip-breakage", 2, 0, scenario{units: two, budget: budget{
			budgetCheckFailure: 1, budgetTipPush: 1, budgetBreakage: 1,
		}, ceiling: 213_489}},
		{"G8", "voided-tip-sandbox", 1, 0, scenario{units: two, budget: budget{
			budgetCheckFailure: 1, budgetTipPush: 1, budgetMountRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials, ceiling: 327_016}},

		{"G9", "fetch-regular", 3, 0, scenario{units: two, budget: budget{budgetExternalPush: 1, budgetTipPush: 1}, ceiling: 12_073}},
		{"G9", "fetch-urgent", 1, 0, scenario{units: urgent, budget: budget{budgetBreakage: 1, budgetExternalPush: 1}, ceiling: 47_564}},

		{"G10", "updates-landed", 3, 0, scenario{units: landed, budget: budget{budgetUpdate: 3}, urgentUpdates: true, ceiling: 12_021}},
		{"G10", "updates-boarded", 2, 0, scenario{units: boarded, budget: budget{budgetUpdate: 3}, urgentUpdates: true, ceiling: 16_920}},
		{"G10", "updates-failure", 1, 0, scenario{
			units: boarded, budget: budget{budgetUpdate: 2, budgetCheckFailure: 1}, urgentUpdates: true, ceiling: 159_475,
		}},
		{"G10", "updates-hold", 1, 0, scenario{units: boarded, budget: budget{budgetUpdate: 2, budgetHold: 1}, urgentUpdates: true, ceiling: 29_126}},

		{"G11", "breakage-three", 1, 0, scenario{units: three, budget: budget{budgetBreakage: 1}, ceiling: 6585}},
		{"G11", "two-urgent-answer", 4, 0, scenario{
			units: twoUrgent, budget: budget{budgetBreakage: 1, budgetCheckFailure: 1}, ceiling: 99_417,
		}},
		{"G11", "two-urgent-hold", 3, 0, scenario{units: twoUrgent, budget: budget{budgetBreakage: 1, budgetHold: 1}, ceiling: 17_198}},
		{"G11", "urgent-depends-regular", 1, 0, scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh, onA(DependencyLanded))},
			budget: budget{budgetBreakage: 1, budgetUpdate: 1, budgetAlight: 1, budgetResubmit: 1}, urgentUpdates: true, ceiling: 100_270,
		}},
		{"G11", "urgent-as-landed", 4, 0, scenario{
			units:  []scenarioUnit{regularUnit("a"), urgentUnit("b", PriorityHigh, onA(DependencyBoarded))},
			budget: budget{budgetBreakage: 1, budgetNoChange: 1}, landAsLanded: true, ceiling: 11_240,
		}},
		{"G11", "urgent-basic-check", 3, 0, scenario{units: urgent, budget: budget{budgetBreakage: 1, budgetBasicCheckFailure: 1}, ceiling: 88_789}},

		{"G12", "sandbox-hold", 2, 0, scenario{units: two, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetHold: 1,
		}, params: credentials, ceiling: 7166}},
		{"G12", "sandbox-pause", 3, 0, scenario{units: two, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetPause: 1,
		}, params: credentials, ceiling: 5076}},
		{"G12", "sandbox-step-loss", 4, 0, scenario{units: two, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetLocalLoss: 1, budgetRemoteFailure: 1,
		}, params: credentials, ceiling: 11_052}},
		{"G12", "sandbox-alight", 2, 0, scenario{units: two, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetAlight: 1, budgetResubmit: 1,
		}, params: credentials, ceiling: 34_596}},
		{"G12", "sandbox-update", 3, 0, scenario{units: boarded, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetUpdate: 1,
		}, params: credentials, ceiling: 6852}},
		{"G12", "sandbox-breakage", 1, 0, scenario{units: two, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetBreakage: 1,
		}, params: credentials, ceiling: 9280}},
		{"G12", "sandbox-unknown-landing", 4, 0, scenario{units: two, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetUnknownLanding: 1,
		}, params: credentials, ceiling: 2652}},
		{"G12", "sandbox-yield", 4, 0, scenario{units: prio, budget: budget{
			budgetMountRefused: 1, budgetCredentialsMissing: 1, budgetHold: 1,
		}, params: credentials, ceiling: 23_553}},

		{"G13", "usages-breakage", 2, 0, scenario{units: usages, capacity: capacity, budget: budget{budgetBreakage: 1}, ceiling: 838}},
		{"G13", "usages-hold", 4, 0, scenario{units: usages, capacity: capacity, budget: budget{budgetHold: 1}, ceiling: 1154}},
		{"G13", "usages-pause", 3, 0, scenario{units: usages, capacity: capacity, budget: budget{budgetPause: 1}, ceiling: 810}},
		{"G13", "usages-failure", 4, 0, scenario{units: usages, capacity: capacity, budget: budget{budgetCheckFailure: 1}, ceiling: 7431}},
		{"G13", "usages-three", 4, 0, scenario{
			units: []scenarioUnit{
				regularUnit("a"), {unit: "b", priority: PriorityRegular, usage: 2}, {unit: "c", priority: PriorityRegular, usage: 3},
			},
			capacity: capacity, params: threeSegments, ceiling: 2864,
		}},

		{fullCombined, "urgent-failure-loss-hold-pause-alight-breakage-credentials", 3, 500_000, scenario{units: urgent, budget: budget{
			budgetCheckFailure: 1, budgetLocalLoss: 1, budgetHold: 1, budgetPause: 1, budgetAlight: 1, budgetBreakage: 1,
			budgetCredentialsMissing: 1,
		}, params: credentials}},
		{fullCombined, "priority-failure-holds-pause-alight-unknown-refused-credentials", 3, 500_000, scenario{units: twoPrio, budget: budget{
			budgetCheckFailure: 1, budgetHold: 2, budgetPause: 1, budgetAlight: 1, budgetUnknownLanding: 1,
			budgetLandingRefused: 1, budgetCredentialsMissing: 1,
		}, params: credentials}},
		{fullCombined, "urgent-infrastructure-hold-external-unknown-breakage-refused", 2, 500_000, scenario{units: urgent, budget: budget{
			budgetInfrastructure: 1, budgetHold: 1, budgetExternalPush: 1, budgetUnknownLanding: 1, budgetBreakage: 1,
			budgetLandingRefused: 1,
		}}},
		{fullCombined, "three-urgent-infrastructure-external-unknown-breakage-refused", 4, 500_000, scenario{
			units: []scenarioUnit{regularUnit("a"), regularUnit("b", onA(DependencyLanded)), urgentUnit("c", PriorityHigh)},
			budget: budget{
				budgetInfrastructure: 1, budgetExternalPush: 1, budgetUnknownLanding: 1, budgetBreakage: 1, budgetLandingRefused: 1,
			},
		}},
		{fullCombined, "chain-failure-loss-hold-alight-breakage-credentials", 1, 500_000, scenario{units: chain, budget: budget{
			budgetCheckFailure: 1, budgetLocalLoss: 1, budgetHold: 1, budgetAlight: 1, budgetResubmit: 1, budgetBreakage: 1,
			budgetCredentialsMissing: 1,
		}, params: credentials}},
	}
}

// fullVoidReasons, fullReportReasons and fullAnswerKinds are every void reason, report reason and answer kind of the
// core.
var (
	fullVoidReasons = []VoidReason{
		VoidCascaded, VoidDisplacedByUrgent, VoidYieldedToPriority, VoidExternalChange, VoidBranchChanged,
		VoidWaivedLandingRefused, VoidDependencyUnmet, VoidRebuildAsUrgent, VoidAnswer, VoidDeadline,
		VoidCheckRequestClosed, VoidTargetMissing, VoidAlight,
	}
	fullReportReasons = []ReportReason{
		ReasonReplayConflict, ReasonBasicCheckFailed, ReasonCheckFailedInChange, ReasonCheckFailedUnclear,
		ReasonCheckNotRetryable, ReasonRetriesExhausted, ReasonLandingRefused, ReasonContentOnBase,
		ReasonStepsKeepFailing, ReasonCheckRequestClosed, ReasonTargetMissing,
	}
	fullAnswerKinds = []AnswerKind{
		AnswerFix, AnswerRetry, AnswerWaive, AnswerWaitForAhead, AnswerRebuild, AnswerLandAsLanded,
	}
)

// reports shows a report issued for reason.
func reports(reason ReportReason) envVariant {
	return envVariant{"report " + string(reason), func(_ *scenario, _ *world, t *transition[world, step]) bool {
		return slices.ContainsFunc(t.label.events, func(ev Event) bool {
			switch ev := ev.(type) {
			case AuthorNeeded:
				return ev.Reason == reason
			case JudgementNeeded:
				return ev.Reason == reason
			}
			return false
		})
	}}
}

// answered shows an answer of kind that the core accepts.
func answered(kind AnswerKind) envVariant {
	return envVariant{"answer " + string(kind), func(_ *scenario, _ *world, t *transition[world, step]) bool {
		_, a, ok := answerOf(t.label.input)
		return ok && a.Kind == kind && t.label.reply != nil && t.label.reply.Err == nil
	}}
}

// updated shows an accepted update that changes what differs compares of a boarding entry.
func updated(name string, differs func(was, now *BoardingEntry) bool) envVariant {
	return envVariant{"update of the " + name, func(_ *scenario, from *world, t *transition[world, step]) bool {
		up, ok := t.label.input.(Update)
		if !ok || t.label.reply == nil || t.label.reply.Err != nil {
			return false
		}
		was, now := from.State.latestEntry(up.Unit), t.to.State.latestEntry(up.Unit)
		return was != nil && now != nil && differs(was, now)
	}}
}

// fullCoverage are the variants the coverage check of TestExploreFull looks for: every void reason, report reason,
// answer kind and kind of update, and every variant of the environment that a scenario enables.
func fullCoverage() []envVariant {
	var vs []envVariant
	for _, r := range fullVoidReasons {
		vs = append(vs, voids(r))
	}
	for _, r := range fullReportReasons {
		vs = append(vs, reports(r))
	}
	for _, k := range fullAnswerKinds {
		vs = append(vs, answered(k))
	}
	return append(vs,
		updated("priority", func(was, now *BoardingEntry) bool { return was.Priority != now.Priority }),
		updated("dependencies", func(was, now *BoardingEntry) bool { return !slices.Equal(was.Dependencies, now.Dependencies) }),
		urgentFlagUpdated(true), urgentFlagUpdated(false),
		landsAsLanded("end as landed on a landed base", true), landsAsLanded("end as landed once the base lands", false),
		envVariant{"poll interval passed alone", pollDueAlone},
		envVariant{"usages differing by unit", usageChanges},
		envVariant{"a claim above the whole capacity starting", func(sc *scenario, from *world, t *transition[world, step]) bool {
			return sc.capacity != nil && startsAboveCapacity(sc, from, t)
		}},
		envVariant{"a check failing behind a segment it failed on", failsBehindSame},
	)
}

// fullCovers gives each variant of fullCoverage, by name, to the exhaustive rung, by path, whose exploration must
// produce it.
var fullCovers = map[string]string{
	"Voided answer":                 "G1/conflict-failure-all-answers",
	"Voided deadline":               "G1/conflict-failure-all-answers",
	"answer fix":                    "G1/conflict-failure-all-answers",
	"answer rebuild":                "G1/conflict-failure-all-answers",
	"answer retry":                  "G1/conflict-failure-all-answers",
	"answer wait_for_ahead":         "G1/conflict-failure-all-answers",
	"answer waive":                  "G1/conflict-failure-all-answers",
	"report check_failed_in_change": "G1/conflict-failure-all-answers",
	"report check_failed_unclear":   "G1/conflict-failure-all-answers",
	"report replay_conflict":        "G1/conflict-failure-all-answers",
	"a check failing behind a segment it failed on": "G1/failure-behind",
	"poll interval passed alone":                    "G1/failure-poll",
	"Voided check_request_closed":                   "G1/infrastructure-retries-exhausted",
	"report check_not_retryable":                    "G1/infrastructure-retries-exhausted",
	"report check_request_closed":                   "G1/infrastructure-retries-exhausted",
	"report retries_exhausted":                      "G1/infrastructure-retries-exhausted",
	"Voided dependency_unmet":                       "G10/updates-landed",
	"urgent flag cancelled":                         "G10/updates-landed",
	"urgent flag set":                               "G10/updates-landed",
	"Voided displaced_by_urgent":                    "G11/two-urgent-hold",
	"Voided rebuild_as_urgent":                      "G11/urgent-as-landed",
	"report basic_check_failed":                     "G11/urgent-basic-check",
	"a claim above the whole capacity starting":     "G13/usages-pause",
	"usages differing by unit":                      "G13/usages-pause",
	"report steps_keep_failing":                     "G2/local-losses-landing-refused",
	"report landing_refused":                        "G2/losses-landing-refused",
	"Voided waived_landing_refused":                 "G2/waived-landing-refused",
	"Voided cascaded":                               "G4/yield-capacity",
	"Voided yielded_to_priority":                    "G4/yield-capacity",
	"Voided alight":                                 "G6/landed-alight",
	"answer land_as_landed":                         "G7/as-landed-held-base",
	"end as landed on a landed base":                "G7/as-landed-held-base",
	"end as landed once the base lands":             "G7/as-landed-held-base",
	"report content_on_base":                        "G7/as-landed-held-base",
	"Voided branch_changed":                         "G8/branch-deleted-pause",
	"Voided external_change":                        "G8/rollback-pause",
	"update of the dependencies":                    "G8/rollback-update",
	"update of the priority":                        "G8/rollback-update",
	"Voided target_missing":                         "G8/target-deleted-pause",
	"report target_missing":                         "G8/target-deleted-pause",
}

// fullWallEnv names the environment variable that, set to a duration, runs each rung with a limit without it, until
// that much wall time has passed or fullWallStates states are reached: the one local run of each combination that
// design-train reports.
const fullWallEnv = "TRAIN_EXPLORE_WALL"

// fullWallStates bounds the memory of a run under fullWallEnv.
const fullWallStates = 40_000_000

// fullWall returns the duration fullWallEnv gives, zero when it is not set.
func fullWall(t *testing.T) time.Duration {
	v := os.Getenv(fullWallEnv)
	if v == "" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		t.Fatalf("%s=%q: want a positive duration", fullWallEnv, v)
	}
	return d
}

// stopAfter makes explore stop, as at its limit, at the first configuration it would add once d has passed: explore
// reads sys.limit at each configuration it adds, and the invariant, which it calls on each, lowers the limit to the
// count reached.
func stopAfter(sys *system[world, step], d time.Duration) {
	deadline := time.Now().Add(d)
	check, reached := sys.invariant, 0
	sys.invariant = func(w world) error {
		reached++
		if reached%4096 == 0 && time.Now().After(deadline) {
			sys.limit = reached
		}
		return check(w)
	}
}

// exploreExhaustive explores rung r with every checker and checks the explanation of every state a round returns; it
// logs the variants of covers that the transitions explored produce, and fails when one that fullCovers gives to r
// is not among them.
func exploreExhaustive(t *testing.T, r fullRung, covers []envVariant) {
	t.Helper()
	sc := r.scenario
	if sc.params.MaxSegments == 0 {
		sc.params = quickParams()
	}
	plain := sc
	explained := explainRounds(&sc)
	seen := make([]bool, len(covers))
	g, err := sc.checkObserved(func(from *world, tr *transition[world, step]) {
		for i, v := range covers {
			seen[i] = seen[i] || v.produced(&sc, from, tr)
		}
	})
	t.Logf("%s: %v", r.path(), g.stats)
	if err != nil {
		t.Fatal(err)
	}
	if err := explained(); err != nil {
		t.Fatal(explainViolation(plain, err))
	}
	var produced []string
	for i, v := range covers {
		switch {
		case seen[i]:
			produced = append(produced, v.name)
		case fullCovers[v.name] == r.path():
			t.Errorf("no transition shows %s", v.name)
		}
	}
	t.Logf("%s produces: %s", r.path(), strings.Join(produced, "; "))
}

// exploreLimited explores rung r up to its limit with the state and transition checks; with wall positive, without
// the limit until wall has passed or fullWallStates states are reached, with the reachability checks if the search
// ends before that.
func exploreLimited(t *testing.T, r fullRung, wall time.Duration) {
	t.Helper()
	sc := r.scenario
	if sc.params.MaxSegments == 0 {
		sc.params = quickParams()
	}
	sys := sc.system()
	sys.invariant, sys.step, sys.loop, sys.marks = sc.invariant, sc.stepProperty, property12Loop, sc.marks
	sys.limit, sys.ceiling = r.limit, r.limit
	if wall > 0 {
		sys.limit, sys.ceiling = fullWallStates, fullWallStates
		stopAfter(sys, wall)
	}
	g, err := explore(sys)
	t.Logf("%s: %v", r.path(), g.stats)
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case !g.stats.truncated && wall > 0:
		if err := sc.reachability(g); err != nil {
			t.Fatal(err)
		}
		t.Logf("exhaustive at %d states", g.stats.states)
	case !g.stats.truncated:
		t.Fatalf("exhaustive at %d states, below the limit of %d: make it an exhaustive rung", g.stats.states, r.limit)
	case wall > 0 && g.stats.states < fullWallStates:
		t.Logf("stopped at the wall-time bound of %v with %d states", wall, g.stats.states)
	default:
		t.Logf("stopped at the limit of %d states", sys.limit)
	}
}

// TestExploreFull explores the rungs of the full tier, one subtest per rung under one per group.
func TestExploreFull(t *testing.T) {
	wall := fullWall(t)
	shard := fullShard(t)
	rungs := fullRungs()
	covers := fullCoverage()
	for _, group := range append(slices.Clone(fullGroups), fullCombined) {
		t.Run(group, func(t *testing.T) {
			t.Parallel()
			for _, r := range rungs {
				if r.group != group || shard != 0 && r.shard != shard {
					continue
				}
				t.Run(r.name, func(t *testing.T) {
					t.Parallel()
					if r.limit > 0 {
						exploreLimited(t, r, wall)
						return
					}
					exploreExhaustive(t, r, covers)
				})
			}
		})
	}
}

// TestExploreLimitedWallReachability checks that a rung with a limit, exhausted within the wall-time bound, passes
// the reachability checks.
func TestExploreLimitedWallReachability(t *testing.T) {
	skipOutsideSmallShard(t)
	exploreLimited(t, fullRung{fullCombined, "prio-hold-capacity", 1, 500_000, scenario{
		units:  []scenarioUnit{regularUnit("a"), priorityUnit("b")},
		budget: budget{budgetHold: 1}, capacity: &platformCapacity{total: 1, usage: 1},
	}}, time.Hour)
}

// TestFullTierTable checks the table of the full tier without exploring it: every event group has an exhaustive
// rung or a truncated one, which the design states as truncated; every rung belongs to a group, has a shard and a
// path of its own; an exhaustive rung has a ceiling of at most fullMaxStates, a truncated one a limit and no
// ceiling; every shard from 1 to fullShards has a rung; and fullCovers gives every variant of fullCoverage, and
// nothing else, to an exhaustive rung.
func TestFullTierTable(t *testing.T) {
	skipOutsideSmallShard(t)
	rungs := fullRungs()
	exhaustive := map[string]bool{}
	perShard := make([]int, fullShards+1)
	for _, r := range rungs {
		if r.shard >= 1 && r.shard <= fullShards {
			perShard[r.shard]++
		}
		switch _, dup := exhaustive[r.path()]; {
		case dup:
			t.Errorf("%s: two rungs", r.path())
		case !slices.Contains(fullGroups, r.group) && r.group != fullCombined:
			t.Errorf("%s: no such group", r.path())
		case r.shard < 1 || r.shard > fullShards:
			t.Errorf("%s: shard %d, want 1 to %d", r.path(), r.shard, fullShards)
		case r.limit == 0 && (r.ceiling < 1 || r.ceiling > fullMaxStates):
			t.Errorf("%s: exhaustive with a ceiling of %d, want 1 to %d", r.path(), r.ceiling, fullMaxStates)
		case r.limit != 0 && (r.limit < 0 || r.ceiling != 0):
			t.Errorf("%s: a limit of %d with a ceiling of %d, want a positive limit and no ceiling", r.path(), r.limit, r.ceiling)
		}
		exhaustive[r.path()] = r.limit == 0
	}
	for _, group := range fullGroups {
		if !slices.ContainsFunc(rungs, func(r fullRung) bool { return r.group == group }) {
			t.Errorf("group %s has no rung", group)
		}
	}
	for shard := 1; shard <= fullShards; shard++ {
		if perShard[shard] == 0 {
			t.Errorf("shard %d has no rung", shard)
		}
	}
	covers := fullCoverage()
	for _, v := range covers {
		if p := fullCovers[v.name]; !exhaustive[p] {
			t.Errorf("%s: given to %q, not an exhaustive rung", v.name, p)
		}
	}
	for name := range fullCovers {
		if !slices.ContainsFunc(covers, func(v envVariant) bool { return v.name == name }) {
			t.Errorf("fullCovers gives %q, not a variant of fullCoverage", name)
		}
	}
}

// landAsLandedEarly ends, in every round, each boarding entry that waits for its end-as-landed base as landed,
// whether or not the base is on the target branch.
func landAsLandedEarly(s State, now time.Time) Decision {
	d := Round(s, now)
	x := &decider{state: d.State, now: now, events: d.Events, actions: d.Actions}
	ended := false
	for i := range x.state.Entries {
		if e := &x.state.Entries[i]; e.Status == EntryQueued && e.LandAsLandedBase != "" && !e.Held && !x.state.Paused {
			x.endAsLanded(e)
			ended = true
		}
	}
	if !ended {
		return d
	}
	return x.decision()
}

// voidWaivedEarly voids, in a round, a waived segment whose landing was already in flight, as the protection rules'
// refusal would, before that refusal is known.
func voidWaivedEarly(s State, now time.Time) Decision {
	d := Round(s, now)
	x := &decider{state: d.State, now: now, events: d.Events, actions: d.Actions}
	for i := range x.state.Segments {
		g := &x.state.Segments[i]
		if old := segmentByID(&s, g.ID); old == nil || old.Landing == "" || !onTrain(g.Status) || g.Waiver == nil {
			continue
		}
		g.Landing, g.LandingUnknown = "", false
		x.state.Branch.WaiveRefused = true
		x.voidFrom(g, VoidWaivedLandingRefused, NextRequeue)
		return x.decision()
	}
	return d
}

// TestExplorerFindsFullSeededFaults runs findSeededFaults on faults that the checker exceptions for the environment's
// variants must not hide.
func TestExplorerFindsFullSeededFaults(t *testing.T) {
	skipOutsideSmallShard(t)
	findSeededFaults(t, []seededFault{
		{"an end-as-landed entry ending while its base is not on the target branch", 2, scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			budget: budget{budgetNoChange: 1}, landAsLanded: true, round: landAsLandedEarly, ceiling: 1344,
		}},
		{"a waived segment voided before the protection rules' refusal is known", 8, scenario{
			units:  []scenarioUnit{regularUnit("a")},
			budget: budget{budgetCheckFailure: 1, budgetLandingRefused: 1}, waives: true, round: voidWaivedEarly, ceiling: 736,
		}},
	})
}

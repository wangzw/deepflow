package flow

import (
	"math"
	"slices"
	"strings"
	"time"
)

// DefaultObserveInterval is the interval at which external observes the
// platform when a project's policy sets no other.
const DefaultObserveInterval = time.Minute

// DefaultStepTimeout is the timeout of a script step the engine starts for a
// project that has no stored policy. It equals the default timeout of train's
// script steps (design-train "列车参数").
const DefaultStepTimeout = 30 * time.Minute

// Policy is the policy of one project (design-flow "上限和策略参数", the list
// after 策略参数每个项目一份). The train parameters are not part of it: train
// keeps them and flow only forwards them (TrainParams).
type Policy struct {
	// Loops are the limits of the loops.
	Loops LoopLimits
	// Sizes are the size limits.
	Sizes SizeLimits
	// Engineers is the number of engineer runs at the same time; at the limit
	// regular units do not start.
	Engineers int
	// ProjectSandboxIdle is how long the project sandbox stays idle before it
	// is suspended.
	ProjectSandboxIdle time.Duration
	// StepTimeout is the timeout of a script step the engine starts.
	StepTimeout time.Duration
	// Limits are the time limits reconcile applies.
	Limits ReconcileLimits
	// ObserveInterval is the interval at which external observes the platform.
	ObserveInterval time.Duration
	// FetchInterval is the interval at which the target branches are fetched.
	FetchInterval time.Duration
	// DispatchRetry is the interval at which dispatch is retried after it
	// stopped.
	DispatchRetry time.Duration
	// Retention is how long action records and control results are kept.
	Retention time.Duration
	// BuildCredentials are the names of the build credentials.
	BuildCredentials []string
	// Image is the sandbox image; empty means the service's default image.
	Image string
	// PackageCache is the location of the language package cache.
	PackageCache string
}

// DefaultPolicy returns the policy a project's first registration stores,
// the values of the table of defaults in design-flow "上限和策略参数".
func DefaultPolicy() Policy {
	const others = 3
	fixed := func(d time.Duration) LimitSpec { return LimitSpec{Fixed: d} }
	usual := LimitSpec{Multiple: 3, Floor: 30 * time.Minute}
	return Policy{
		Loops: LoopLimits{
			ReviewReturns: others, VerificationFailures: others, PlanRoundTrips: others,
			SegmentRebuilds: others, TrainJudgements: others, EngineerStuck: others,
			EngineerQuestions: 5, ScheduledResumes: 10, ArchitectQuestions: others,
			FollowUpReports: others, SubmissionCheckFailures: others, EmptyPlanResumes: 2,
			FaultRoundTrips: others, InvalidResults: others, ActionRetries: 5,
		},
		Sizes:              SizeLimits{WorkItemsPerUnit: 7, DependencyDepth: 3, ChangeSize: 3000},
		Engineers:          3,
		ProjectSandboxIdle: 10 * time.Minute,
		StepTimeout:        DefaultStepTimeout,
		Limits: ReconcileLimits{
			SilentFor:          fixed(30 * time.Minute),
			StopGrace:          fixed(5 * time.Minute),
			SegmentBuild:       usual,
			SegmentCheck:       usual,
			ActionBlocked:      fixed(time.Hour),
			Retrying:           fixed(time.Hour),
			Mismatch:           fixed(10 * time.Minute),
			PlatformUnreadable: fixed(30 * time.Minute),
		},
		ObserveInterval: DefaultObserveInterval,
		FetchInterval:   10 * time.Minute,
		DispatchRetry:   5 * time.Minute,
		Retention:       30 * 24 * time.Hour,
	}
}

// LoopLimits holds one limit per row of the loop table of design-flow
// "上限和策略参数", in the table's order.
type LoopLimits struct {
	// ReviewReturns: a unit returned by review or re-review and submitted
	// again.
	ReviewReturns int
	// VerificationFailures: a task failing verification and getting more
	// units.
	VerificationFailures int
	// PlanRoundTrips: a batch of plans, or the changes of one result, going
	// between the architect and validation or the dispatcher.
	PlanRoundTrips int
	// SegmentRebuilds: a unit rebuilding its merge segment for reasons of its
	// own.
	SegmentRebuilds int
	// TrainJudgements: the train reporting a unit for judgement again after
	// the architect answered.
	TrainJudgements int
	// EngineerStuck: an engineer unable to go on, resumed after the architect
	// handled it.
	EngineerStuck int
	// EngineerQuestions: a unit's engineer asking again after an answer.
	EngineerQuestions int
	// ScheduledResumes: consecutive scheduled resumes of a unit.
	ScheduledResumes int
	// ArchitectQuestions: an architect asking another architect again about
	// the same matter.
	ArchitectQuestions int
	// FollowUpReports: a requester writing one report after another that was
	// not accepted.
	FollowUpReports int
	// SubmissionCheckFailures: a submission failing its check and handed back
	// again.
	SubmissionCheckFailures int
	// EmptyPlanResumes: the architect resumed to write a unit's plan,
	// returning neither a plan nor unfinished units to wait for.
	EmptyPlanResumes int
	// FaultRoundTrips: one target branch fault going between the dispatcher
	// and the architect.
	FaultRoundTrips int
	// InvalidResults: consecutive runs of a session without a valid result.
	InvalidResults int
	// ActionRetries: retries of a failed action.
	ActionRetries int
}

// SizeLimits are the size limits of design-flow "上限和策略参数".
type SizeLimits struct {
	// WorkItemsPerUnit is the number of work items of a unit.
	WorkItemsPerUnit int
	// DependencyDepth is the number of levels of a dependency chain.
	DependencyDepth int
	// ChangeSize is the size of a change.
	ChangeSize int
}

// ReconcileLimits are the time limits reconcile applies, named as reconcile
// names them (design-reconcile "时限"). Only SegmentBuild and SegmentCheck may
// be a multiple of the usual duration.
type ReconcileLimits struct {
	// SilentFor is how long a run may have no output.
	SilentFor LimitSpec
	// StopGrace is how long a run may take to exit after it was asked to stop.
	StopGrace LimitSpec
	// SegmentBuild is how long a merge segment may build.
	SegmentBuild LimitSpec
	// SegmentCheck is how long a merge segment may be checked.
	SegmentCheck LimitSpec
	// ActionBlocked is how long an action may be blocked or left undone.
	ActionBlocked LimitSpec
	// Retrying is how long an action may retry without counting the retries.
	Retrying LimitSpec
	// Mismatch is how long a unit and its boarding entry may disagree.
	Mismatch LimitSpec
	// PlatformUnreadable is how long the platform may stay unreadable.
	PlatformUnreadable LimitSpec
}

// LimitSpec is one time limit in one of two forms (design-reconcile "时限").
// Fixed form: Fixed is positive, Multiple and Floor are zero. Multiple form:
// Multiple is positive and finite, Floor is positive, Fixed is zero; the limit
// is the longer of Multiple times the usual duration and Floor.
type LimitSpec struct {
	Fixed    time.Duration
	Multiple float64
	Floor    time.Duration
}

func (s LimitSpec) isFixed() bool { return s.Fixed > 0 && s.Multiple == 0 && s.Floor == 0 }

func (s LimitSpec) isMultiple() bool {
	return s.Multiple > 0 && !math.IsInf(s.Multiple, 0) && s.Floor > 0 && s.Fixed == 0
}

// Validate returns nil when s is in exactly one of the two forms, otherwise
// ErrInvalidRequest.
func (s LimitSpec) Validate() error {
	if s.isFixed() || s.isMultiple() {
		return nil
	}
	return invalid("limit %+v is neither a fixed duration nor a multiple with a floor", s)
}

// Validate returns nil when every count and duration of p is positive, every
// limit is in a form it allows, and the build credential names are non-empty
// and unique; otherwise ErrInvalidRequest naming each offending parameter by
// its key in the parameters object. Whether a credential name is usable is
// not checked here.
func (p Policy) Validate() error {
	var bad []string
	for _, f := range policyParams {
		switch v := f.field(&p).(type) {
		case *int:
			if *v <= 0 {
				bad = append(bad, f.path+" must be positive")
			}
		case *time.Duration:
			if *v <= 0 {
				bad = append(bad, f.path+" must be positive")
			}
		case *LimitSpec:
			switch {
			case v.isFixed(), v.isMultiple() && f.multiple:
			case v.isMultiple():
				bad = append(bad, f.path+" must be a fixed duration")
			default:
				bad = append(bad, f.path+" must be a fixed duration or a multiple with a floor")
			}
		case *[]string:
			for i, name := range *v {
				switch {
				case name == "":
					bad = append(bad, f.path+" has an empty name")
				case slices.Contains((*v)[:i], name):
					bad = append(bad, f.path+" names "+name+" more than once")
				}
			}
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return invalid("policy: %s", strings.Join(bad, "; "))
}

// TrainParams are a project's train parameters (design-train "列车参数"), with
// the fields of train.Params. flow forwards them with the set-policy control
// and does not store them; train validates them.
type TrainParams struct {
	// BasicCheckCommand is the basic check's command; empty runs no check.
	BasicCheckCommand string
	// BuildCredentials are the names of the credentials the basic check uses.
	BuildCredentials []string
	// MaxSegments is the number of merge segments a target branch's train
	// holds at most.
	MaxSegments int
	// CheckPollInterval is the interval at which check conclusions are read.
	CheckPollInterval time.Duration
	// MaxCheckRetries is the number of retries of a segment's checks.
	MaxCheckRetries int
	// MaxLocalFailures is the number of consecutive failures of a local
	// script step.
	MaxLocalFailures int
	// StepTimeout is the timeout of a script step.
	StepTimeout time.Duration
	// FailureDeadline is how long an unanswered report on a segment waits
	// before the segment is voided.
	FailureDeadline time.Duration
}

// AssistantPolicy is what intake applies to the assistant session.
type AssistantPolicy struct {
	// Limit is the number of consecutive runs without a valid result at which
	// intake proposes the stall.
	Limit int
	// Image is the sandbox image; empty means the service's default image.
	Image string
}

// Assistant returns the assistant policy of p: the limit InvalidResults and
// the image.
func (p Policy) Assistant() AssistantPolicy {
	return AssistantPolicy{Limit: p.Loops.InvalidResults, Image: p.Image}
}

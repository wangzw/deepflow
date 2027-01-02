package flow_test

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow"
)

func fixed(d time.Duration) flow.LimitSpec { return flow.LimitSpec{Fixed: d} }

func validPolicy() flow.Policy {
	return flow.Policy{
		Loops: flow.LoopLimits{
			ReviewReturns: 3, VerificationFailures: 3, PlanRoundTrips: 3, SegmentRebuilds: 3,
			TrainJudgements: 3, EngineerStuck: 3, EngineerQuestions: 3, ScheduledResumes: 5,
			ArchitectQuestions: 3, FollowUpReports: 2, SubmissionCheckFailures: 3, EmptyPlanResumes: 2,
			FaultRoundTrips: 3, InvalidResults: 3, ActionRetries: 5,
		},
		Sizes:              flow.SizeLimits{WorkItemsPerUnit: 7, DependencyDepth: 5, ChangeSize: 3000},
		Engineers:          4,
		ProjectSandboxIdle: 30 * time.Minute,
		StepTimeout:        30 * time.Minute,
		Limits: flow.ReconcileLimits{
			SilentFor:          fixed(20 * time.Minute),
			StopGrace:          fixed(5 * time.Minute),
			SegmentBuild:       flow.LimitSpec{Multiple: 3, Floor: 30 * time.Minute},
			SegmentCheck:       fixed(time.Hour),
			ActionBlocked:      fixed(30 * time.Minute),
			Retrying:           fixed(time.Hour),
			Mismatch:           fixed(10 * time.Minute),
			PlatformUnreadable: fixed(15 * time.Minute),
		},
		ObserveInterval:  flow.DefaultObserveInterval,
		FetchInterval:    10 * time.Minute,
		DispatchRetry:    15 * time.Minute,
		Retention:        720 * time.Hour,
		BuildCredentials: []string{"NPM_REGISTRY"},
		Image:            "ghcr.io/example/dev:1",
		PackageCache:     "/var/cache/go",
	}
}

func wantInvalid(t *testing.T, err error, name string) {
	t.Helper()
	if !errors.Is(err, flow.ErrInvalidRequest) {
		t.Fatalf("got %v, want ErrInvalidRequest", err)
	}
	if !strings.Contains(err.Error(), name) {
		t.Errorf("error %q does not name %s", err, name)
	}
}

// TestPolicyValidate checks the validation of each group of the policy and of
// the two forms of a limit.
func TestPolicyValidate(t *testing.T) {
	if err := validPolicy().Validate(); err != nil {
		t.Fatalf("valid policy: %v", err)
	}
	bare := validPolicy()
	bare.BuildCredentials, bare.Image, bare.PackageCache = nil, "", ""
	bare.Limits.SegmentCheck = flow.LimitSpec{Multiple: 1.5, Floor: time.Minute}
	if err := bare.Validate(); err != nil {
		t.Errorf("policy without credentials, image and cache, with a multiple check limit: %v", err)
	}

	refusals := []struct {
		name string
		edit func(*flow.Policy)
		want string
	}{
		{"loop limit zero", func(p *flow.Policy) { p.Loops.ActionRetries = 0 }, "loops.action-retries"},
		{"loop limit negative", func(p *flow.Policy) { p.Loops.ReviewReturns = -1 }, "loops.review-returns"},
		{"size limit", func(p *flow.Policy) { p.Sizes.DependencyDepth = 0 }, "sizes.dependency-depth"},
		{"engineers", func(p *flow.Policy) { p.Engineers = 0 }, "engineers"},
		{"project sandbox idle", func(p *flow.Policy) { p.ProjectSandboxIdle = 0 }, "project-sandbox-idle"},
		{"step timeout", func(p *flow.Policy) { p.StepTimeout = -time.Second }, "step-timeout"},
		{"observe interval", func(p *flow.Policy) { p.ObserveInterval = 0 }, "observe-interval"},
		{"fetch interval", func(p *flow.Policy) { p.FetchInterval = 0 }, "fetch-interval"},
		{"dispatch retry", func(p *flow.Policy) { p.DispatchRetry = 0 }, "dispatch-retry"},
		{"retention", func(p *flow.Policy) { p.Retention = 0 }, "retention"},
		{"limit in neither form", func(p *flow.Policy) { p.Limits.Mismatch = flow.LimitSpec{} }, "limits.mismatch"},
		{
			"limit in both forms",
			func(p *flow.Policy) {
				p.Limits.SegmentCheck = flow.LimitSpec{Fixed: time.Minute, Multiple: 2, Floor: time.Minute}
			},
			"limits.segment-check",
		},
		{
			"multiple on a fixed-only limit",
			func(p *flow.Policy) { p.Limits.SilentFor = flow.LimitSpec{Multiple: 2, Floor: time.Minute} },
			"limits.silent-for must be a fixed duration",
		},
		{
			"empty credential name",
			func(p *flow.Policy) { p.BuildCredentials = []string{"A", ""} },
			"build-credentials has an empty name",
		},
		{
			"duplicate credential name",
			func(p *flow.Policy) { p.BuildCredentials = []string{"A", "B", "A"} },
			"build-credentials names A more than once",
		},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) {
			p := validPolicy()
			c.edit(&p)
			wantInvalid(t, p.Validate(), c.want)
		})
	}

	t.Run("every failure named", func(t *testing.T) {
		p := validPolicy()
		p.Engineers, p.Retention = 0, 0
		err := p.Validate()
		wantInvalid(t, err, "engineers")
		wantInvalid(t, err, "retention")
	})

	t.Run("limit forms", func(t *testing.T) {
		for _, s := range []flow.LimitSpec{fixed(time.Minute), {Multiple: 2, Floor: time.Minute}} {
			if err := s.Validate(); err != nil {
				t.Errorf("%+v: %v", s, err)
			}
		}
		for _, s := range []flow.LimitSpec{
			{},
			{Fixed: -time.Minute},
			{Fixed: time.Minute, Floor: time.Minute},
			{Fixed: time.Minute, Multiple: 2},
			{Multiple: 2},
			{Floor: time.Minute},
			{Multiple: -1, Floor: time.Minute},
			{Multiple: math.Inf(1), Floor: time.Minute},
			{Multiple: math.NaN(), Floor: time.Minute},
		} {
			if err := s.Validate(); !errors.Is(err, flow.ErrInvalidRequest) {
				t.Errorf("%+v: got %v, want ErrInvalidRequest", s, err)
			}
		}
	})
}

// TestDefaultPolicy checks that the default policy passes Validate, holds
// each value of the table of defaults in design-flow "上限和策略参数" and
// observes the platform at DefaultObserveInterval.
func TestDefaultPolicy(t *testing.T) {
	p := flow.DefaultPolicy()
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	usual := flow.LimitSpec{Multiple: 3, Floor: 30 * time.Minute}
	want := flow.Policy{
		Loops: flow.LoopLimits{
			// 其余各种循环的上限: 3.
			ReviewReturns: 3, VerificationFailures: 3, PlanRoundTrips: 3, SegmentRebuilds: 3,
			TrainJudgements: 3, EngineerStuck: 3, ArchitectQuestions: 3, FollowUpReports: 3,
			SubmissionCheckFailures: 3, FaultRoundTrips: 3, InvalidResults: 3,
			EngineerQuestions: 5,  // 同一单元的 engineer 提问，得到答复之后又提问
			ScheduledResumes:  10, // 同一单元连续的到点恢复
			EmptyPlanResumes:  2,  // 为同一单元写计划或写新计划而恢复 architect……
			ActionRetries:     5,  // 动作执行失败时的重试
		},
		Sizes:              flow.SizeLimits{WorkItemsPerUnit: 7, DependencyDepth: 3, ChangeSize: 3000},
		Engineers:          3,
		ProjectSandboxIdle: 10 * time.Minute,
		StepTimeout:        30 * time.Minute,
		Limits: flow.ReconcileLimits{
			SilentFor:          fixed(30 * time.Minute),
			StopGrace:          fixed(5 * time.Minute),
			SegmentBuild:       usual,
			SegmentCheck:       usual,
			ActionBlocked:      fixed(time.Hour),
			Retrying:           fixed(time.Hour),
			Mismatch:           fixed(10 * time.Minute),
			PlatformUnreadable: fixed(30 * time.Minute),
		},
		ObserveInterval: time.Minute,
		FetchInterval:   10 * time.Minute,
		DispatchRetry:   5 * time.Minute,
		Retention:       30 * 24 * time.Hour,
	}
	if !reflect.DeepEqual(p, want) {
		t.Errorf("DefaultPolicy() = %+v, want %+v", p, want)
	}
	if p.ObserveInterval != flow.DefaultObserveInterval {
		t.Errorf("observe interval %v, want DefaultObserveInterval %v", p.ObserveInterval, flow.DefaultObserveInterval)
	}
	if p.StepTimeout != flow.DefaultStepTimeout {
		t.Errorf("step timeout %v, want DefaultStepTimeout %v", p.StepTimeout, flow.DefaultStepTimeout)
	}
}

const fullParameters = `{
	"loops": {
		"review-returns": 3, "verification-failures": 3, "plan-round-trips": 3, "segment-rebuilds": 3,
		"train-judgements": 3, "engineer-stuck": 3, "engineer-questions": 3, "scheduled-resumes": 5,
		"architect-questions": 3, "follow-up-reports": 2, "submission-check-failures": 3,
		"empty-plan-resumes": 2, "fault-round-trips": 3, "invalid-results": 3, "action-retries": 5
	},
	"sizes": {"work-items-per-unit": 7, "dependency-depth": 5, "change-size": 3000},
	"engineers": 4,
	"project-sandbox-idle": "30m",
	"step-timeout": "30m",
	"limits": {
		"silent-for": {"fixed": "20m"}, "stop-grace": {"fixed": "5m"},
		"segment-build": {"multiple": 3, "floor": "30m"}, "segment-check": {"fixed": "1h"},
		"action-blocked": {"fixed": "30m"}, "retrying": {"fixed": "1h"}, "mismatch": {"fixed": "10m"},
		"platform-unreadable": {"fixed": "15m"}
	},
	"observe-interval": "1m",
	"fetch-interval": "10m",
	"dispatch-retry": "15m",
	"retention": "720h",
	"build-credentials": ["NPM_REGISTRY"],
	"image": "ghcr.io/example/dev:1",
	"package-cache": "/var/cache/go",
	"train": {
		"basic-check-command": "make check", "build-credentials": ["NPM_REGISTRY"], "max-segments": 8,
		"check-poll-interval": "20s", "max-check-retries": 2, "max-local-failures": 3,
		"step-timeout": "30m", "failure-deadline": "30m"
	}
}`

func decode(t *testing.T, raw string) flow.PolicyChange {
	t.Helper()
	c, err := flow.DecodePolicyParameters(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return c
}

func apply(t *testing.T, p flow.Policy, c flow.PolicyChange) flow.Policy {
	t.Helper()
	got, err := p.With(c)
	if err != nil {
		t.Fatalf("With: %v", err)
	}
	return got
}

// TestPolicyParameters checks the decoding of the set-policy control's
// parameters object: partial objects, refusals naming the key, the train
// member, duration text, and the round trip of a full object.
func TestPolicyParameters(t *testing.T) {
	t.Run("partial object", func(t *testing.T) {
		c := decode(t, `{"engineers": 6, "loops": {"review-returns": 5},
			"limits": {"segment-build": {"multiple": 2.5, "floor": "45m"}}}`)
		if got, want := c.Keys(), []string{"loops.review-returns", "engineers", "limits.segment-build"}; !slices.Equal(got, want) {
			t.Errorf("keys: got %q, want %q", got, want)
		}
		if c.Train != nil {
			t.Error("Train is set without a train member")
		}
		want := validPolicy()
		want.Engineers = 6
		want.Loops.ReviewReturns = 5
		want.Limits.SegmentBuild = flow.LimitSpec{Multiple: 2.5, Floor: 45 * time.Minute}
		if got := apply(t, validPolicy(), c); !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, want %+v", got, want)
		}
		if got := apply(t, validPolicy(), decode(t, `{}`)); !reflect.DeepEqual(got, validPolicy()) {
			t.Errorf("an empty object changed the policy: %+v", got)
		}
	})

	t.Run("duration text", func(t *testing.T) {
		got := apply(t, validPolicy(), decode(t, `{"retention": "1h30m", "dispatch-retry": "90s",
			"limits": {"silent-for": {"fixed": "2h"}}}`))
		if got.Retention != 90*time.Minute || got.DispatchRetry != 90*time.Second ||
			got.Limits.SilentFor != fixed(2*time.Hour) {
			t.Errorf("got retention %v, dispatch retry %v, silent for %+v", got.Retention, got.DispatchRetry, got.Limits.SilentFor)
		}
	})

	t.Run("train member", func(t *testing.T) {
		c := decode(t, `{"train": {"max-segments": 4, "step-timeout": "10m",
			"build-credentials": ["NPM_REGISTRY"], "basic-check-command": "make check"}}`)
		if len(c.Keys()) != 0 {
			t.Errorf("policy keys: %q", c.Keys())
		}
		if c.Train == nil {
			t.Fatal("Train is nil")
		}
		wantKeys := []string{"basic-check-command", "build-credentials", "max-segments", "step-timeout"}
		if got := c.Train.Keys(); !slices.Equal(got, wantKeys) {
			t.Errorf("train keys: got %q, want %q", got, wantKeys)
		}
		if got := apply(t, validPolicy(), c); !reflect.DeepEqual(got, validPolicy()) {
			t.Errorf("the train member changed the policy: %+v", got)
		}
		base := flow.TrainParams{
			MaxSegments: 8, CheckPollInterval: 20 * time.Second, MaxCheckRetries: 2,
			MaxLocalFailures: 3, StepTimeout: 30 * time.Minute, FailureDeadline: 30 * time.Minute,
		}
		want := base
		want.MaxSegments, want.StepTimeout = 4, 10*time.Minute
		want.BasicCheckCommand, want.BuildCredentials = "make check", []string{"NPM_REGISTRY"}
		got := base.With(*c.Train)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, want %+v", got, want)
		}
		got.BuildCredentials[0] = "CHANGED"
		if again := base.With(*c.Train); again.BuildCredentials[0] != "NPM_REGISTRY" {
			t.Error("the result of With shares its credential names with the change")
		}
	})

	t.Run("refusals", func(t *testing.T) {
		refusals := []struct{ raw, key string }{
			{`{"engineer": 1}`, "unknown parameter engineer"},
			{`{"loops": {"review-return": 1}}`, "unknown parameter loops.review-return"},
			{`{"limits": {"silent-for": {"fixed": "1m", "grace": "1m"}}}`, "unknown parameter limits.silent-for.grace"},
			{`{"train": {"max-segment": 1}}`, "unknown parameter train.max-segment"},
			{`{"engineers": "6"}`, "engineers"},
			{`{"engineers": 6.5}`, "engineers"},
			{`{"engineers": null}`, "engineers"},
			{`{"step-timeout": 30}`, "step-timeout"},
			{`{"step-timeout": "thirty minutes"}`, "step-timeout"},
			{`{"loops": 3}`, "loops"},
			{`{"limits": {"mismatch": "10m"}}`, "limits.mismatch"},
			{`{"limits": {"segment-build": {"multiple": "2", "floor": "1m"}}}`, "limits.segment-build.multiple"},
			{`{"build-credentials": "NPM_REGISTRY"}`, "build-credentials"},
			{`{"image": 1}`, "image"},
			{`{"train": []}`, "train"},
			{`{"train": {"check-poll-interval": 20}}`, "train.check-poll-interval"},
			{`[]`, "parameters"},
			{`null`, "parameters"},
			{``, "parameters"},
			{`"engineers"`, "parameters"},
			{`{"engineers": 6} {}`, "parameters"},
			{`{"engineers": 6`, "parameters"},
		}
		for _, r := range refusals {
			_, err := flow.DecodePolicyParameters(json.RawMessage(r.raw))
			wantInvalid(t, err, r.key)
		}
	})

	t.Run("duplicate keys refused", func(t *testing.T) {
		refusals := []struct{ raw, key string }{
			{`{"engineers": 6, "engineers": 7}`, "duplicate parameter engineers"},
			{`{"engineers": 6, "engineers": 6}`, "duplicate parameter engineers"},
			{`{"engineers": 6, "engin\u0065ers": 7}`, "duplicate parameter engineers"},
			{`{"loops": {"review-returns": 5}, "loops": {"plan-round-trips": 2}}`, "duplicate parameter loops"},
			{`{"loops": {"review-returns": 5, "review-returns": 6}}`, "duplicate parameter loops.review-returns"},
			{`{"limits": {"silent-for": {"fixed": "1m", "fixed": "2m"}}}`, "duplicate parameter limits.silent-for.fixed"},
			{`{"train": {"max-segments": 4}, "train": {"max-segments": 5}}`, "duplicate parameter train"},
			{`{"train": {"max-segments": 4, "max-segments": 5}}`, "duplicate parameter train.max-segments"},
			{`{"loops.review-returns": 3, "loops": {"review-returns": 4}}`, "unknown parameter loops.review-returns"},
			{`{"loops.review-returns": 3}`, "unknown parameter loops.review-returns"},
		}
		for _, r := range refusals {
			t.Run(r.raw, func(t *testing.T) {
				_, err := flow.DecodePolicyParameters(json.RawMessage(r.raw))
				wantInvalid(t, err, r.key)
			})
		}
	})

	t.Run("invalid result refused", func(t *testing.T) {
		_, err := validPolicy().With(decode(t, `{"engineers": 0}`))
		wantInvalid(t, err, "engineers")
		_, err = validPolicy().With(decode(t, `{"limits": {"silent-for": {"multiple": 2, "floor": "1m"}}}`))
		wantInvalid(t, err, "limits.silent-for")
	})

	t.Run("full object round trip", func(t *testing.T) {
		c := decode(t, fullParameters)
		if len(c.Keys()) != 36 || c.Train == nil || len(c.Train.Keys()) != 8 {
			t.Fatalf("decoded %d policy keys and train %+v", len(c.Keys()), c.Train)
		}
		if got := apply(t, flow.Policy{}, c); !reflect.DeepEqual(got, validPolicy()) {
			t.Errorf("got %+v, want %+v", got, validPolicy())
		}
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if again := decode(t, string(raw)); !reflect.DeepEqual(again, c) {
			t.Errorf("round trip through %s changed the change", raw)
		}
	})
}

// TestAssistantPolicyOf checks that the assistant policy takes the limit of
// consecutive runs without a valid result and the image.
func TestAssistantPolicyOf(t *testing.T) {
	p := validPolicy()
	p.Loops.InvalidResults = 4
	if got, want := p.Assistant(), (flow.AssistantPolicy{Limit: 4, Image: "ghcr.io/example/dev:1"}); got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
	p.Image = ""
	if got := p.Assistant(); got.Image != "" || got.Limit != 4 {
		t.Errorf("without an image: got %+v", got)
	}
}

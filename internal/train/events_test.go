package train

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func fullEvidence() Evidence {
	return Evidence{
		Base:             "b1",
		ConflictCommit:   "c1",
		ConflictFiles:    []string{"a.go", "b.go"},
		BasicCheckOutput: "out",
		FailedChecks:     []FailedCheck{fullFailedCheck()},
		ChangedFiles:     []string{"x.go"},
		Basis:            "basis",
		UnlandedInBase:   true,
		NotRestored:      true,
	}
}

func fullFailedCheck() FailedCheck {
	return FailedCheck{
		Name: "unit", Test: "TestRace", Link: "http://x/1", Class: FailureTestOrCode, Retryable: true,
		Files: []string{"f.go"}, FilesKnown: true,
	}
}

func TestEventPayloadRoundTrip(t *testing.T) {
	t0 := time.Date(2027, 1, 1, 1, 2, 3, 4, time.UTC)
	t1 := t0.Add(time.Hour)
	unit := ids.ItemID("11")
	approval := ids.ApprovalID("22")
	cases := []struct {
		kind    EventKind
		payload Payload
	}{
		{EventBoarded, BoardedPayload{Branch: "br", BranchLink: "http://b", BasicCheckFailure: "fail"}},
		{EventVoided, VoidedPayload{Reason: VoidReason("x"), Next: NextAwaitingAnswer}},
		{EventLanded, LandedPayload{
			CheckRequest: &CheckRequestRef{Ref: "r", Link: "l"},
			Checks:       []CheckRun{{Name: "n", Link: "l", StartedAt: t0, EndedAt: t1}},
			Waiver:       &Waiver{Reason: "why", By: ids.RunID("33"), Report: 4, Evidence: fullEvidence()},
			AsLanded:     true,
			Base:         "base",
		}},
		{EventNeedsAuthor, ReportPayload{Report: 3, Reason: ReportReason("r"), Evidence: fullEvidence(), CanRetry: true, CanWaive: true}},
		{EventNeedsJudgement, ReportPayload{Report: 5, Reason: ReportReason("r"), Evidence: fullEvidence(), CanRetry: true, CanWaive: true}},
		{EventYielded, YieldedPayload{Cause: YieldAlight, NotRestored: true}},
		{EventTargetBroken, TargetBrokenPayload{
			Target: "main", FailedChecks: []FailedCheck{fullFailedCheck()},
			FailedCommit: "f", LastPassed: "p", LandedSince: []ids.ItemID{unit}, Continued: true,
		}},
		{EventTargetRecovered, TargetRecoveredPayload{Target: "main", PassedCommit: "p", LandedDuring: []ids.ItemID{unit}}},
		{EventLandedContentGone, LandedContentGonePayload{
			Target: "main", OldTip: "o", NewTip: "n",
			Units: []GoneUnit{{Unit: unit, Approval: approval, LandedTip: "t", AsLanded: true}},
		}},
		{EventSandboxUnusable, SandboxUnusablePayload{Cause: SandboxMountRejected, Directory: "/d", Credentials: []string{"TOKEN"}}},
	}
	if len(cases) != 10 {
		t.Fatalf("%d kinds covered, want 10", len(cases))
	}
	for _, c := range cases {
		t.Run(string(c.kind), func(t *testing.T) {
			data, err := json.Marshal(c.payload)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodePayload(c.kind, data)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.payload) {
				t.Errorf("round trip = %#v, want %#v", got, c.payload)
			}
		})
	}
	want := []string{
		"boarded", "voided", "landed", "needs-author", "needs-judgement", "yielded",
		"target-broken", "target-recovered", "landed-content-gone", "sandbox-unusable",
	}
	for i, k := range []EventKind{
		EventBoarded, EventVoided, EventLanded, EventNeedsAuthor, EventNeedsJudgement, EventYielded,
		EventTargetBroken, EventTargetRecovered, EventLandedContentGone, EventSandboxUnusable,
	} {
		if string(k) != want[i] {
			t.Errorf("kind %d = %q, want %q", i, k, want[i])
		}
		if cases[i].kind != k {
			t.Errorf("case %d kind = %q, want %q", i, cases[i].kind, k)
		}
	}
}

func TestDecodePayloadRejectsMismatch(t *testing.T) {
	yielded, _ := json.Marshal(YieldedPayload{Cause: YieldHold})
	for name, tc := range map[string]struct {
		kind EventKind
		data string
		want string
	}{
		"unknown kind":     {"nope", `{}`, `"nope"`},
		"other kind":       {EventVoided, string(yielded), `"voided"`},
		"unknown field":    {EventBoarded, `{"Branch":"b","Extra":1}`, `"boarded"`},
		"malformed":        {EventLanded, `{"AsLanded":`, `"landed"`},
		"trailing data":    {EventYielded, `{"Cause":"hold"} {}`, `"yielded"`},
		"wrong field type": {EventTargetBroken, `{"Target":5}`, `"target-broken"`},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := DecodePayload(tc.kind, []byte(tc.data))
			if err == nil {
				t.Fatalf("decoded %#v, want error", p)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not name the kind %s", err, tc.want)
			}
		})
	}
}

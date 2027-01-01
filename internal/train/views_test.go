package train

import "testing"

func TestBlockedClassNames(t *testing.T) {
	got := []BlockedClass{
		BlockedPlatformToken, BlockedPlatformRateLimit, BlockedPlatformUnreadable,
		BlockedSandboxBackend, BlockedSandboxCapacity, BlockedProjectSandbox,
		BlockedCredential, BlockedOther,
	}
	want := []string{
		"platform-token", "platform-rate-limit", "platform-unreadable",
		"sandbox-backend", "sandbox-capacity", "project-sandbox",
		"credential", "other",
	}
	if len(got) != len(want) {
		t.Fatalf("%d classes, want %d", len(got), len(want))
	}
	for i := range want {
		if string(got[i]) != want[i] {
			t.Errorf("class %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestViewEnumsMatchDesign(t *testing.T) {
	check := func(name string, got []string, want ...string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %d values, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s[%d] = %q, want %q", name, i, got[i], want[i])
			}
		}
	}
	check("WaitingKind", []string{
		string(WaitingHead), string(WaitingTrainFull), string(WaitingFailedSegment),
		string(WaitingTargetBroken), string(WaitingTargetMissing), string(WaitingHeld),
		string(WaitingPaused), string(WaitingDependency), string(WaitingAnswer),
		string(WaitingBaseLanding), string(WaitingProjectSandbox),
	}, "head", "train-full", "failed-segment", "target-broken", "target-missing",
		"held", "paused", "dependency", "answer", "base-landing", "project-sandbox")
	check("BlockerPlace", []string{
		string(BlockerQueueHead), string(BlockerBuildSlot), string(BlockerOnTrain),
	}, "queue-head", "build-slot", "on-train")
	check("UnavailableReason", []string{
		string(UnavailableBroken), string(UnavailableFull),
		string(UnavailablePaused), string(UnavailableMissing),
	}, "broken", "full", "paused", "missing")
	check("ActionKind", []string{
		string(ActionFetch), string(ActionReplay), string(ActionBasicCheck), string(ActionPush),
		string(ActionRestore), string(ActionResumeSandbox), string(ActionCheckCredentials),
		string(ActionStartCheck), string(ActionReadConclusion), string(ActionRetryCheck),
		string(ActionCancelCheck), string(ActionCloseCheckRequest), string(ActionReadTip),
		string(ActionReadTipConclusion), string(ActionCheckContains), string(ActionReadCapacity),
		string(ActionFastForward), string(ActionDeleteBranch),
	}, "fetch", "replay", "basic-check", "push", "restore", "resume-sandbox",
		"check-credentials", "start-check", "read-conclusion", "retry-check",
		"cancel-check", "close-check-request", "read-tip", "read-tip-conclusion",
		"check-contains", "read-capacity", "fast-forward", "delete-branch")
}

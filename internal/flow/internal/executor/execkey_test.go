package executor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

func execKeyOf(s string) ids.IdempotencyKey { return ids.IdempotencyKey(s) }

// TestExecKeyStable checks that equal arguments give one valid key, which
// starts with the action key when that fits.
func TestExecKeyStable(t *testing.T) {
	for _, key := range []ids.IdempotencyKey{"act-1", execKeyOf(strings.Repeat("k", 255))} {
		for _, failures := range []int{0, 1, 12} {
			a, b := ExecKey(key, failures), ExecKey(key, failures)
			if a != b {
				t.Errorf("ExecKey(%.20q, %d) = %q then %q", key, failures, a, b)
			}
			if _, err := ids.ParseKey(string(a)); err != nil {
				t.Errorf("ExecKey(%.20q, %d) = %q: %v", key, failures, a, err)
			}
		}
	}
	for _, failures := range []int{0, 3} {
		if got := ExecKey("act-1", failures); !strings.HasPrefix(string(got), "act-1") {
			t.Errorf("ExecKey(act-1, %d) = %q, want it to start with the action key", failures, got)
		}
	}
}

// TestExecKeyPerGeneration checks that a different failure count or a
// different action key gives a different key, for keys kept whole and keys
// shortened, including arguments that would run together in a plain join.
func TestExecKeyPerGeneration(t *testing.T) {
	long := strings.Repeat("k", 240)
	keys := []ids.IdempotencyKey{
		"a", "a/1", "a/10", "a/1/0", "a/1.0", "act-1",
		execKeyOf(long), execKeyOf(long + "x"), execKeyOf(long[:231]), execKeyOf(long[:229]),
	}
	seen := map[ids.IdempotencyKey]string{}
	for _, key := range keys {
		for failures := range 12 {
			got := ExecKey(key, failures)
			arg := fmt.Sprintf("%.40q after %d", key, failures)
			if prev, ok := seen[got]; ok {
				t.Errorf("ExecKey gives %q for both %s and %s", got, prev, arg)
			}
			seen[got] = arg
		}
	}
}

// TestExecKeyBounded checks that keys up to the longest idempotency key give
// results within MaxExecKeyLen, that long keys sharing their first 232 bytes
// still differ, and that a script step's key built on a result is valid.
func TestExecKeyBounded(t *testing.T) {
	if got := MaxExecKeyLen + len("/"+steps.VerifySubmission); got != 255 {
		t.Fatalf("MaxExecKeyLen plus the longest step suffix is %d bytes, want 255", got)
	}
	prefix := strings.Repeat("p", 232)
	twin1, twin2 := execKeyOf(prefix+strings.Repeat("a", 18)), execKeyOf(prefix+strings.Repeat("b", 18))
	keys := []ids.IdempotencyKey{
		execKeyOf(strings.Repeat("k", 255)),
		execKeyOf(strings.Repeat("键", 85)),
		execKeyOf(strings.Repeat("k", 200) + strings.Repeat("键", 18)),
		twin1, twin2,
	}
	for _, key := range keys {
		if _, err := ids.ParseKey(string(key)); err != nil {
			t.Fatalf("test key %.20q: %v", key, err)
		}
		for _, failures := range []int{0, 7, 1 << 40} {
			got := ExecKey(key, failures)
			if len(got) > MaxExecKeyLen || len(got) == 0 {
				t.Errorf("ExecKey(%.20q, %d) is %d bytes, want 1 to %d", key, failures, len(got), MaxExecKeyLen)
			}
			step := string(got) + "/" + string(steps.VerifySubmission)
			if _, err := ids.ParseKey(step); err != nil {
				t.Errorf("step key on ExecKey(%.20q, %d) = %q: %v", key, failures, step, err)
			}
		}
	}
	if a, b := ExecKey(twin1, 0), ExecKey(twin2, 0); a == b {
		t.Errorf("two 250-byte keys equal in their first 232 bytes give one key %q", a)
	}
}

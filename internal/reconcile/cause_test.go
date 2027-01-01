package reconcile

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// digestOf is the argument that the hash rule gives for a list that is
// already sorted and de-duplicated.
func digestOf(sorted ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(sorted, ",")))
	return hex.EncodeToString(sum[:])[:32]
}

func mustKey(t *testing.T, k CauseKey, err error) CauseKey {
	t.Helper()
	if err != nil {
		t.Fatalf("constructor: %v", err)
	}
	return k
}

func TestCauseKeyRoundTrip(t *testing.T) {
	type form struct {
		key  CauseKey
		err  error
		name string
		arg  string
	}
	mk := func(name, arg string, k CauseKey, err error) form { return form{k, err, name, arg} }
	var forms []form
	k, err := RunSilentKey("r1")
	forms = append(forms, mk("run-silent", "r1", k, err))
	k, err = RunNotStoppingKey("r1")
	forms = append(forms, mk("run-not-stopping", "r1", k, err))
	k, err = SegmentBuildKey("e1")
	forms = append(forms, mk("segment-build", "e1", k, err))
	k, err = SegmentCheckKey("s1")
	forms = append(forms, mk("segment-check", "s1", k, err))
	k, err = ActionBlockedKey("a:b:c")
	forms = append(forms, mk("action-blocked", "a:b:c", k, err))
	k, err = ActionPendingKey("a1")
	forms = append(forms, mk("action-pending", "a1", k, err))
	k, err = EntryMismatchKey("u1")
	forms = append(forms, mk("entry-mismatch", "u1", k, err))
	k, err = ItemUnexplainedKey("i1")
	forms = append(forms, mk("item-unexplained", "i1", k, err))
	k, err = NeverMetKey("d1")
	forms = append(forms, mk("never-met", "d1", k, err))
	k, err = WaitCycleKey([]ids.ItemID{"b", "a"})
	forms = append(forms, mk("wait-cycle", digestOf("a", "b"), k, err))
	k, err = SandboxUnrecordedKey("sb1")
	forms = append(forms, mk("sandbox-unrecorded", "sb1", k, err))
	k, err = ProjectSandboxKey("p1")
	forms = append(forms, mk("project-sandbox", "p1", k, err))
	k, err = CredentialKey("github")
	forms = append(forms, mk("credential", "github", k, err))
	k, err = StallKey("run-lost", "obj:1")
	forms = append(forms, mk("stall-run-lost", "obj:1", k, err))
	for _, m := range []CauseKey{
		CausePlatformToken, CauseLoginExpired, CauseUsageLimit, CauseModelServerError,
		CauseSandboxBackend, CauseSandboxCapacity, CausePlatformUnreadable, CausePlatformRateLimit,
	} {
		forms = append(forms, mk(string(m), "", m, nil))
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			key := mustKey(t, f.key, f.err)
			got, err := ParseCauseKey(string(key))
			if err != nil {
				t.Fatalf("parse %q: %v", key, err)
			}
			if got != key {
				t.Fatalf("got %q, want %q", got, key)
			}
			if got.Name() != f.name || got.Argument() != f.arg {
				t.Fatalf("split %q = (%q, %q), want (%q, %q)", got, got.Name(), got.Argument(), f.name, f.arg)
			}
		})
	}
}

func TestCauseKeyRejectsMalformed(t *testing.T) {
	cases := map[string]string{
		"empty":             "",
		"uppercase name":    "Run-silent:r1",
		"unknown name":      "no-such-key:x",
		"missing argument":  "run-silent",
		"empty argument":    "run-silent:",
		"marker argument":   "platform-token:x",
		"blank argument":    "run-silent:a b",
		"tab argument":      "run-silent:a\tb",
		"control argument":  "run-silent:a\x00b",
		"newline argument":  "credential:a\nb",
		"too long":          "run-silent:" + strings.Repeat("a", 245),
		"bare stall prefix": "stall-:x",
		"stall no argument": "stall-kind",
		"empty name":        ":x",
		"invalid utf8":      "run-silent:\xff",
		"cycle not digest":  "wait-cycle:a,b",
		"cycle short":       "wait-cycle:" + strings.Repeat("a", 31),
		"cycle uppercase":   "wait-cycle:" + strings.Repeat("A", 32),
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseCauseKey(s); !errors.Is(err, ErrInvalidCauseKey) {
				t.Fatalf("ParseCauseKey(%q) error = %v, want ErrInvalidCauseKey", s, err)
			}
		})
	}
	if _, err := ParseCauseKey("run-silent:" + strings.Repeat("a", 244)); err != nil {
		t.Fatalf("255 bytes rejected: %v", err)
	}
	if _, err := RunSilentKey("a b"); !errors.Is(err, ErrInvalidCauseKey) {
		t.Fatalf("constructor accepted a blank: %v", err)
	}
	for _, items := range [][]ids.ItemID{nil, {}, {""}, {"a", ""}, {"a,b"}, {"a b"}, {"a\x00"}} {
		if _, err := WaitCycleKey(items); !errors.Is(err, ErrInvalidCauseKey) {
			t.Fatalf("WaitCycleKey(%q) error = %v, want ErrInvalidCauseKey", items, err)
		}
	}
	if _, err := StallKey("", "x"); !errors.Is(err, ErrInvalidCauseKey) {
		t.Fatalf("empty stall kind: %v", err)
	}
}

func TestCauseKeySharedAndStopsDispatch(t *testing.T) {
	shared := map[string]bool{
		"platform-token": true, "login-expired": true, "usage-limit": true, "model-server-error": true,
		"sandbox-backend": true, "sandbox-capacity": true, "project-sandbox:p": true, "credential:c": true,
		"platform-unreadable": true, "platform-rate-limit": true,
	}
	stops := map[string]bool{"platform-token": true, "login-expired": true, "usage-limit": true, "sandbox-backend": true}
	others := []string{
		"run-silent:r", "run-not-stopping:r", "segment-build:e", "segment-check:s", "action-blocked:a",
		"action-pending:a", "entry-mismatch:u", "item-unexplained:i", "never-met:d",
		"wait-cycle:" + digestOf("a", "b"), "sandbox-unrecorded:s", "stall-x:o",
	}
	for s := range shared {
		k, err := ParseCauseKey(s)
		if err != nil {
			t.Fatal(err)
		}
		if !k.IsShared() {
			t.Errorf("%s is not shared", s)
		}
		if k.StopsDispatch() != stops[s] {
			t.Errorf("%s StopsDispatch = %v", s, k.StopsDispatch())
		}
	}
	if len(shared) != 10 {
		t.Fatalf("%d shared markers", len(shared))
	}
	for _, s := range others {
		k, err := ParseCauseKey(s)
		if err != nil {
			t.Fatal(err)
		}
		if k.IsShared() || k.StopsDispatch() {
			t.Errorf("%s is shared or stops dispatch", s)
		}
	}
}

func TestStallKeyRejectsInvalidKind(t *testing.T) {
	for _, kind := range []string{"a:b", "A", "a b", "a_b", "é", "a\n"} {
		if _, err := StallKey(kind, "o"); !errors.Is(err, ErrInvalidCauseKey) {
			t.Errorf("StallKey(%q, o) error = %v", kind, err)
		}
	}
	// Different (kind, object) pairs must not give one key.
	if k, err := StallKey("a", "b:o"); err != nil || k != "stall-a:b:o" {
		t.Fatalf("StallKey(a, b:o) = %q, %v", k, err)
	}
	if k, err := StallKey("x1-y", "o"); err != nil || k != "stall-x1-y:o" {
		t.Fatalf("StallKey(x1-y, o) = %q, %v", k, err)
	}
}

func TestEntryUnexplainedKey(t *testing.T) {
	k, err := EntryUnexplainedKey("e1")
	if err != nil {
		t.Fatal(err)
	}
	if k != "item-unexplained:e1" {
		t.Fatalf("key = %q", k)
	}
	back, err := ParseCauseKey(k.String())
	if err != nil || back != k || back.Name() != "item-unexplained" {
		t.Fatalf("parse back = %q, %v", back, err)
	}
	for _, bad := range []string{"", "a b"} {
		if _, err := EntryUnexplainedKey(bad); !errors.Is(err, ErrInvalidCauseKey) {
			t.Errorf("EntryUnexplainedKey(%q) error = %v", bad, err)
		}
	}
}

func TestCauseKeyReportedOnRead(t *testing.T) {
	yes := map[string]bool{
		"item-unexplained:i": true, "never-met:d": true,
		"wait-cycle:" + digestOf("a", "b"): true, "sandbox-unrecorded:s": true,
	}
	all := []string{
		"platform-token", "login-expired", "usage-limit", "model-server-error", "sandbox-backend",
		"sandbox-capacity", "platform-unreadable", "platform-rate-limit", "project-sandbox:p", "credential:c",
		"run-silent:r", "run-not-stopping:r", "segment-build:e", "segment-check:s", "action-blocked:a",
		"action-pending:a", "entry-mismatch:u", "stall-x:o",
	}
	for s := range yes {
		all = append(all, s)
	}
	for _, s := range all {
		k, err := ParseCauseKey(s)
		if err != nil {
			t.Fatal(err)
		}
		if k.ReportedOnRead() != yes[s] {
			t.Errorf("%s ReportedOnRead = %v", s, k.ReportedOnRead())
		}
	}
}

func TestWaitCycleKeyIsOrderIndependent(t *testing.T) {
	a, err := WaitCycleKey([]ids.ItemID{"c", "a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	for _, order := range [][]ids.ItemID{{"a", "b", "c"}, {"b", "c", "a"}, {"c", "b", "a"}, {"a", "b", "c", "a"}} {
		b, err := WaitCycleKey(order)
		if err != nil {
			t.Fatal(err)
		}
		if a != b {
			t.Fatalf("order %v gave %q, want %q", order, b, a)
		}
	}
	items := []ids.ItemID{"z", "a"}
	if _, err := WaitCycleKey(items); err != nil || items[0] != "z" {
		t.Fatalf("input slice changed: %v %v", items, err)
	}
}

// TestWaitCycleKeyIsFixedLengthDigest checks that a cycle too long to spell
// out in a key gets a short digest key that depends only on the set of items.
func TestWaitCycleKeyIsFixedLengthDigest(t *testing.T) {
	item := func(i int) ids.ItemID { return ids.ItemID(fmt.Sprintf("00000000-0000-4000-8000-%012d", i)) }
	var sorted []string
	var cycle []ids.ItemID
	for i := 20; i >= 1; i-- {
		cycle = append(cycle, item(i))
	}
	for i := 1; i <= 20; i++ {
		sorted = append(sorted, string(item(i)))
	}
	if n := len(strings.Join(sorted, ",")); n <= 255 {
		t.Fatalf("the cycle joins to %d bytes, want a list longer than a key", n)
	}

	key, err := WaitCycleKey(cycle)
	key = mustKey(t, key, err)
	if len(key) > 255 {
		t.Fatalf("key is %d bytes", len(key))
	}
	if !regexp.MustCompile(`^wait-cycle:[0-9a-f]{32}$`).MatchString(string(key)) {
		t.Fatalf("key %q is not wait-cycle: and 32 lowercase hex characters", key)
	}
	if want := CauseKey("wait-cycle:" + digestOf(sorted...)); key != want {
		t.Fatalf("key %q, want %q", key, want)
	}

	reordered := append(append([]ids.ItemID{}, cycle[10:]...), cycle[:10]...)
	reordered = append(reordered, cycle[3], cycle[17], cycle[3])
	again, err := WaitCycleKey(reordered)
	if mustKey(t, again, err) != key {
		t.Fatalf("reordered cycle with duplicates gave %q, want %q", again, key)
	}

	parsed, err := ParseCauseKey(string(key))
	if err != nil {
		t.Fatalf("parse %q: %v", key, err)
	}
	if parsed != key || parsed.Name() != "wait-cycle" || parsed.Argument() != digestOf(sorted...) {
		t.Fatalf("parsed %q = (%q, %q)", parsed, parsed.Name(), parsed.Argument())
	}

	others := map[string][]ids.ItemID{
		"one fewer":    cycle[1:],
		"one more":     append(append([]ids.ItemID{}, cycle...), item(21)),
		"one replaced": append(append([]ids.ItemID{}, cycle[1:]...), item(21)),
	}
	for name, other := range others {
		k, err := WaitCycleKey(other)
		if mustKey(t, k, err) == key {
			t.Fatalf("%s gave the same key %q", name, k)
		}
	}
}

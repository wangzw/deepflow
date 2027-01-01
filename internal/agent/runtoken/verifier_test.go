package runtoken

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/authn/authntest"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type fakeLookup struct {
	caller  agent.Caller
	err     error
	digests []string
}

func (f *fakeLookup) IdentifyToken(_ context.Context, digest string) (agent.Caller, error) {
	f.digests = append(f.digests, digest)
	return f.caller, f.err
}

var authTime = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

func newTestVerifier(l *fakeLookup) *Verifier {
	return NewVerifier(l, clocktest.New(authTime))
}

func credential(value string) authn.Credential {
	return authn.Credential{Scheme: strings.ToLower(agent.RunScheme), Value: value}
}

// sameVerdict compares the printed forms because speed has no reader of a
// verdict outside its authn directory; fmt calls no Error method on the
// verdict's unexported cause, so causes compare by identity.
func sameVerdict(a, b authn.Verdict) bool {
	return fmt.Sprintf("%#v", a) == fmt.Sprintf("%#v", b)
}

func requireSameVerdictDiscerns(t *testing.T) {
	t.Helper()
	p := authn.Principal{Account: "run.a", Methods: []authn.Method{authn.MethodClientSecret}, Assurance: authn.AssuranceSingle, AuthTime: authTime}
	q := p
	q.Account = "run.b"
	for name, pair := range map[string][2]authn.Verdict{
		"outcomes":   {authn.Denied(errUnknown), authn.Unavailable(errUnknown)},
		"causes":     {authn.Denied(errUnknown), authn.Denied(errEnded)},
		"principals": {authn.Authenticated(p), authn.Authenticated(q)},
	} {
		if sameVerdict(pair[0], pair[1]) {
			t.Fatalf("sameVerdict cannot tell apart verdicts with different %s", name)
		}
	}
}

func liveEngineer() agent.Caller {
	return agent.Caller{
		Tenant:  tenant.ID("tenant-a"),
		Run:     ids.New[ids.RunID](),
		Session: ids.New[ids.SessionID](),
		Kind:    agent.KindEngineer,
		Owner:   agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
		Live:    true,
	}
}

// TestVerifierAccepts checks the backend's name and the carriers and identity
// kind it declares.
func TestVerifierAccepts(t *testing.T) {
	v := newTestVerifier(&fakeLookup{})
	want := authn.Accepts{Schemes: []string{agent.RunScheme}, Accounts: "run."}
	if got := v.Accepts(); !reflect.DeepEqual(got, want) {
		t.Errorf("Accepts = %+v, want %+v", got, want)
	}
	if !regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*$`).MatchString(v.Name()) {
		t.Errorf("Name = %q, not a backend name", v.Name())
	}
	if v.Name() != VerifierName {
		t.Errorf("Name = %q, want VerifierName %q", v.Name(), VerifierName)
	}
}

// TestVerifyLiveRun checks that a live run's token is authenticated with the
// run's principal, and that the lookup receives the token's digest.
func TestVerifyLiveRun(t *testing.T) {
	requireSameVerdictDiscerns(t)
	assistant := agent.Caller{
		Tenant:  tenant.ID("tenant-b"),
		Run:     ids.New[ids.RunID](),
		Session: ids.New[ids.SessionID](),
		Kind:    agent.KindAssistant,
		Owner:   agent.Owner{Conversation: ids.New[ids.ConversationID]()},
		Live:    true,
	}
	engineer := liveEngineer()
	cases := []struct {
		name   string
		caller agent.Caller
		attrs  map[string]string
	}{
		{"engineer", engineer, map[string]string{
			"deepflow.session": string(engineer.Session),
			"deepflow.kind":    "engineer",
			"deepflow.project": string(engineer.Owner.Project),
			"deepflow.item":    string(engineer.Owner.Item),
		}},
		{"assistant without project", assistant, map[string]string{
			"deepflow.session":      string(assistant.Session),
			"deepflow.kind":         "assistant",
			"deepflow.conversation": string(assistant.Owner.Conversation),
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l := &fakeLookup{caller: c.caller}
			tok := issue(t).Reveal()
			want := authn.Principal{
				Account:     authn.AccountID("run." + string(c.caller.Run)),
				Methods:     []authn.Method{authn.MethodClientSecret},
				Assurance:   authn.AssuranceSingle,
				AuthTime:    authTime,
				BoundTenant: string(c.caller.Tenant),
				Attributes:  c.attrs,
			}
			got := newTestVerifier(l).Verify(context.Background(), credential(tok))
			if !sameVerdict(got, authn.Authenticated(want)) {
				t.Errorf("Verify = %+v, want Authenticated(%+v)", got, want)
			}
			if !slices.Equal(l.digests, []string{Digest(tok)}) {
				t.Errorf("lookup received %d digests, want exactly the token's digest", len(l.digests))
			}
			// authntest.Context fails the test when the gateway would not
			// stamp an identity with these facts.
			authntest.Context(t, context.Background(),
				authntest.WithAccount(want.Account),
				authntest.WithMethods(want.Methods...),
				authntest.WithAssurance(want.Assurance),
				authntest.WithAuthTime(want.AuthTime),
				authntest.WithBoundTenant(want.BoundTenant),
				authntest.WithAttributes(want.Attributes),
				authntest.WithBackend(VerifierName),
			)
		})
	}
}

// TestVerifyRefuses checks that a token no run holds and a token of an ended
// run are denied with causes that name no word after the scheme.
func TestVerifyRefuses(t *testing.T) {
	requireSameVerdictDiscerns(t)
	ended := liveEngineer()
	ended.Live = false
	cases := []struct {
		name string
		l    *fakeLookup
		want authn.Verdict
	}{
		{"unknown digest", &fakeLookup{err: agent.ErrUnknownRun}, authn.Denied(errUnknown)},
		{"unknown digest wrapped", &fakeLookup{err: fmt.Errorf("store: %w", agent.ErrUnknownRun)}, authn.Denied(errUnknown)},
		{"ended run", &fakeLookup{caller: ended}, authn.Denied(errEnded)},
	}
	for _, c := range cases {
		tok := issue(t).Reveal()
		if got := newTestVerifier(c.l).Verify(context.Background(), credential(tok)); !sameVerdict(got, c.want) {
			t.Errorf("%s: Verify = %+v, want %+v", c.name, got, c.want)
		}
		if len(c.l.digests) != 1 {
			t.Errorf("%s: lookup called %d times, want 1", c.name, len(c.l.digests))
		}
	}
	scheme := strings.ToLower(agent.RunScheme)
	for _, err := range []error{errMalformed, errUnknown, errEnded} {
		if strings.Contains(strings.ToLower(err.Error()), scheme) {
			t.Errorf("denial cause %q names the scheme", err)
		}
	}
}

// TestVerifyUnavailable checks that a failing lookup and an ended context are
// answered as unavailable, not as a refusal.
func TestVerifyUnavailable(t *testing.T) {
	requireSameVerdictDiscerns(t)
	down := errors.New("database unreachable")
	for name, err := range map[string]error{
		"lookup error":     down,
		"lookup timed out": context.DeadlineExceeded,
	} {
		l := &fakeLookup{err: err}
		got := newTestVerifier(l).Verify(context.Background(), credential(issue(t).Reveal()))
		if want := authn.Unavailable(lookupError{err: err}); !sameVerdict(got, want) {
			t.Errorf("%s: Verify = %+v, want %+v", name, got, want)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l := &fakeLookup{caller: liveEngineer()}
	got := newTestVerifier(l).Verify(ctx, credential(issue(t).Reveal()))
	if want := authn.Unavailable(lookupError{err: context.Canceled}); !sameVerdict(got, want) {
		t.Errorf("cancelled context: Verify = %+v, want %+v", got, want)
	}
	if len(l.digests) != 0 {
		t.Errorf("cancelled context: lookup called %d times, want 0", len(l.digests))
	}
	if !errors.Is(lookupError{err: down}, down) {
		t.Error("the unavailable cause does not wrap the lookup error")
	}
}

// TestVerifyUnavailableHidesLookupText checks that the cause of an Unavailable
// verdict, which the gateway logs, is a fixed text for each class of lookup
// failure and never carries the lookup error's text.
func TestVerifyUnavailableHidesLookupText(t *testing.T) {
	requireSameVerdictDiscerns(t)
	const marker = "row 5f2a0c"
	for name, pair := range map[string][2]error{
		"store error":          {errors.New("store: reading " + marker + ": connection refused"), errors.New("another failure")},
		"wrapped cancellation": {fmt.Errorf("store: reading %s: %w", marker, context.Canceled), context.Canceled},
		"wrapped deadline":     {fmt.Errorf("store: reading %s: %w", marker, context.DeadlineExceeded), context.DeadlineExceeded},
	} {
		err, sameClass := pair[0], pair[1]
		got := newTestVerifier(&fakeLookup{err: err}).Verify(context.Background(), credential(issue(t).Reveal()))
		cause := lookupError{err: err}
		if want := authn.Unavailable(cause); !sameVerdict(got, want) {
			t.Fatalf("%s: Verify = %+v, want %+v", name, got, want)
		}
		text := cause.Error()
		if strings.Contains(text, marker) || strings.Contains(text, err.Error()) {
			t.Errorf("%s: the cause %q carries the lookup error's text", name, text)
		}
		if other := (lookupError{err: sameClass}).Error(); other != text {
			t.Errorf("%s: the cause %q differs from %q of another error of its class", name, text, other)
		}
		if !errors.Is(cause, err) {
			t.Errorf("%s: the cause does not wrap the lookup error", name)
		}
	}
}

// TestVerifyMalformedSkipsLookup checks that values not shaped as a token are
// denied without a lookup.
func TestVerifyMalformedSkipsLookup(t *testing.T) {
	requireSameVerdictDiscerns(t)
	tok := issue(t).Reveal()
	for name, value := range map[string]string{
		"empty":         "",
		"prefix only":   "dfr_",
		"short":         tok[:len(tok)-1],
		"long":          tok + "A",
		"padded":        tok[:len(tok)-1] + "=",
		"no prefix":     strings.TrimPrefix(tok, "dfr_"),
		"bearer value":  "Bearer " + tok,
		"trailing line": tok + "\n",
	} {
		l := &fakeLookup{caller: liveEngineer()}
		if got, want := newTestVerifier(l).Verify(context.Background(), credential(value)), authn.Denied(errMalformed); !sameVerdict(got, want) {
			t.Errorf("%s: Verify = %+v, want %+v", name, got, want)
		}
		if len(l.digests) != 0 {
			t.Errorf("%s: lookup called %d times, want 0", name, len(l.digests))
		}
	}
}

// TestChallenge checks that the challenge keeps the scheme's capitals whether
// or not a credential was refused.
func TestChallenge(t *testing.T) {
	v := newTestVerifier(&fakeLookup{})
	want := []string{`DeepflowRun realm="tools"`}
	for _, rejected := range []bool{true, false} {
		if got := v.Challenge("tools", rejected); !slices.Equal(got, want) {
			t.Errorf("Challenge(tools, %t) = %q, want %q", rejected, got, want)
		}
	}
}

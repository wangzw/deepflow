package external_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
)

type namedError struct {
	name string
	err  error
}

var sentinels = []namedError{
	{"ErrInvalid", external.ErrInvalid},
	{"ErrProjectNotFound", external.ErrProjectNotFound},
	{"ErrRegistrationRefused", external.ErrRegistrationRefused},
	{"ErrUnknownForge", external.ErrUnknownForge},
	{"ErrTokenInvalid", external.ErrTokenInvalid},
	{"ErrRateLimited", external.ErrRateLimited},
	{"ErrUnreachable", external.ErrUnreachable},
	{"ErrUnknown", external.ErrUnknown},
	{"ErrNotFound", external.ErrNotFound},
	{"ErrRejected", external.ErrRejected},
	{"ErrMismatch", external.ErrMismatch},
	{"ErrNotApplied", external.ErrNotApplied},
}

var resumeAt = time.Date(2027, 1, 1, 12, 30, 0, 0, time.UTC)

// TestErrorsIs checks that each wrapped type matches its own sentinel and no
// other, that a registration refusal also matches what its cause matches, and
// that further %w wrapping keeps the matches.
func TestErrorsIs(t *testing.T) {
	for i, a := range sentinels {
		for j, b := range sentinels {
			if got := errors.Is(a.err, b.err); got != (i == j) {
				t.Errorf("errors.Is(%s, %s) = %v", a.name, b.name, got)
			}
		}
	}

	cases := []struct {
		name string
		err  error
		want []error
	}{
		{
			name: "RegistrationError",
			err:  &external.RegistrationError{Reason: external.RefusedNoOrigin, Text: "no remote named origin"},
			want: []error{external.ErrRegistrationRefused},
		},
		{
			name: "TokenError",
			err:  &external.TokenError{Failure: external.TokenRejected, Text: "bad credentials"},
			want: []error{external.ErrTokenInvalid},
		},
		{
			name: "RateLimitError",
			err:  &external.RateLimitError{ResumeAt: resumeAt},
			want: []error{external.ErrRateLimited},
		},
		{
			name: "RejectedError",
			err:  &external.RejectedError{Text: "resource not accessible"},
			want: []error{external.ErrRejected},
		},
		{
			name: "RegistrationError caused by RateLimitError",
			err: &external.RegistrationError{
				Reason: external.RefusedRepositoryUnreadable,
				Cause:  &external.RateLimitError{ResumeAt: resumeAt},
			},
			want: []error{external.ErrRegistrationRefused, external.ErrRateLimited},
		},
		{
			name: "RegistrationError caused by a wrapped ErrRateLimited",
			err: &external.RegistrationError{
				Reason: external.RefusedRepositoryUnreadable,
				Cause:  fmt.Errorf("read repository: %w", external.ErrRateLimited),
			},
			want: []error{external.ErrRegistrationRefused, external.ErrRateLimited},
		},
	}
	for _, c := range cases {
		forms := []namedError{
			{"bare", c.err},
			{"wrapped", fmt.Errorf("outer: %w", c.err)},
		}
		for _, f := range forms {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				for _, s := range sentinels {
					want := slices.Contains(c.want, s.err)
					if got := errors.Is(f.err, s.err); got != want {
						t.Errorf("errors.Is(err, %s) = %v, want %v", s.name, got, want)
					}
				}
			})
		}
	}
}

// TestErrorTypesAs checks that errors.As recovers each wrapped type with its
// fields through one extra wrapping, and a registration refusal's cause
// through the refusal.
func TestErrorTypesAs(t *testing.T) {
	t.Run("RegistrationError", func(t *testing.T) {
		cause := &external.TokenError{Failure: external.TokenUnobtainable, Text: "gh: not logged in"}
		err := fmt.Errorf("register: %w", &external.RegistrationError{
			Reason: external.RefusedTokenUnobtainable,
			Text:   "no token for github.com",
			Cause:  cause,
		})
		var got *external.RegistrationError
		if !errors.As(err, &got) {
			t.Fatalf("errors.As found no *RegistrationError in %v", err)
		}
		if got.Reason != external.RefusedTokenUnobtainable || got.Text != "no token for github.com" || !errors.Is(got.Cause, cause) {
			t.Errorf("got %+v", got)
		}
		var token *external.TokenError
		if !errors.As(err, &token) || token != cause {
			t.Errorf("errors.As through the refusal = %v, want the cause", token)
		}
	})
	t.Run("TokenError", func(t *testing.T) {
		err := fmt.Errorf("list issues: %w", &external.TokenError{Failure: external.TokenRejected, Text: "bad credentials"})
		var got *external.TokenError
		if !errors.As(err, &got) {
			t.Fatalf("errors.As found no *TokenError in %v", err)
		}
		if got.Failure != external.TokenRejected || got.Text != "bad credentials" {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("RateLimitError", func(t *testing.T) {
		err := fmt.Errorf("list issues: %w", &external.RateLimitError{ResumeAt: resumeAt})
		var got *external.RateLimitError
		if !errors.As(err, &got) {
			t.Fatalf("errors.As found no *RateLimitError in %v", err)
		}
		if !got.ResumeAt.Equal(resumeAt) {
			t.Errorf("ResumeAt = %v, want %v", got.ResumeAt, resumeAt)
		}
	})
	t.Run("RejectedError", func(t *testing.T) {
		err := fmt.Errorf("close issue: %w", &external.RejectedError{Text: "resource not accessible"})
		var got *external.RejectedError
		if !errors.As(err, &got) {
			t.Fatalf("errors.As found no *RejectedError in %v", err)
		}
		if got.Text != "resource not accessible" {
			t.Errorf("Text = %q", got.Text)
		}
	})
}

// TestCauseOf checks the cause CauseOf gives for each sentinel, for nested
// wrapping, for errors matching two sentinels, for nil and for a plain error.
func TestCauseOf(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want external.Cause
	}{
		{"nil", nil, ""},
		{"plain error", errors.New("disk full"), external.CauseOther},
		{"ErrInvalid", external.ErrInvalid, external.CauseOther},
		{"ErrProjectNotFound", external.ErrProjectNotFound, external.CauseOther},
		{"ErrRegistrationRefused", external.ErrRegistrationRefused, external.CauseOther},
		{"ErrUnknownForge", external.ErrUnknownForge, external.CauseOther},
		{"ErrTokenInvalid", external.ErrTokenInvalid, external.CauseTokenInvalid},
		{"ErrRateLimited", external.ErrRateLimited, external.CauseRateLimited},
		{"ErrUnreachable", external.ErrUnreachable, external.CauseUnreachable},
		{"ErrUnknown", external.ErrUnknown, external.CauseUnknown},
		{"ErrNotFound", external.ErrNotFound, external.CauseNotFound},
		{"ErrRejected", external.ErrRejected, external.CauseRejected},
		{"ErrMismatch", external.ErrMismatch, external.CauseMismatch},
		{"ErrNotApplied", external.ErrNotApplied, external.CauseNotApplied},
		{
			"nested wrapping",
			fmt.Errorf("apply: %w", fmt.Errorf("send: %w", &external.RejectedError{Text: "validation failed"})),
			external.CauseRejected,
		},
		{
			"registration refused for a token failure",
			&external.RegistrationError{
				Reason: external.RefusedTokenUnobtainable,
				Cause:  &external.TokenError{Failure: external.TokenUnobtainable},
			},
			external.CauseTokenInvalid,
		},
		{
			"registration refusal without cause",
			&external.RegistrationError{Reason: external.RefusedShallowClone},
			external.CauseOther,
		},
		{
			"token invalid before rate limited",
			errors.Join(&external.RateLimitError{ResumeAt: resumeAt}, external.ErrTokenInvalid),
			external.CauseTokenInvalid,
		},
		{
			"unreachable before not applied",
			fmt.Errorf("%w after %w", external.ErrNotApplied, external.ErrUnreachable),
			external.CauseUnreachable,
		},
		{
			"mismatch before not applied",
			errors.Join(external.ErrNotApplied, external.ErrMismatch),
			external.CauseMismatch,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := external.CauseOf(c.err); got != c.want {
				t.Errorf("CauseOf(%v) = %q, want %q", c.err, got, c.want)
			}
		})
	}
}

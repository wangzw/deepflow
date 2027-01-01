package observe

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Tokens is the token step at the start of an observation round.
type Tokens interface {
	// BeginRound obtains the token of the forge at forgeURL afresh. It returns
	// nil when the round may read the forge, otherwise the error that keeps
	// it from reading, such as a *external.TokenError or, while requests are
	// paused, a *external.RateLimitError.
	BeginRound(ctx context.Context, forgeURL string) error
}

type remotes interface {
	RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
}

const noForgeText = "no supported forge recognizes the project's remote"

// rounds runs the observation rounds of every project.
type rounds struct {
	store   Store
	remotes remotes
	forges  []forge.Forge
	tokens  Tokens
	changes changeseq.Seq
	clock   clock.Clock
}

// outcome is a recorded round and the URL of the project's forge, empty when
// no forge recognized the remote.
type outcome struct {
	round    external.Round
	forgeURL string
}

// run observes project once in a tenant context and records the round. Forge
// failures are recorded in the round; a store failure, or ctx ending, is
// returned and the round is not recorded.
func (r rounds) run(ctx context.Context, project ids.ProjectID) (outcome, error) {
	out := outcome{round: external.Round{Started: clock.NowUTC(r.clock)}}
	remote, err := r.remotes.RemoteURL(ctx, nil, project)
	if err != nil {
		return outcome{}, fmt.Errorf("remote of %s: %w", project, err)
	}
	f, repo, ok := r.recognize(remote)
	if !ok {
		out.round.Failure = &external.RoundFailure{Cause: external.CauseOther, Text: noForgeText}
	} else {
		out.forgeURL = f.URL()
		err := r.observe(ctx, project, f, repo)
		var stored storeError
		switch {
		case errors.As(err, &stored):
			return outcome{}, fmt.Errorf("observe %s: %w", project, stored.err)
		case err != nil:
			out.round.Failure = roundFailure(err, f.TokenPatterns())
		default:
			out.round.Succeeded = true
		}
	}
	if err := ctx.Err(); err != nil {
		return outcome{}, err
	}
	if err := r.store.SaveRound(ctx, project, out.round); err != nil {
		return outcome{}, fmt.Errorf("save round of %s: %w", project, err)
	}
	return out, nil
}

func (r rounds) recognize(remote string) (forge.Forge, forge.Repo, bool) {
	for _, f := range r.forges {
		if repo, ok := f.Recognize(remote); ok {
			return f, repo, true
		}
	}
	return nil, forge.Repo{}, false
}

// observe takes the token step and, when it passes, observes each kind of
// object. It returns the first store failure, as a storeError, or else the
// first forge failure.
func (r rounds) observe(ctx context.Context, project ids.ProjectID, f forge.Forge, repo forge.Repo) error {
	if err := r.tokens.BeginRound(ctx, f.URL()); err != nil {
		return err
	}
	k := kinds{store: r.store, reader: f, clock: r.clock, project: project, repo: repo}
	var storeErr, forgeErr error
	for _, kind := range []func(kinds, context.Context) (int, error){
		kinds.observeIssues, kinds.observeComments, kinds.observeBranches,
	} {
		n, err := kind(k, ctx)
		var stored storeError
		switch {
		case errors.As(err, &stored):
			if storeErr == nil {
				storeErr = stored
			}
		case err != nil:
			if forgeErr == nil {
				forgeErr = err
			}
		case n > 0:
			r.changes.Bump()
		}
	}
	if storeErr != nil {
		return storeErr
	}
	return forgeErr
}

func roundFailure(err error, tokens []*regexp.Regexp) *external.RoundFailure {
	rf := &external.RoundFailure{Cause: external.CauseOf(err), Text: err.Error()}
	for _, p := range tokens {
		rf.Text = p.ReplaceAllString(rf.Text, "")
	}
	var limited *external.RateLimitError
	if rf.Cause == external.CauseRateLimited && errors.As(err, &limited) {
		rf.ResumeAt = limited.ResumeAt
	}
	return rf
}

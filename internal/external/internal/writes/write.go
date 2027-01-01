package writes

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// step is a step a kind adds to the write path. done ends the write: the
// key's record becomes succeeded with out. An error ends the write with the
// key's record unchanged.
type step func(ctx context.Context, t target) (out forge.Outcome, done bool, err error)

// write is one write under an idempotency key.
type write struct {
	key     ids.IdempotencyKey
	project ids.ProjectID
	op      forge.Op
	// known, when set, runs after the key's record is looked up and before
	// the gate pre-check.
	known step
	// beforeSend, when set, runs once the gate admits writes and a sent
	// record of the key, if any, was found not to have taken effect, before
	// the forge is looked at ahead of the send.
	beforeSend step
}

// write performs w at most once per key: a key's first definite result is
// returned again, a send without result is verified before anything is sent
// again, and writes under one key are serialized. No error text contains a
// match of the forge's token patterns.
func (s *Service) write(ctx context.Context, w write) (forge.Outcome, error) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return forge.Outcome{}, errNoTenant
	}
	if err := validate(w.key, w.op); err != nil {
		return forge.Outcome{}, err
	}
	t, err := s.resolve(ctx, w.project)
	if err != nil {
		return forge.Outcome{}, err
	}
	unlock, err := s.locks.lock(ctx, lockNames(id, w.project, w.key, w.op)...)
	if err != nil {
		return forge.Outcome{}, err
	}
	defer unlock()
	out, err := s.writeLocked(ctx, t, w)
	return out, scrub(err, t.forge.TokenPatterns())
}

func (s *Service) writeLocked(ctx context.Context, t target, w write) (forge.Outcome, error) {
	rec := Record{Key: w.key, Project: w.project, Op: w.op, Digest: digest(w.project, w.op)}
	prev, found, err := s.store.Record(ctx, w.key)
	switch {
	case err != nil:
		return forge.Outcome{}, err
	case !found:
	case prev.Digest != rec.Digest:
		return forge.Outcome{}, fmt.Errorf("%w: key %s was used for other content", external.ErrMismatch, w.key)
	case prev.State == StateSucceeded:
		return prev.Outcome, nil
	case prev.State == StateFailed && retries(w.op.Kind):
		return forge.Outcome{}, notApplied(w.key)
	default:
		rec.Sent = prev.Sent
	}
	sent := found && prev.State == StateSent

	var (
		out  forge.Outcome
		done bool
	)
	if w.known != nil {
		if out, done, err = w.known(ctx, t); err != nil {
			return forge.Outcome{}, err
		}
		if done {
			return s.succeed(ctx, rec, out, sent)
		}
	}
	if st := s.gate.State(t.forge.URL()); st.Mode == forge.GatePaused {
		return forge.Outcome{}, &external.RateLimitError{ResumeAt: st.ResumeAt}
	}
	if sent {
		if out, done, err = s.verifySent(ctx, t, rec); done {
			return out, err
		}
	}
	if w.beforeSend != nil {
		if out, done, err = w.beforeSend(ctx, t); err != nil {
			return forge.Outcome{}, err
		}
		if done {
			return s.succeed(ctx, rec, out, sent)
		}
	}
	var reruns int
	if !sent {
		if out, done, reruns, err = s.look(ctx, t, rec); done {
			return out, err
		}
	}
	return s.send(ctx, t, rec, reruns, sent)
}

// verifySent looks at the forge for the send of the sent record rec. done is
// false only when the operation did not take effect and may be sent again.
func (s *Service) verifySent(ctx context.Context, t target, rec Record) (forge.Outcome, bool, error) {
	sent := rec.Sent
	v, err := t.forge.Verify(ctx, t.repo, rec.Op, &sent)
	switch {
	case errors.Is(err, external.ErrNotFound), errors.Is(err, external.ErrMismatch):
		return forge.Outcome{}, true, s.fail(ctx, t, rec, err, true)
	case err != nil:
		return forge.Outcome{}, true, unknown(err)
	case v.Applied:
		out, serr := s.succeed(ctx, rec, v.Outcome, true)
		return out, true, serr
	case retries(rec.Op.Kind):
		return forge.Outcome{}, true, s.fail(ctx, t, rec, notApplied(rec.Key), true)
	}
	return forge.Outcome{}, false, nil
}

// look reads the forge before a send of rec, which has no record or a failed
// one: for the kinds checked first, whether the required state is already
// there; for the retry kinds, whether any check is left to re-run and the
// current re-run count. done is true when the write ends without a send.
func (s *Service) look(ctx context.Context, t target, rec Record) (forge.Outcome, bool, int, error) {
	if !checkedFirst(rec.Op.Kind) && !retries(rec.Op.Kind) {
		return forge.Outcome{}, false, 0, nil
	}
	v, err := t.forge.Verify(ctx, t.repo, rec.Op, nil)
	switch {
	case err != nil:
		return forge.Outcome{}, true, 0, err
	case v.Applied:
		out, serr := s.succeed(ctx, rec, v.Outcome, false)
		return out, true, 0, serr
	case retries(rec.Op.Kind):
		return forge.Outcome{}, false, v.Reruns, nil
	}
	return forge.Outcome{}, false, 0, nil
}

// send commits rec as sent and then sends it once. A delete-branch the forge
// answers with not found has succeeded: the branch is absent.
func (s *Service) send(ctx context.Context, t target, rec Record, reruns int, sentStored bool) (forge.Outcome, error) {
	rec.State = StateSent
	rec.Sent = forge.Sent{At: clock.NowUTC(s.clock), Reruns: reruns}
	if err := s.commit(ctx, rec, sentStored); err != nil {
		return forge.Outcome{}, err
	}
	out, err := t.forge.Apply(ctx, t.repo, rec.Op)
	switch {
	case err == nil:
		return s.succeed(ctx, rec, out, true)
	case rec.Op.Kind == forge.OpDeleteBranch && external.CauseOf(err) == external.CauseNotFound:
		return s.succeed(ctx, rec, forge.Outcome{}, true)
	case notTakenEffect(err):
		return forge.Outcome{}, s.fail(ctx, t, rec, err, true)
	}
	return forge.Outcome{}, unknown(err)
}

// succeed records rec as succeeded with out and returns out.
func (s *Service) succeed(ctx context.Context, rec Record, out forge.Outcome, sentStored bool) (forge.Outcome, error) {
	rec.State = StateSucceeded
	rec.Outcome = out
	if err := s.commit(ctx, rec, sentStored); err != nil {
		return forge.Outcome{}, err
	}
	return out, nil
}

// fail records rec as failed with cause and returns cause.
func (s *Service) fail(ctx context.Context, t target, rec Record, cause error, sentStored bool) error {
	rec.State = StateFailed
	rec.Failure = external.CauseOf(cause)
	rec.Text = redact(cause.Error(), t.forge.TokenPatterns())
	if err := s.commit(ctx, rec, sentStored); err != nil {
		return err
	}
	return cause
}

// commit puts rec, with the item's issue row when rec is a succeeded
// open-issue. A failing Put leaves the stored record as it was; when that
// record is sent, sentStored is true and the error wraps external.ErrUnknown,
// so that the caller resubmits and the send is verified.
func (s *Service) commit(ctx context.Context, rec Record, sentStored bool) error {
	var issue *external.IssueState
	if rec.State == StateSucceeded && rec.Op.Kind == forge.OpOpenIssue {
		issue = &external.IssueState{Item: rec.Op.Item, Issue: rec.Outcome.Issue, Open: true}
	}
	err := s.store.Put(ctx, rec, issue)
	if err != nil && sentStored {
		return unknown(err)
	}
	return err
}

// validate checks the arguments of a write. Its errors wrap
// external.ErrInvalid.
func validate(key ids.IdempotencyKey, op forge.Op) error {
	if _, err := ids.ParseKey(string(key)); err != nil {
		return fmt.Errorf("%w: %w", external.ErrInvalid, err)
	}
	if err := op.Validate(); err != nil {
		return err
	}
	if op.Reason != "" && !op.Reason.Valid() {
		return fmt.Errorf("%w: close reason %q", external.ErrInvalid, op.Reason)
	}
	return nil
}

// checkedFirst reports whether the forge is looked at for the required state
// before an operation of kind k is sent.
func checkedFirst(k forge.OpKind) bool {
	switch k {
	case forge.OpCloseIssue, forge.OpReopenIssue, forge.OpLinkSubIssue, forge.OpUnlinkSubIssue,
		forge.OpCancelCheck, forge.OpCloseCheckRequest, forge.OpDeleteBranch, forge.OpFastForward:
		return true
	}
	return false
}

// retries reports whether kind k re-runs checks. A key of such a kind is
// sent at most once: a send that did not take effect is not sent again.
func retries(k forge.OpKind) bool {
	return k == forge.OpRetryCheck || k == forge.OpRetryBranchCheck
}

// notTakenEffect reports whether an error of Apply says that the operation
// did not take effect.
func notTakenEffect(err error) bool {
	if errors.Is(err, external.ErrUnknown) {
		return false
	}
	for _, s := range []error{
		external.ErrTokenInvalid, external.ErrRateLimited, external.ErrUnreachable,
		external.ErrRejected, external.ErrNotFound, external.ErrMismatch,
	} {
		if errors.Is(err, s) {
			return true
		}
	}
	return false
}

// unknown returns an error that matches external.ErrUnknown and no other
// sentinel, with err's text.
func unknown(err error) error {
	text := strings.TrimPrefix(err.Error(), external.ErrUnknown.Error()+": ")
	return fmt.Errorf("%w: %s", external.ErrUnknown, text)
}

func notApplied(key ids.IdempotencyKey) error {
	return fmt.Errorf("%w: the send under key %s did not take effect", external.ErrNotApplied, key)
}

// redact removes every match of pats from s.
func redact(s string, pats []*regexp.Regexp) string {
	for _, p := range pats {
		s = p.ReplaceAllString(s, "")
	}
	return s
}

// sentinels are the external sentinels a write may return.
var sentinels = []error{
	external.ErrInvalid, external.ErrProjectNotFound, external.ErrTokenInvalid,
	external.ErrRateLimited, external.ErrUnreachable, external.ErrUnknown,
	external.ErrNotFound, external.ErrRejected, external.ErrMismatch,
	external.ErrNotApplied,
}

// scrubbed replaces an error whose text held a token.
type scrubbed struct {
	text  string
	chain []error
}

// Error returns the text with the tokens removed.
func (e *scrubbed) Error() string { return e.text }

// Unwrap returns the sentinels the replaced error matched and token-free
// copies of its typed errors.
func (e *scrubbed) Unwrap() []error { return e.chain }

// scrub returns err with every match of pats removed from its text. An error
// whose text holds no match is returned as it is.
func scrub(err error, pats []*regexp.Regexp) error {
	if err == nil {
		return nil
	}
	orig := err.Error()
	text := redact(orig, pats)
	if text == orig {
		return err
	}
	e := &scrubbed{text: text}
	var te *external.TokenError
	if errors.As(err, &te) {
		e.chain = append(e.chain, &external.TokenError{Failure: te.Failure, Text: redact(te.Text, pats)})
	}
	var re *external.RejectedError
	if errors.As(err, &re) {
		e.chain = append(e.chain, &external.RejectedError{Text: redact(re.Text, pats)})
	}
	var rl *external.RateLimitError
	if errors.As(err, &rl) {
		e.chain = append(e.chain, rl)
	}
	for _, s := range sentinels {
		if errors.Is(err, s) {
			e.chain = append(e.chain, s)
		}
	}
	return e
}

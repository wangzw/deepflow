package assembly

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var _ port.External = (*externalAdapter)(nil)

// NewExternal returns the port.External over external's projects,
// observations, issues and materials.
func NewExternal(p external.Projects, o external.Observations, i external.Issues, m external.Materials) port.External {
	return &externalAdapter{projects: p, observations: o, issues: i, materials: m}
}

type externalAdapter struct {
	projects     external.Projects
	observations external.Observations
	issues       external.Issues
	materials    external.Materials
}

type externalEnum[P, E ~string] struct {
	name       string
	toExternal map[P]E
	toPort     map[E]P
}

func newExternalEnum[P, E ~string](name string, m map[P]E) externalEnum[P, E] {
	e := externalEnum[P, E]{name: name, toExternal: m, toPort: make(map[E]P, len(m))}
	for p, x := range m {
		e.toPort[x] = p
	}
	return e
}

var (
	externalChangeKinds = newExternalEnum("change kind", map[port.ExternalChangeKind]external.ChangeKind{
		port.ExternalChangeKindIssueCommented: external.ChangeIssueCommented,
		port.ExternalChangeKindIssueClosed:    external.ChangeIssueClosed,
		port.ExternalChangeKindIssueReopened:  external.ChangeIssueReopened,
		port.ExternalChangeKindBranchMoved:    external.ChangeBranchMoved,
		port.ExternalChangeKindTokenInvalid:   external.ChangeTokenInvalid,
		port.ExternalChangeKindTokenRestored:  external.ChangeTokenRestored,
	})
	externalCloseReasons = newExternalEnum("close reason", map[port.CloseReason]external.CloseReason{
		port.CloseReasonCompleted:  external.CloseCompleted,
		port.CloseReasonNotPlanned: external.CloseNotPlanned,
	})
	externalTokenFailures = newExternalEnum("token failure", map[port.TokenFailure]external.TokenFailure{
		port.TokenFailureUnobtainable: external.TokenUnobtainable,
		port.TokenFailureRejected:     external.TokenRejected,
	})
	externalRefusals = newExternalEnum("refusal reason", map[port.RefusalReason]external.RefusalReason{
		port.RefusalReasonNotRepositoryRoot:    external.RefusedNotRepositoryRoot,
		port.RefusalReasonNoOrigin:             external.RefusedNoOrigin,
		port.RefusalReasonCredentialsInRemote:  external.RefusedCredentialsInRemote,
		port.RefusalReasonUnsupportedForge:     external.RefusedUnsupportedForge,
		port.RefusalReasonShallowClone:         external.RefusedShallowClone,
		port.RefusalReasonTokenUnobtainable:    external.RefusedTokenUnobtainable,
		port.RefusalReasonRepositoryUnreadable: external.RefusedRepositoryUnreadable,
		port.RefusalReasonDirectoryMismatch:    external.RefusedDirectoryMismatch,
		port.RefusalReasonCredentialUpdate:     external.RefusedCredentialUpdate,
		port.RefusalReasonDirectoryOverlap:     external.RefusedDirectoryOverlap,
		port.RefusalReasonOutsideProjectRoots:  external.RefusedOutsideProjectRoots,
	})
)

func toExternalValue[P, E ~string](e externalEnum[P, E], p P) (E, error) {
	x, ok := e.toExternal[p]
	if !ok {
		return "", fmt.Errorf("%w: %s", port.ErrInvalidRequest, e.name)
	}
	return x, nil
}

// externalConv converts external's values to the port's and keeps the first
// value the port has no counterpart for.
type externalConv struct{ err error }

func (c *externalConv) fail(name, value string) {
	if c.err == nil {
		c.err = fmt.Errorf("flow external adapter: external returned an unknown %s %q", name, value)
	}
}

func toPortExternalValue[P, E ~string](c *externalConv, e externalEnum[P, E], x E) P {
	p, ok := e.toPort[x]
	if !ok {
		c.fail(e.name, string(x))
	}
	return p
}

// toPortOptional converts a value that is empty when the change kind does not
// set it.
func toPortOptional[P, E ~string](c *externalConv, e externalEnum[P, E], x E) P {
	if x == "" {
		return ""
	}
	return toPortExternalValue(c, e, x)
}

var externalErrors = []struct{ external, port error }{
	{external.ErrInvalid, port.ErrInvalidRequest},
	{external.ErrProjectNotFound, port.ErrProjectNotFound},
	{external.ErrRegistrationRefused, port.ErrRegistrationRefused},
	{external.ErrTokenInvalid, port.ErrTokenInvalid},
	{external.ErrRateLimited, port.ErrRateLimited},
	{external.ErrUnreachable, port.ErrUnreachable},
	{external.ErrUnknown, port.ErrUnknownResult},
	{external.ErrNotFound, port.ErrIssueNotFound},
	{external.ErrRejected, port.ErrRejected},
	{external.ErrMismatch, port.ErrMismatch},
}

// externalError has a text of its own, none of external's, and matches each
// of errs with errors.Is and errors.As.
type externalError struct {
	text string
	errs []error
}

func (e *externalError) Error() string { return e.text }

func (e *externalError) Unwrap() []error { return e.errs }

// externalErr returns the error err of external's operation op as the port's
// error of the same meaning, a refused registration with the port's error for
// its cause as well, or as a failure of op; err stays in the chain.
func externalErr(op string, err error) error {
	if err == nil {
		return nil
	}
	e := externalPortErr(op, err)
	if e == nil {
		return &externalError{text: "external " + op + " failed", errs: []error{err}}
	}
	var registration *external.RegistrationError
	if errors.As(err, &registration) {
		if cause := externalPortErr(op, registration.Cause); cause != nil {
			e.errs = append(e.errs, cause.errs...)
		}
	}
	e.errs = append(e.errs, err)
	return e
}

// externalPortErr returns the port's error of the same meaning as err, without
// err in its chain, or nil when the port has none.
func externalPortErr(op string, err error) *externalError {
	if typed := externalTypedErr(err); typed != nil {
		return &externalError{text: typed.Error(), errs: []error{typed}}
	}
	for _, m := range externalErrors {
		if errors.Is(err, m.external) {
			return &externalError{text: "external " + op + ": " + m.port.Error(), errs: []error{m.port}}
		}
	}
	return nil
}

// externalTypedErr returns the port's error for one of external's errors
// that carry fields, or nil when err is none of them or a reason has no
// counterpart.
func externalTypedErr(err error) error {
	var registration *external.RegistrationError
	var token *external.TokenError
	var rate *external.RateLimitError
	var rejected *external.RejectedError
	switch {
	case errors.As(err, &registration):
		if reason, ok := externalRefusals.toPort[registration.Reason]; ok {
			return &port.RegistrationError{Reason: reason, Text: registration.Text}
		}
	case errors.As(err, &token):
		if failure, ok := externalTokenFailures.toPort[token.Failure]; ok {
			return &port.TokenError{Failure: failure, Text: token.Text}
		}
	case errors.As(err, &rate):
		return &port.RateLimitError{ResumeAt: rate.ResumeAt}
	case errors.As(err, &rejected):
		return &port.RejectedError{Text: rejected.Text}
	}
	return nil
}

func toExternalRef(r port.IssueRef) external.IssueRef {
	return external.IssueRef{Ref: r.Ref, URL: r.URL}
}

func toPortRef(r external.IssueRef) port.IssueRef { return port.IssueRef{Ref: r.Ref, URL: r.URL} }

func (a *externalAdapter) Register(ctx context.Context, dir string) (port.Registration, error) {
	r, err := a.projects.Register(ctx, dir)
	if err != nil {
		return port.Registration{}, externalErr("register", err)
	}
	return port.Registration{
		Project: r.Project, Name: r.Name, RemoteURL: r.RemoteURL, DefaultBranch: r.DefaultBranch, New: r.New,
	}, nil
}

func (a *externalAdapter) Confirm(ctx context.Context, project ids.ProjectID) error {
	return externalErr("confirm", a.projects.Confirm(ctx, project))
}

func (a *externalAdapter) Withdraw(ctx context.Context, project ids.ProjectID) error {
	return externalErr("withdraw", a.projects.Withdraw(ctx, project))
}

func (a *externalAdapter) SetObservation(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	return externalErr("set observation", a.projects.SetObservation(ctx, project, interval))
}

func (a *externalAdapter) Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error) {
	p, err := a.projects.Project(ctx, tx, project)
	if err != nil {
		return port.ProjectInfo{}, externalErr("project", err)
	}
	return port.ProjectInfo{
		ID: p.ID, Name: p.Name, Root: p.Root, MemoryDir: p.MemoryDir, DefaultBranch: p.DefaultBranch, Pending: p.Pending,
	}, nil
}

func (a *externalAdapter) RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error) {
	url, err := a.materials.RemoteURL(ctx, tx, project)
	if err != nil {
		return "", externalErr("remote url", err)
	}
	return url, nil
}

func (a *externalAdapter) ChangesAppended() changeseq.Waiter { return a.observations.ChangesAppended() }

func (a *externalAdapter) Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.ExternalChange, error) {
	cs, err := a.observations.Changes(ctx, tx, project, after, limit)
	if err != nil {
		return nil, externalErr("changes", err)
	}
	var c externalConv
	out := make([]port.ExternalChange, len(cs))
	for i, x := range cs {
		out[i] = port.ExternalChange{
			Number:       x.Number,
			Project:      x.Project,
			Kind:         toPortExternalValue(&c, externalChangeKinds, x.Kind),
			At:           x.At,
			Issue:        toPortRef(x.Issue),
			CloseReason:  toPortOptional(&c, externalCloseReasons, x.CloseReason),
			Branch:       x.Branch,
			OldHead:      x.OldHead,
			NewHead:      x.NewHead,
			BranchGone:   x.BranchGone,
			TokenFailure: toPortOptional(&c, externalTokenFailures, x.TokenFailure),
		}
		if x.Comment != nil {
			out[i].Comment = &port.Comment{ID: x.Comment.ID, URL: x.Comment.URL, Author: x.Comment.Author, At: x.Comment.At}
		}
	}
	if c.err != nil {
		return nil, c.err
	}
	return out, nil
}

func (a *externalAdapter) IssueStates(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.IssueState, error) {
	s, err := a.observations.State(ctx, tx, project)
	if err != nil {
		return nil, externalErr("issue states", err)
	}
	out := make([]port.IssueState, len(s.Issues))
	for i, x := range s.Issues {
		out[i] = port.IssueState{Item: x.Item, Issue: toPortRef(x.Issue), Open: x.Open}
	}
	return out, nil
}

func (a *externalAdapter) OpenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, item ids.ItemID, title, body string) (port.IssueRef, error) {
	ref, err := a.issues.OpenIssue(ctx, key, project, item, title, body)
	if err != nil {
		return port.IssueRef{}, externalErr("open issue", err)
	}
	return toPortRef(ref), nil
}

func (a *externalAdapter) CloseIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue port.IssueRef, reason port.CloseReason) error {
	r, err := toExternalValue(externalCloseReasons, reason)
	if err != nil {
		return err
	}
	return externalErr("close issue", a.issues.CloseIssue(ctx, key, project, toExternalRef(issue), r))
}

func (a *externalAdapter) ReopenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue port.IssueRef) error {
	return externalErr("reopen issue", a.issues.ReopenIssue(ctx, key, project, toExternalRef(issue)))
}

func (a *externalAdapter) LinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child port.IssueRef) error {
	return externalErr("link sub-issue", a.issues.LinkSubIssue(ctx, key, project, toExternalRef(parent), toExternalRef(child)))
}

func (a *externalAdapter) UnlinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child port.IssueRef) error {
	return externalErr("unlink sub-issue", a.issues.UnlinkSubIssue(ctx, key, project, toExternalRef(parent), toExternalRef(child)))
}

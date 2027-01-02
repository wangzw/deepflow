package executor

import (
	"context"
	"errors"
	"log/slog"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

var (
	failureClasses = map[train.FailureClass]core.FailureClass{
		train.FailureTestOrCode: core.FailureTestOrCode, train.FailureCancelled: core.FailureCancelled,
		train.FailureTimeout: core.FailureTimeout, train.FailureNotStarted: core.FailureNotStarted,
	}
	fastForwardOutcomes = map[port.FastForwardResult]core.FastForwardOutcome{
		port.FastForwardDone: core.FastForwardSucceeded, port.FastForwardTipMoved: core.FastForwardTipMoved,
		port.FastForwardProtected: core.FastForwardProtected, port.FastForwardUnknown: core.FastForwardUnknown,
	}
	undecodable = failure{class: train.BlockedOther, lastError: "the payload of the action does not decode"}
	moved       = failure{class: train.BlockedOther, lastError: "the target branch moved while its commits were read"}
)

// platformHandlers returns the handlers of the actions on the code hosting platform by action kind.
func (e *Executor) platformHandlers() map[train.ActionKind]handler {
	return map[train.ActionKind]handler{
		train.ActionStartCheck:     onPlatform(e, e.startCheck),
		train.ActionReadConclusion: onPlatform(e, e.readConclusion),
		train.ActionRetryCheck: onPlatform(e, func(ctx context.Context, r store.ActionRecord, p requestPayload) result {
			err := e.external.RetryCheck(ctx, r.Project, checkRequest(p.Request), platformKey(r))
			return retried(err, core.CheckRetried{Key: core.ActionKey(r.Key)})
		}),
		train.ActionRetryTipCheck: onPlatform(e, func(ctx context.Context, r store.ActionRecord, p retryTipPayload) result {
			return retried(e.external.RetryTipCheck(ctx, r.Project, string(p.Target), train.Commit(p.Tip), platformKey(r)), nil)
		}),
		train.ActionCancelCheck: onPlatform(e, func(ctx context.Context, r store.ActionRecord, p requestPayload) result {
			return cleaned(e.external.CancelCheck(ctx, r.Project, checkRequest(p.Request), platformKey(r)))
		}),
		train.ActionCloseCheckRequest: onPlatform(e, func(ctx context.Context, r store.ActionRecord, p requestPayload) result {
			return cleaned(e.external.CloseCheckRequest(ctx, r.Project, checkRequest(p.Request), platformKey(r)))
		}),
		train.ActionDeleteBranch: onPlatform(e, func(ctx context.Context, r store.ActionRecord, p branchPayload) result {
			return cleaned(e.external.DeleteBranch(ctx, r.Project, string(p.Branch), platformKey(r)))
		}),
		train.ActionFastForward:   onPlatform(e, e.fastForward),
		train.ActionCheckContains: onPlatform(e, e.checkContains),
		train.ActionReadTip:       onPlatform(e, e.observe),
		train.ActionCheckLanded:   onPlatform(e, e.checkLanded),
	}
}

// onPlatform returns the handler that runs a try of an action whose payload is a P with run. It calls started at
// once; a payload that does not decode is a defect, logged at error, that keeps the record running.
func onPlatform[P any](e *Executor, run func(ctx context.Context, r store.ActionRecord, p P) result) handler {
	return func(ctx context.Context, r store.ActionRecord, started func()) result {
		started()
		var p P
		if decodePayload(r, &p) != nil {
			e.logStep(ctx, slog.LevelError, "action payload invalid", r, slog.String("error_class", "invalid"))
			f := undecodable
			return result{outcome: outcome{failure: &f}}
		}
		return run(ctx, r, p)
	}
}

// callFailed returns the result of a try that err ended, naming call as the failing call when the action makes
// calls of several kinds.
func callFailed(err error, call train.ActionKind) result {
	f := classify(err)
	f.call = call
	return result{outcome: outcome{failure: &f}}
}

// retried returns the result of a retry of checks that ended in err: in when the retry took effect or left nothing
// to re-run, a renewal under a new platform key when the platform did not apply it, the failure otherwise.
func retried(err error, in core.Input) result {
	switch {
	case err == nil:
		return result{input: in}
	case errors.Is(err, port.ErrNotApplied):
		return result{reissue: true}
	}
	return callFailed(err, "")
}

// cleaned returns the result of a cancel, close or delete that ended in err; an object already gone counts as done.
func cleaned(err error) result {
	if err == nil || errors.Is(err, port.ErrNotFound) {
		return result{}
	}
	return callFailed(err, "")
}

func checkRequest(ref core.CheckRequestRef) train.CheckRequestRef {
	return train.CheckRequestRef{Ref: string(ref)}
}

func (e *Executor) startCheck(ctx context.Context, r store.ActionRecord, p startCheckPayload) result {
	ref, err := e.external.StartCheck(ctx, port.StartCheckRequest{
		Project: r.Project, Branch: string(p.Branch), Tip: train.Commit(p.Tip), Target: r.Target, Key: platformKey(r),
	})
	if err != nil {
		return callFailed(err, "")
	}
	return result{input: core.CheckStartDone{Key: core.ActionKey(r.Key), Request: core.CheckRequestRef(ref.Ref), Link: ref.Link}}
}

// readConclusion runs a try of r, a read of a segment's conclusion at the segment's tip on r's target. A request
// neither open nor closed by the train was closed outside it; a state the port does not define reads as pending.
func (e *Executor) readConclusion(ctx context.Context, r store.ActionRecord, p conclusionPayload) result {
	c, err := e.external.SegmentConclusion(ctx, r.Project, checkRequest(p.Request), train.Commit(p.Tip), r.Target)
	if err != nil {
		return callFailed(err, "")
	}
	key, checks, closed := core.ActionKey(r.Key), coreChecks(c.Runs), !c.RequestOpen && !c.ClosedByTrain
	switch {
	case closed || c.State == port.ConclusionFailed:
		return result{input: core.CheckFailed{
			Key: key, Failures: coreFailures(c.Failures), ChangedFiles: p.ChangedFiles, Checks: checks, RequestClosed: closed,
		}}
	case c.State == port.ConclusionPassed:
		return result{input: core.CheckConcluded{Key: key, Conclusion: core.ConclusionPassed, Checks: checks}}
	}
	return result{input: core.CheckConcluded{Key: key, Conclusion: core.ConclusionPending}}
}

func coreChecks(runs []train.CheckRun) []core.Check {
	var checks []core.Check
	for _, c := range runs {
		checks = append(checks, core.Check{Ref: core.CheckRef(c.Name), Link: c.Link, Started: c.StartedAt, Finished: c.EndedAt})
	}
	return checks
}

// coreFailures returns fs as the core's failed items; a class the conversion does not know becomes no class.
func coreFailures(fs []train.FailedCheck) []core.CheckFailure {
	var failures []core.CheckFailure
	for _, f := range fs {
		failures = append(failures, core.CheckFailure{
			Check: f.Name, Test: f.Test, Link: f.Link, Class: failureClasses[f.Class], Retryable: f.Retryable,
			Files: f.Files, FilesKnown: f.FilesKnown,
		})
	}
	return failures
}

// fastForward runs a try of r. A try after one that may have reached the platform without its outcome recorded,
// because the service stopped during the call or the outcome could not be delivered, answers unknown without
// calling, so that the next observation of the target branch settles it; otherwise r records that a call is under
// way before it is sent. A result the port does not define, and ErrUnknownResult, are unknown; other errors keep r
// running.
func (e *Executor) fastForward(ctx context.Context, r store.ActionRecord, p fastForwardPayload) result {
	in := core.FastForwardDone{Key: core.ActionKey(r.Key), Outcome: core.FastForwardUnknown}
	if r.Step != "" || r.LastError == unrecorded.lastError {
		return result{input: in}
	}
	if err := e.progress(ctx, r, "", "running"); err != nil {
		return callFailed(err, "")
	}
	got, err := e.external.FastForward(ctx, port.FastForwardRequest{
		Project: r.Project, Target: string(p.Target), From: train.Commit(p.From), To: train.Commit(p.To), Key: platformKey(r),
	})
	switch o, known := fastForwardOutcomes[got]; {
	case err == nil && known:
		in.Outcome = o
	case err != nil && !errors.Is(err, port.ErrUnknownResult):
		return callFailed(err, "")
	}
	return result{input: in}
}

// checkContains runs a try of r: which of its commits the target branch contains, read between two reads of the
// branch's tip that agree. A tip that moved between them keeps r running, to read again; a missing branch contains
// nothing and has no tip.
func (e *Executor) checkContains(ctx context.Context, r store.ActionRecord, p containsPayload) result {
	in := core.ContainsChecked{Key: core.ActionKey(r.Key)}
	before, err := e.external.BranchTip(ctx, r.Project, string(p.Target))
	switch {
	case err != nil:
		return callFailed(err, "")
	case !before.Exists:
		return result{input: in}
	}
	for _, c := range p.Commits {
		on, containsErr := e.external.ContainsCommit(ctx, r.Project, string(p.Target), train.Commit(c))
		if containsErr != nil {
			return callFailed(containsErr, "")
		}
		if on {
			in.On = append(in.On, c)
		}
	}
	after, err := e.external.BranchTip(ctx, r.Project, string(p.Target))
	if err != nil {
		return callFailed(err, "")
	}
	if after != before {
		f := moved
		return result{outcome: outcome{failure: &f}}
	}
	in.Tip = core.CommitRef(before.Commit)
	return result{input: in}
}

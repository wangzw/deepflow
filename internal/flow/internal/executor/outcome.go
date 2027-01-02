package executor

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// The classes of a handler defect.
const (
	defectInvalidOutcome = "invalid-outcome"
	defectHandlerError   = "handler-error"
	defectPanic          = "panic"
	defectNoHandler      = "no-handler"
	defectResultTaken    = "duplicate-input"
)

// errResultTaken is returned when the result input of two consecutive tries
// of an action already exists; the execution is tried again later.
var errResultTaken = errors.New("flow executor: the result inputs of an action are taken")

const maxLastError = 512

// defectOutcome is the outcome recorded for a handler defect of class: a
// counted failure whose Detail is a fixed text naming the class.
func defectOutcome(class string) core.ActionOutcome {
	return core.ActionOutcome{Status: core.StatusFailed, Detail: "handler defect: " + class}
}

// checkOutcome returns the outcome to record for what the handler of kind
// returned, and the defect class, empty when there is none. A returned error
// is handler-error. An outcome is invalid-outcome when its status is not one
// a handler may return (retry-limit and not-executed are the executor's),
// when Uncounted is set on a status other than failed or for a kind whose
// count does not depend on the cause, when NothingStarted is set on a status
// other than failed, when Data is set and is not JSON, or when Cause is set
// and is not valid key text.
func checkOutcome(kind core.ActionKind, o core.ActionOutcome, err error) (core.ActionOutcome, string) {
	if err != nil {
		return defectOutcome(defectHandlerError), defectHandlerError
	}
	var valid bool
	switch o.Status {
	case core.StatusDone, core.StatusFailed, core.StatusNoSandboxPlace,
		core.StatusSandboxBackendUnreachable, core.StatusCredentialsMissing, core.StatusStartUnknown:
		valid = (!o.Uncounted || (o.Status == core.StatusFailed && kind.Props().RetriesByCause)) &&
			(!o.NothingStarted || o.Status == core.StatusFailed)
	}
	if valid && len(o.Data) > 0 {
		valid = json.Valid(o.Data)
	}
	if valid && o.Cause != "" {
		_, err := ids.ParseKey(o.Cause)
		valid = err == nil
	}
	if !valid {
		return defectOutcome(defectInvalidOutcome), defectInvalidOutcome
	}
	return o, ""
}

// endsExecution reports whether an action whose latest outcome has status s
// is no longer executed automatically (design-flow "核心数据结构", row 动作记录;
// "各状态通用的规定", row 重试到上限).
func endsExecution(s core.ActionStatus) bool {
	return s == core.StatusDone || s == core.StatusNotExecuted || s == core.StatusRetryLimit
}

// backoff gives the interval before an unfinished action is tried again: min
// after its first step, doubled with each further one, at most max. A step
// is a counted failure since the last restart or an outcome that is not a
// failure.
type backoff struct {
	min, max time.Duration
}

func (b backoff) after(steps int) time.Duration {
	d := b.min
	for i := 1; i < steps; i++ {
		if d >= b.max/2 {
			return b.max
		}
		d *= 2
	}
	return min(d, b.max)
}

// applyOutcome records the outcome o of r's execution at now, limit being the
// project's retry limit, and returns the record and the outcome as recorded
// (design-flow "错误与失败语义"). A failure adds to Failures, to
// StartedFailures unless it started nothing, and to Counted unless
// uncounted; a counted failure that takes Counted over limit is recorded as
// retry-limit. The waits change no count. FinishedAt stays unset: the record
// is finished when the engine reads the result (design-flow "处理一条输入").
func applyOutcome(r store.Action, o core.ActionOutcome, now time.Time, limit int, b backoff) (store.Action, core.ActionOutcome) {
	r.Tries++
	if o.Status == core.StatusFailed {
		r.Failures++
		if !o.NothingStarted {
			r.StartedFailures++
		}
		if !o.Uncounted {
			r.Counted++
			if r.Counted > limit {
				o.Status = core.StatusRetryLimit
			}
		}
	}
	if r.FirstFailureAt == nil && o.Status != core.StatusDone && o.Status != core.StatusNotExecuted {
		r.FirstFailureAt = &now
	}
	r.Status = string(o.Status)
	r.LastError = lastError(o.Detail)
	r.Cause = o.Cause
	r.Result = o.Data
	r.StartedAt = nil
	switch next := o.RetryAt; {
	case endsExecution(o.Status):
		r.NextTryAt = nil
	case next.After(now):
		r.NextTryAt = &next
	default:
		next = now.Add(b.after(r.Counted + r.Tries - r.Failures))
		r.NextTryAt = &next
	}
	return r, o
}

var lineBreaks = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ")

// lastError is detail on one line, line breaks replaced by spaces, cut to at
// most 512 bytes at a character boundary.
func lastError(detail string) string {
	s := lineBreaks.Replace(detail)
	if len(s) <= maxLastError {
		return s
	}
	cut := maxLastError
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// resultInput is the action-result input of the outcome o recorded on r at
// now; r carries the new Tries. Its payload is the JSON of
// core.ActionResultInput.
func resultInput(r store.Action, o core.ActionOutcome, now time.Time) (store.Input, error) {
	p := core.ActionResultInput{
		Action: core.ActionRef{
			Kind:   core.ActionKind(r.Kind),
			Key:    r.Key,
			Object: core.ObjectRef{Kind: core.ObjectKind(r.Object.Kind), ID: r.Object.ID},
		},
		Outcome: o,
		Try:     r.Tries,
	}
	payload, err := json.Marshal(p)
	if err != nil {
		return store.Input{}, err
	}
	return store.Input{
		Project:  r.Project,
		Kind:     string(core.InputActionResult),
		Identity: p.Identity(),
		Payload:  payload,
		At:       now,
	}, nil
}

// reachedNothing reports whether o, as recorded, ended its execution before
// the downstream call: a wait for a place, the backend or a credential, or a
// failure that started nothing, also when recorded as retry-limit. A start
// whose result is unknown is not one: the call was sent.
func reachedNothing(o core.ActionOutcome) bool {
	switch o.Status {
	case core.StatusNoSandboxPlace, core.StatusSandboxBackendUnreachable, core.StatusCredentialsMissing:
		return true
	}
	return o.NothingStarted
}

// isResend reports whether executing r now resends an execution whose end is
// not known: one under way at a crash, or one whose start is unknown. Such an
// execution is not re-checked (design-flow "处理一条输入").
func isResend(r store.Action) bool {
	return r.StartedAt != nil || r.Status == string(core.StatusStartUnknown)
}

// retryLimit returns the retry limit of project's actions: ActionRetries of
// project's policy among policies, and def for a project without a policy
// and for a service-level action. It returns def and the decoding error when
// the policy's document does not decode.
func retryLimit(project ids.ProjectID, policies []store.Policy, def int) (int, error) {
	if project == "" {
		return def, nil
	}
	for _, p := range policies {
		if p.Project != project {
			continue
		}
		var pol flow.Policy
		if err := json.Unmarshal(p.Document, &pol); err != nil {
			return def, err
		}
		return pol.Loops.ActionRetries, nil
	}
	return def, nil
}

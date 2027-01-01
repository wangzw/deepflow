package sessions

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// ErrInvalid is matched by the error of New for an invalid Config, of Handler
// for a kind without a start handler, and of Start for a brief that does not
// fit its action.
var ErrInvalid = errors.New("sessions: invalid")

// newSessionKey is appended to the execution key of a resume whose session
// has ended, to start a new session in its place.
const newSessionKey = "/new"

// Config is what a Starter uses. Agent, Clock and Recheck are required.
type Config struct {
	// Agent starts and resumes the sessions.
	Agent port.Agent
	// Clock gives the time a resume after a model server error waits for.
	Clock clock.Clock
	// RetryMin and RetryMax are the executor's backoff bounds: a resume after
	// n model server errors in a row waits RetryMin·2^(n−1), at most
	// RetryMax, from the end of the last one. RetryMin must be positive and
	// RetryMax at least RetryMin.
	RetryMin, RetryMax time.Duration
	// Recheck says whether a start action is still due on a snapshot; every
	// start handler's Recheck returns it.
	Recheck func(*core.Snapshot, core.Action) (bool, error)
}

// Starter starts and resumes the sessions of the start kinds and of the fix
// check. It is safe for concurrent use.
type Starter struct {
	cfg Config
}

// New returns a Starter, or an error wrapping ErrInvalid that names each
// required field left nil, a RetryMin that is not positive and a RetryMax
// below RetryMin.
func New(cfg Config) (*Starter, error) {
	var problems []string
	for _, c := range []struct {
		bad  bool
		text string
	}{
		{cfg.Agent == nil, "Agent is nil"},
		{cfg.Clock == nil, "Clock is nil"},
		{cfg.Recheck == nil, "Recheck is nil"},
		{cfg.RetryMin <= 0, "RetryMin is not positive"},
		{cfg.RetryMax < cfg.RetryMin, "RetryMax is below RetryMin"},
	} {
		if c.bad {
			problems = append(problems, c.text)
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%w config: %s", ErrInvalid, strings.Join(problems, "; "))
	}
	return &Starter{cfg: cfg}, nil
}

// Start starts the session of b for a, or resumes b.Session, under execKey,
// the key of this execution. With no outcome it returns the data of the done
// start; a non-nil outcome means no session run began and is the outcome of
// the execution. A resume whose session has ended starts a new session under
// execKey followed by "/new". An error is a defect: b does not fit a
// (wrapping ErrInvalid), or agent answered port.ErrKeyConflict,
// port.ErrInvalidRequest or port.ErrUnknownSession. Start calls agent with
// no transaction.
func (s *Starter) Start(ctx context.Context, a core.Action, execKey string, b core.SessionBrief) (core.SessionStarted, *core.ActionOutcome, error) {
	owner, err := ownerOf(a, b)
	if err != nil {
		return core.SessionStarted{}, nil, err
	}
	if b.Session == "" {
		return s.startNew(ctx, execKey, owner, b, situation{})
	}
	runs, err := s.cfg.Agent.Runs(ctx, nil, port.RunQuery{Sessions: []ids.SessionID{b.Session}})
	if err != nil {
		return core.SessionStarted{}, classified(core.StatusFailed, "reading the session's runs failed", err), nil
	}
	runs = endedNewestFirst(runs)
	if o := s.serverErrorWait(runs); o != nil {
		return core.SessionStarted{}, o, nil
	}
	var last *port.Outcome
	if len(runs) > 0 {
		last = runs[0].Outcome
	}
	got, err := s.cfg.Agent.Resume(ctx, port.ResumeSession{
		Key: ids.IdempotencyKey(execKey), Session: b.Session, Message: message(b, situation{last: last}),
		AllowedKinds: allowedKinds(b), EndedArchitect: b.EndedArchitect,
	})
	if isDefect(err) || !errors.Is(err, port.ErrSessionEnded) {
		return answer(b, got, err)
	}
	return s.startNew(ctx, execKey+newSessionKey, owner, b, situation{sessionEnded: true})
}

func (s *Starter) startNew(ctx context.Context, key string, owner port.Owner, b core.SessionBrief, sit situation) (core.SessionStarted, *core.ActionOutcome, error) {
	got, err := s.cfg.Agent.Start(ctx, port.StartSession{
		Key: ids.IdempotencyKey(key), Kind: b.Purpose.Role(), Owner: owner,
		Message: message(b, sit), AllowedKinds: allowedKinds(b),
	})
	return answer(b, got, err)
}

// ownerOf returns the owner of the session a starts, or an error wrapping
// ErrInvalid when a or b is not valid or b's purpose is not started by a.
func ownerOf(a core.Action, b core.SessionBrief) (port.Owner, error) {
	if err := a.Validate(); err != nil {
		return port.Owner{}, fmt.Errorf("%w action: %w", ErrInvalid, err)
	}
	if err := b.Validate(); err != nil {
		return port.Owner{}, fmt.Errorf("%w brief: %w", ErrInvalid, err)
	}
	if want := b.Purpose.StartKind(); want != a.Kind {
		return port.Owner{}, fmt.Errorf("%w brief: purpose %s is started by %s, not %s", ErrInvalid, b.Purpose, want, a.Kind)
	}
	o := port.Owner{Project: a.Project}
	switch a.Object.Kind {
	case core.ObjectUnit:
		o.Item = ids.ItemID(a.Object.ID)
		if b.Purpose.Role() == port.SessionKindReviewer {
			o.Submission = b.Submission
		}
	case core.ObjectTask:
		o.Item = ids.ItemID(a.Object.ID)
	case core.ObjectReport:
		o.Report = ids.ReportID(a.Object.ID)
	case core.ObjectProject:
	default:
		return port.Owner{}, fmt.Errorf("%w action: a %s owns no session", ErrInvalid, a.Object.Kind)
	}
	return o, nil
}

func allowedKinds(b core.SessionBrief) []string {
	var out []string
	for _, k := range core.AllowedKinds(b) {
		out = append(out, string(k))
	}
	return out
}

// endedNewestFirst returns the runs that ended with an outcome, the latest
// end first.
func endedNewestFirst(runs []port.RunInfo) []port.RunInfo {
	runs = slices.DeleteFunc(slices.Clone(runs), func(r port.RunInfo) bool { return r.EndedAt.IsZero() || r.Outcome == nil })
	slices.SortStableFunc(runs, func(x, y port.RunInfo) int { return y.EndedAt.Compare(x.EndedAt) })
	return runs
}

// serverErrorWait returns the outcome of a resume that must still wait after
// the model server errors ending runs, the newest first; nil when it need
// not wait.
func (s *Starter) serverErrorWait(runs []port.RunInfo) *core.ActionOutcome {
	n := 0
	for n < len(runs) && runs[n].Outcome.Kind == port.OutcomeServerError {
		n++
	}
	if n == 0 {
		return nil
	}
	d := s.cfg.RetryMin
	for i := 1; i < n; i++ {
		if d >= s.cfg.RetryMax/2 {
			d = s.cfg.RetryMax
			break
		}
		d *= 2
	}
	due := runs[0].EndedAt.Add(min(d, s.cfg.RetryMax))
	if !s.cfg.Clock.Now().Before(due) {
		return nil
	}
	return &core.ActionOutcome{
		Status: core.StatusFailed, Detail: "waiting after a model server error", RetryAt: due,
		Cause: causeModelServerError, Uncounted: true,
	}
}

var startKinds = []core.ActionKind{
	core.ActionStartEngineer, core.ActionStartReview, core.ActionStartArchitect,
	core.ActionStartDispatcher, core.ActionStartTriage,
}

// Handler returns the handler of k, one of the five kinds that start or
// resume a session, or an error wrapping ErrInvalid for any other kind,
// export-and-check-fix included. Its Recheck returns Config.Recheck; its
// Execute decodes the action's brief, calls Start and returns the outcome,
// or done with the start's data; a brief that does not decode is a defect.
func (s *Starter) Handler(k core.ActionKind) (core.Handler, error) {
	if !slices.Contains(startKinds, k) {
		return nil, fmt.Errorf("%w: no start handler for action kind %q", ErrInvalid, k)
	}
	return startHandler{s: s, kind: k}, nil
}

type startHandler struct {
	s    *Starter
	kind core.ActionKind
}

func (h startHandler) Kind() core.ActionKind { return h.kind }

func (h startHandler) Recheck(snap *core.Snapshot, a core.Action) (bool, error) {
	return h.s.cfg.Recheck(snap, a)
}

func (h startHandler) Execute(ctx context.Context, a core.Action, execKey string) (core.ActionOutcome, error) {
	b, err := core.DecodeSessionBrief(a)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("sessions: %w", err)
	}
	started, o, err := h.s.Start(ctx, a, execKey, b)
	switch {
	case err != nil:
		return core.ActionOutcome{}, err
	case o != nil:
		return *o, nil
	}
	data, err := core.EncodeSessionStarted(started)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("sessions: %w", err)
	}
	return core.ActionOutcome{Status: core.StatusDone, Data: data}, nil
}

package decidetest

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The budget classes of the adverse outcomes of SessionStarts and
// SessionRuns: a start without a sandbox place or whose result is unknown,
// and each way a run ends that is neither a valid result nor the stop it was
// asked for (design-flow "启动、恢复和结束会话", the outcome table).
const (
	ClassNoSandboxPlace     = "no-sandbox-place"
	ClassStartUnknown       = "start-unknown"
	ClassRunStopped         = "run-stopped"
	ClassRunNoResult        = "run-no-result"
	ClassRunInvalidResult   = "run-invalid-result"
	ClassRunLost            = "run-lost"
	ClassRunLostUnconfirmed = "run-lost-unconfirmed"
	ClassRunServerError     = "run-server-error"
	ClassRunLoginExpired    = "run-login-expired"
	ClassRunRateLimited     = "run-rate-limited"
)

// SessionStarts returns the models of the actions that start or resume a
// session (start-engineer, start-review, start-architect, start-dispatcher,
// start-triage), ask a run to stop (stop-run) and end a session
// (end-session).
//
// A start decodes its brief and begins a run with World.BeginRun: on the
// brief's session, or on a new session when the brief names none. The new
// session's identifier comes from the action's key and the execution's
// failures, the run's from the key, the session and the outcomes recorded
// before, so equal histories give equal identifiers and a run identifier
// names one session in every world (modelcheck.RunSessions), though one key
// may start a new session in one world and resume a session in another; a
// resend begins nothing, as agent returns the run it began. The start ends
// done, its data a core.SessionStarted with the session, the run and the
// brief's purpose, plan version and carried items; with no sandbox place,
// while its run has not ended, which ends the run as never started unless
// the execution is a resend, whose run goes on; or with its result unknown.
// Until it ends done or without a place other than on a resend, the session
// and run it began are kept in World.Env under "decidetest.start <key>". A
// collation's start also keeps there, under "decidetest.handed <run>" until
// the run ends, the members of the brief's batches as the start found them,
// which the start hands the session.
//
// stop-run ends done and marks the run as asked to stop, a run the world no
// longer holds left as it is. end-session ends done and ends the session, or
// fails with cause session-running while a run of the session has not
// ended.
func SessionStarts() map[core.ActionKind]modelcheck.ActionModel {
	start := modelcheck.ActionModel{Begin: beginStart, Outcomes: startOutcomes}
	return map[core.ActionKind]modelcheck.ActionModel{
		core.ActionStartEngineer: start, core.ActionStartReview: start, core.ActionStartArchitect: start,
		core.ActionStartDispatcher: start, core.ActionStartTriage: start,
		core.ActionStopRun:    {Outcomes: stopOutcomes},
		core.ActionEndSession: {Outcomes: endOutcomes},
	}
}

func startEnv(key ids.IdempotencyKey) string { return "decidetest.start " + string(key) }

// derived returns the identifier of what from key and n, canonical UUID text
// of a hash, so it is the same for the same arguments.
func derived[T ids.SessionID | ids.RunID](key ids.IdempotencyKey, what string, n int) T {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d", what, key, n))
	h := hex.EncodeToString(sum[:16])
	return T(h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:])
}

func beginStart(w *modelcheck.World, r modelcheck.ActionRecord) error {
	if r.Begun || r.Status == core.StatusStartUnknown {
		return nil
	}
	b, err := core.DecodeSessionBrief(r.Action)
	if err != nil {
		return err
	}
	of, _ := modelcheck.SessionOf(r.Action)
	session := b.Session
	if session == "" {
		session = derived[ids.SessionID](r.Action.Key, "session", r.Failures)
	}
	run := derived[ids.RunID](r.Action.Key, "run "+string(session), r.Tries)
	if err := w.BeginRun(session, of, run, b.Submission); err != nil {
		return err
	}
	if w.Env == nil {
		w.Env = map[string]string{}
	}
	w.Env[startEnv(r.Action.Key)] = string(session) + " " + string(run)
	if b.Purpose == core.PurposeDispatcherCollate {
		w.Env[handedEnv(run)] = encodeMembers(batchMembers(w.Snapshot, b.Batches))
	}
	return nil
}

// handedEnv is the entry of World.Env that keeps the members a collation's
// start handed its run, until the run ends.
func handedEnv(run ids.RunID) string { return "decidetest.handed " + string(run) }

// batchMembers returns the members of the batches of s numbered nos, in the
// order of nos.
func batchMembers(s *core.Snapshot, nos []int64) []flow.BatchUnit {
	var members []flow.BatchUnit
	for _, no := range nos {
		if i := slices.IndexFunc(s.ProjectView.Batches, func(b core.Batch) bool { return b.No == no }); i >= 0 {
			members = append(members, s.ProjectView.Batches[i].Members...)
		}
	}
	return members
}

func encodeMembers(members []flow.BatchUnit) string {
	parts := make([]string, len(members))
	for i, m := range members {
		parts[i] = string(m.Unit) + "@" + strconv.Itoa(m.Version)
	}
	return strings.Join(parts, " ")
}

// handedMembers returns the members the start of run handed it, none when
// the world keeps none for it.
func handedMembers(w *modelcheck.World, run ids.RunID) []flow.BatchUnit {
	var members []flow.BatchUnit
	for _, f := range strings.Fields(w.Env[handedEnv(run)]) {
		unit, version, _ := strings.Cut(f, "@")
		v, _ := strconv.Atoi(version)
		members = append(members, flow.BatchUnit{Unit: ids.ItemID(unit), Version: v})
	}
	return members
}

func startOutcomes(w *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
	key := r.Action.Key
	s, rid, ok := strings.Cut(w.Env[startEnv(key)], " ")
	session, run := ids.SessionID(s), ids.RunID(rid)
	b, err := core.DecodeSessionBrief(r.Action)
	var data json.RawMessage
	if err == nil {
		data, err = core.EncodeSessionStarted(core.SessionStarted{
			Session: session, Run: run, Purpose: b.Purpose, PlanVersion: b.PlanVersion, Carried: b.Carried,
		})
	}
	done := modelcheck.Outcome{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}, Effect: func(w *modelcheck.World) error {
		switch {
		case !ok:
			return fmt.Errorf("start %s began no run the model knows", key)
		case err != nil:
			return err
		}
		delete(w.Env, startEnv(key))
		return nil
	}}
	out := []modelcheck.Outcome{done}
	if a, known := w.Agent.Runs[run]; ok && known && a.Outcome == nil {
		unplaced := modelcheck.Outcome{
			Outcome: core.ActionOutcome{Status: core.StatusNoSandboxPlace, Detail: "no sandbox place"},
			Class:   ClassNoSandboxPlace,
		}
		if !r.Resend {
			unplaced.Effect = func(w *modelcheck.World) error {
				delete(w.Env, startEnv(key))
				return notStarted(w, session, run, port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedNoCapacity})
			}
		}
		out = append(out, unplaced)
	}
	unknown := core.ActionOutcome{Status: core.StatusStartUnknown, Detail: "start result unknown"}
	return append(out, modelcheck.Outcome{Outcome: unknown, Class: ClassStartUnknown})
}

// notStarted ends run as never started with o: agent records no run change
// for it, so no input follows, and the object no longer shows the run.
func notStarted(w *modelcheck.World, session ids.SessionID, run ids.RunID, o port.Outcome) error {
	delete(w.Env, handedEnv(run))
	of := w.Sessions[session]
	if w.Runs[of] == run {
		delete(w.Runs, of)
	}
	if _, err := w.EndRun(run, o); err != nil {
		return err
	}
	for s := range w.Runs {
		if s.Object == of.Object {
			return nil
		}
	}
	switch s, id := w.Snapshot, of.Object.ID; of.Object.Kind {
	case core.ObjectUnit:
		if u := s.Units[ids.ItemID(id)]; u != nil {
			u.Flow.Run = flow.RunNone
		}
	case core.ObjectTask:
		if t := s.Tasks[ids.ItemID(id)]; t != nil {
			t.Run = flow.RunNone
		}
	case core.ObjectReport:
		if r := s.Reports[ids.ReportID(id)]; r != nil {
			r.Run = flow.RunNone
		}
	}
	return nil
}

func stopOutcomes(_ *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
	p, err := core.DecodeStopRun(r.Action)
	return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone}, Effect: func(w *modelcheck.World) error {
		if _, ok := w.Agent.Runs[p.Run]; err != nil || !ok {
			return err
		}
		return w.StopAsked(p.Run)
	}}}
}

func endOutcomes(w *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
	session := ids.SessionID(r.Action.Object.ID)
	for _, run := range w.Agent.Sessions[session].Runs {
		if w.Agent.Runs[run].Outcome == nil {
			return []modelcheck.Outcome{{Outcome: core.ActionOutcome{
				Status: core.StatusFailed, Detail: "the session has a run in progress", Cause: "session-running",
			}}}
		}
	}
	return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone}, Effect: func(w *modelcheck.World) error {
		return w.EndSession(session)
	}}}
}

type runEnd struct {
	class   string
	outcome port.Outcome
	result  kinds.Result
}

// adverse are the adverse ends of a run not asked to stop, in the order of
// the outcome table.
var adverse = []runEnd{
	{ClassRunStopped, port.Outcome{Kind: port.OutcomeStopped}, nil},
	{ClassRunNoResult, port.Outcome{Kind: port.OutcomeNoResult}, nil},
	{ClassRunInvalidResult, port.Outcome{Kind: port.OutcomeInvalidResult}, nil},
	{ClassRunLost, port.Outcome{Kind: port.OutcomeLost}, nil},
	{ClassRunLostUnconfirmed, port.Outcome{Kind: port.OutcomeLost, NeverConfirmedStarted: true}, nil},
	{ClassRunServerError, port.Outcome{Kind: port.OutcomeServerError}, nil},
	{ClassRunLoginExpired, port.Outcome{Kind: port.OutcomeLoginExpired}, nil},
	{ClassRunRateLimited, port.Outcome{Kind: port.OutcomeRateLimited}, nil},
}

// SessionRuns returns the source of the ends of the runs in progress: for
// each run in World.Runs that agent's records hold and that has not ended,
// an event per outcome ending it with World.EndRun, whose input becomes
// pending. A run not asked to stop ends stopped, without a result, with an
// invalid result, lost, lost before confirming its start, with a server
// error, with its login expired or rate limited, each under its budget
// class, or with each valid result valid gives for its session as a normal
// event. A run asked to stop ends only stopped, as a normal event: without
// a result, or with each valid result where the processing line accepts a
// stopped outcome carrying one (core.Input.Validate). Each valid result
// carries its kind member.
func SessionRuns(valid func(w *modelcheck.World, s modelcheck.Session) []kinds.Result) modelcheck.Source {
	return sessionRuns(valid, nil)
}

// sessionRuns is SessionRuns whose events ending a run with a valid result
// then call given, when not nil, with the world and that result.
func sessionRuns(valid func(w *modelcheck.World, s modelcheck.Session) []kinds.Result, given func(w *modelcheck.World, res kinds.Result)) modelcheck.Source {
	return modelcheck.Source{Name: "session runs", Events: func(w *modelcheck.World) []modelcheck.Event {
		var out []modelcheck.Event
		for _, of := range slices.SortedFunc(maps.Keys(w.Runs), func(a, b modelcheck.Session) int {
			return cmp.Or(cmp.Compare(a.Role, b.Role), cmp.Compare(a.Object.Kind, b.Object.Kind), cmp.Compare(a.Object.ID, b.Object.ID))
		}) {
			id := w.Runs[of]
			r, ok := w.Agent.Runs[id]
			if !ok || r.Outcome != nil {
				continue
			}
			ends, kind := slices.Clone(adverse), port.OutcomeValidResult
			if r.StopAsked {
				ends, kind = []runEnd{{outcome: port.Outcome{Kind: port.OutcomeStopped}}}, port.OutcomeStopped
			}
			var results []kinds.Result
			if valid != nil {
				results = valid(w, of)
			}
			for _, res := range results {
				o := port.Outcome{Kind: kind, Result: &port.Result{Kind: string(res.ResultKind())}}
				p := core.RunInput{Run: id, Session: r.Session, Outcome: o, Result: res}
				in := core.Input{Kind: core.InputRunOutcome, Identity: p.Identity(), Project: w.Snapshot.Project, At: w.Snapshot.Now, Payload: p}
				if in.Validate() == nil {
					ends = append(ends, runEnd{outcome: o, result: res})
				}
			}
			for _, e := range ends {
				out = append(out, runEvent(id, e, given))
			}
		}
		return out
	}}
}

func runEvent(id ids.RunID, e runEnd, given func(*modelcheck.World, kinds.Result)) modelcheck.Event {
	label := fmt.Sprintf("run %s %s", id, e.outcome.Kind)
	switch {
	case e.result != nil:
		label += " " + string(e.result.ResultKind())
	case e.outcome.NeverConfirmedStarted:
		label += " unconfirmed"
	}
	return modelcheck.Event{Label: label, Class: e.class, Apply: func(w *modelcheck.World) ([]core.Input, error) {
		o := e.outcome
		if e.result != nil {
			raw, err := json.Marshal(e.result)
			if err != nil {
				return nil, fmt.Errorf("result of kind %s: %w", e.result.ResultKind(), err)
			}
			o.Result = &port.Result{Kind: o.Result.Kind, Raw: raw}
			for _, reply := range e.result.ResultReplies() {
				o.Result.Replies = append(o.Result.Replies, port.Reply{To: reply.To, Text: reply.Text})
			}
		}
		delete(w.Env, handedEnv(id))
		in, err := w.EndRun(id, o)
		if err == nil && e.result != nil && given != nil {
			given(w, e.result)
		}
		return []core.Input{in}, err
	}}
}

// The budget classes of the refusals StartRefusals adds: a start the
// sandbox backend did not take and an engineer's start that found
// credentials missing.
const (
	ClassBackendUnreachable = "backend-unreachable"
	ClassCredentialsMissing = "credentials-missing"
)

// StartRefusals returns the models of SessionStarts with two more ways a
// start that began a run may end, as the start handler returns them when
// agent did not start it, each ending that run as never started for its
// reason: the sandbox backend unreachable, under ClassBackendUnreachable,
// and, for start-engineer while missing gives names, those credentials
// missing, under ClassCredentialsMissing, the names sorted and each once in
// the outcome's core.CredentialsMissing; such a start does not end done, as
// the credentials are read before the command starts. missing nil finds none
// missing. A resend after a start result unknown is not refused.
func StartRefusals(missing func(w *modelcheck.World, r modelcheck.ActionRecord) []string) map[core.ActionKind]modelcheck.ActionModel {
	models := SessionStarts()
	for kind, m := range models {
		if !kind.Props().StartsSession {
			continue
		}
		m.Outcomes = func(w *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
			out, refused := startOutcomes(w, r), refusals(w, r, missing)
			if slices.ContainsFunc(refused, func(o modelcheck.Outcome) bool { return o.Outcome.Status == core.StatusCredentialsMissing }) {
				out = slices.DeleteFunc(out, func(o modelcheck.Outcome) bool { return o.Outcome.Status == core.StatusDone })
			}
			return append(out, refused...)
		}
		models[kind] = m
	}
	return models
}

// refusals returns the refusals of StartRefusals for the start r, none when
// it began no run that has not ended or is a resend after a start result
// unknown.
func refusals(w *modelcheck.World, r modelcheck.ActionRecord, missing func(*modelcheck.World, modelcheck.ActionRecord) []string) []modelcheck.Outcome {
	key := r.Action.Key
	s, rid, ok := strings.Cut(w.Env[startEnv(key)], " ")
	session, run := ids.SessionID(s), ids.RunID(rid)
	if a, known := w.Agent.Runs[run]; !ok || !known || a.Outcome != nil || r.Status == core.StatusStartUnknown {
		return nil
	}
	refuse := func(o core.ActionOutcome, class string, reason port.NotStartedReason, names []string) modelcheck.Outcome {
		o.Detail = "not started: " + string(reason)
		return modelcheck.Outcome{Outcome: o, Class: class, Effect: func(w *modelcheck.World) error {
			delete(w.Env, startEnv(key))
			return notStarted(w, session, run, port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: reason, MissingCredentials: names})
		}}
	}
	out := []modelcheck.Outcome{refuse(core.ActionOutcome{Status: core.StatusSandboxBackendUnreachable, Cause: "sandbox-backend"},
		ClassBackendUnreachable, port.NotStartedBackendUnreachable, nil)}
	if missing == nil || r.Action.Kind != core.ActionStartEngineer {
		return out
	}
	names := slices.Compact(slices.Sorted(slices.Values(missing(w, r))))
	if len(names) == 0 {
		return out
	}
	data, err := core.EncodeCredentialsMissing(names)
	if err != nil {
		return out
	}
	return append(out, refuse(core.ActionOutcome{Status: core.StatusCredentialsMissing, Data: data, Cause: "credential:" + names[0]},
		ClassCredentialsMissing, port.NotStartedCredentialsMissing, names))
}

// CredentialChecks returns the model of check-credentials: an execution ends
// done, its data, as credentials.EncodeCheckResult gives it, the names of
// the action's payload that missing finds missing, none when it finds none.
func CredentialChecks(missing func(w *modelcheck.World, names []string) []string) modelcheck.ActionModel {
	return modelcheck.ActionModel{Outcomes: func(w *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
		list, err := credentials.DecodeCheck(r.Action)
		found := []string{}
		if err == nil {
			found = append(found, missing(w, list)...)
		}
		data, derr := credentials.EncodeCheckResult(found)
		return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}, Effect: func(*modelcheck.World) error {
			return cmp.Or(err, derr)
		}}}
	}}
}

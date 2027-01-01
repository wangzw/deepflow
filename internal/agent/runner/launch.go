package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/brief"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ agent.Sessions          = (*Runner)(nil)
	_ agent.AssistantSessions = assistantView{}
)

// Fixed texts of a launch: the detail of a sandbox whose mounts were refused
// twice, the detail of a run token exec could not deliver, the detail of a
// redo after a restart that failed for a reason no retry changes, and the
// reason of a start exec could not tell without giving one.
const (
	detailMountsRefused = "the sandbox's mounts were refused"
	detailRunCredential = "the service's run credential could not be delivered"
	detailRedoRefused   = "the run's launch could not be made again after the restart"
	reasonUnknownStart  = "exec could not tell whether the command started"
)

// Start creates a session and its first run.
func (r *Runner) Start(ctx context.Context, req agent.StartRequest) (agent.Started, error) {
	return r.start(ctx, req, false)
}

// Resume starts a new run on an existing session.
func (r *Runner) Resume(ctx context.Context, req agent.ResumeRequest) (agent.Started, error) {
	return r.resume(ctx, req, false)
}

// Assistant returns the view of r that accepts assistant sessions only.
func (r *Runner) Assistant() agent.AssistantSessions { return assistantView{r} }

type assistantView struct{ r *Runner }

func (v assistantView) Start(ctx context.Context, req agent.StartRequest) (agent.Started, error) {
	return v.r.start(ctx, req, true)
}

func (v assistantView) Resume(ctx context.Context, req agent.ResumeRequest) (agent.Started, error) {
	return v.r.resume(ctx, req, true)
}

func (v assistantView) Send(ctx context.Context, run ids.RunID, msg agent.MessageID, text string) (agent.Delivery, error) {
	rec, err := v.r.cfg.Store.Run(ctx, nil, run)
	if err != nil {
		return "", stepFailed(fmt.Sprintf("read run %s", run), err, agent.ErrUnknownRun)
	}
	if rec.Kind != agent.KindAssistant {
		return "", kindRefused(rec.Kind)
	}
	return v.r.Send(ctx, run, msg, text)
}

func kindRefused(k agent.SessionKind) error {
	return fmt.Errorf("runner: a %s session: %w", k, agent.ErrKindNotAllowed)
}

// launchRequest is what step 1 of a launch registers.
type launchRequest struct {
	key            ids.IdempotencyKey
	session        ids.SessionID
	kind           agent.SessionKind
	project        ids.ProjectID
	newSession     *port.NewSession
	config         port.LaunchConfig
	briefVersion   string
	message        string
	allowed        []string
	credentials    []string
	endedArchitect agent.EndedArchitectMode
}

func (r *Runner) start(ctx context.Context, req agent.StartRequest, assistantOnly bool) (agent.Started, error) {
	if err := req.Validate(); err != nil {
		return agent.Started{}, err
	}
	if assistantOnly && req.Kind != agent.KindAssistant {
		return agent.Started{}, kindRefused(req.Kind)
	}
	if err := r.checkKinds(req.AllowedKinds); err != nil {
		return agent.Started{}, err
	}
	cfg, err := r.launchConfig(ctx, req.Owner, req.Image)
	if err != nil {
		return agent.Started{}, err
	}
	t, _ := tenant.FromContext(ctx)
	return r.launch(ctx, launchRequest{
		key: req.Key, session: sessionIDFromKey(t, req.Key), kind: req.Kind, project: req.Owner.Project,
		newSession: &port.NewSession{Kind: req.Kind, Owner: req.Owner, Launch: cfg}, config: cfg,
		message: req.Message, allowed: req.AllowedKinds, credentials: req.Credentials,
	})
}

// resume leaves the session's state to BeginRun, which finds a repeated key
// before it refuses a running or ended session.
func (r *Runner) resume(ctx context.Context, req agent.ResumeRequest, assistantOnly bool) (agent.Started, error) {
	if err := req.Validate(); err != nil {
		return agent.Started{}, err
	}
	if err := r.checkKinds(req.AllowedKinds); err != nil {
		return agent.Started{}, err
	}
	s, err := r.cfg.Store.Session(ctx, nil, req.Session)
	if err != nil {
		return agent.Started{}, stepFailed(fmt.Sprintf("read session %s", req.Session), err, agent.ErrUnknownSession)
	}
	switch {
	case assistantOnly && s.Kind != agent.KindAssistant:
		return agent.Started{}, kindRefused(s.Kind)
	case len(req.Credentials) > 0 && s.Kind != agent.KindEngineer:
		return agent.Started{}, fmt.Errorf("%w: credentials are accepted only for engineer sessions, not %s", agent.ErrInvalidRequest, s.Kind)
	case len(s.Runs) == 0:
		return agent.Started{}, fmt.Errorf("runner: session %s has no run", s.ID)
	}
	latest, err := r.cfg.Store.RunState(ctx, s.Runs[len(s.Runs)-1])
	if err != nil {
		return agent.Started{}, stepFailed(fmt.Sprintf("read the latest run of session %s", s.ID), err)
	}
	return r.launch(ctx, launchRequest{
		key: req.Key, session: s.ID, kind: s.Kind, project: s.Owner.Project, config: latest.Launch,
		briefVersion: latest.BriefVersion, message: req.Message, allowed: req.AllowedKinds,
		credentials: req.Credentials, endedArchitect: req.EndedArchitect,
	})
}

func (r *Runner) checkKinds(allowed []string) error {
	if _, err := r.cfg.Results.Expect(allowed); err != nil {
		return fmt.Errorf("%w: the allowed result kinds %q are refused", agent.ErrInvalidRequest, allowed)
	}
	return nil
}

// launch registers a run as in says and continues its launch. The new run's
// id is held with launchOnce before it is registered, so a repeat that finds
// the run waits for this launch.
func (r *Runner) launch(ctx context.Context, in launchRequest) (agent.Started, error) {
	run := ids.New[ids.RunID]()
	return r.launchOnce(ctx, run, func() (agent.Started, error) {
		b, err := r.begin(ctx, in, run)
		switch {
		case err != nil:
			return agent.Started{}, err
		case b.Existing && b.CommandID != "":
			return agent.Started{Session: b.Session, Run: b.Run, Unknown: b.UnknownReason != "", UnknownReason: b.UnknownReason}, nil
		case b.Existing:
			return r.launchOnce(ctx, b.Run, func() (agent.Started, error) { return r.continueRun(ctx, b.Run, "") })
		}
		if b.version != "" {
			if err := r.cfg.Store.SetBriefVersion(ctx, b.Session, b.version); err != nil {
				r.log.WarnContext(ctx, "runner: failed to record the brief version", "session", b.Session, "error", errorClass(err))
			}
		}
		return r.continueRun(ctx, b.Run, b.token)
	})
}

// begun is a registered run with the token issued for it and the brief
// version to record, empty when none is.
type begun struct {
	port.BegunRun
	token, version string
}

// begin builds run's command line and registers run with it. A registration
// refused with a key conflict that names no holder is made once more in a new
// transaction, which finds a key a concurrent call registered first.
func (r *Runner) begin(ctx context.Context, in launchRequest, run ids.RunID) (begun, error) {
	loc, err := transcript.Locate(ctx, r.cfg.Records, in.config.WorkDir, in.session)
	if err != nil {
		return begun{}, stepFailed("locate the transcript", err)
	}
	platform, err := r.cfg.External.PlatformSection(ctx, in.project)
	if err != nil {
		return begun{}, stepFailed("read the platform section", err)
	}
	rb, err := r.cfg.Briefs.RoleBrief(in.kind, platform)
	if err != nil {
		return begun{}, stepFailed("read the role brief", err)
	}
	off, record := brief.Snapshot(loc.Found, in.briefVersion, rb.Version)
	token, digest, err := r.cfg.Tokens.Issue()
	if err != nil {
		return begun{}, stepFailed("issue a run token", err)
	}
	cmd, err := r.runLaunch(runLaunchSpec{
		Kind: in.kind, Session: in.session, Run: run, Resume: loc.Found, SnapshotOff: off, Brief: rb.Text, Config: in.config,
	}).Command()
	if err != nil {
		return begun{}, stepFailed("build the command", err, agent.ErrInvalidRequest)
	}
	reg := port.BeginRun{
		Key: in.key, Session: in.session, New: in.newSession, Run: run, AllowedKinds: in.allowed,
		Credentials: in.credentials, Message: in.message, CommandLine: cmd.Args,
		FirstInput: agent.MessageID(newAgentID("first-input")), FreshTranscript: !loc.Found,
		EndedArchitect: in.endedArchitect, TokenDigest: digest,
	}
	b, err := r.cfg.Store.BeginRun(ctx, reg)
	if noHolder(err) {
		b, err = r.cfg.Store.BeginRun(ctx, reg)
	}
	var conflict *agent.KeyConflictError
	switch {
	case errors.As(err, &conflict):
		return begun{}, fmt.Errorf("runner: register the run: %w", conflict)
	case noHolder(err):
		return begun{}, &noHolderError{errorClass(err)}
	case err != nil:
		return begun{}, stepFailed("register the run", err, agent.ErrInvalidRequest, agent.ErrSessionRunning,
			agent.ErrSessionEnded, agent.ErrUnknownSession)
	}
	if !record {
		rb.Version = ""
	}
	return begun{b, token, rb.Version}, nil
}

// noHolder reports whether err is the store's key conflict that names no
// holder.
func noHolder(err error) bool {
	var held *agent.KeyConflictError
	return errors.Is(err, agent.ErrKeyConflict) && !errors.As(err, &held)
}

// noHolderError is the failure of a registration refused twice with a key
// conflict that names no holder. It holds the class of the store's error, not
// the error, so that it matches no sentinel.
type noHolderError struct{ class string }

func (e *noHolderError) Error() string {
	return "runner: register the run: a key conflict naming no holder: " + e.class
}

func (r *Runner) continueRun(ctx context.Context, run ids.RunID, token string) (agent.Started, error) {
	rs, err := r.cfg.Store.RunState(ctx, run)
	if err != nil {
		return agent.Started{}, stepFailed(fmt.Sprintf("read the state of run %s", run), err)
	}
	return r.continueLaunch(ctx, rs, token, false)
}

// continueLaunch runs steps 2 to 5 of the launch of rs's run: token is the
// run token to register, empty to keep the run's token credential or replace
// a missing one. A run with a command or an outcome is left as it is; a run
// with a stop recorded gets the end procedure instead of a command. restart
// marks the redo after a service restart: the credentials are not checked,
// the command is asked for even with a stop recorded, which reaches the run
// after the first input, and a refusal then ends the run stopped.
func (r *Runner) continueLaunch(ctx context.Context, rs port.RunState, token string, restart bool) (agent.Started, error) {
	run := rs.Run.ID
	started := agent.Started{Session: rs.Session.ID, Run: run}
	switch {
	case rs.Run.CommandID != "" || rs.Run.Outcome != nil:
		return started, nil
	case stopRecorded(rs.Run) && !restart:
		r.endWithoutCommand(ctx, rs)
		return started, nil
	}
	if err := r.readyToken(ctx, run, token); err != nil {
		return agent.Started{}, err
	}
	if len(rs.Run.Credentials) > 0 && !restart {
		missing, err := r.cfg.Exec.CheckCredentials(ctx, rs.Run.Credentials)
		switch {
		case err != nil:
			return agent.Started{}, stepFailed("check the credentials", err)
		case len(missing) > 0:
			return agent.Started{}, r.notStarted(ctx, rs, refusal{agent.NotStartedCredentialsMissing, missing, ""}, "")
		}
	}
	sandbox, rf, err := r.readySandbox(ctx, rs)
	switch {
	case err != nil:
		return agent.Started{}, err
	case rf != nil:
		return r.refused(ctx, rs, *rf, "", restart)
	}
	if err = r.writeRunFiles(ctx, rs); err != nil {
		return agent.Started{}, err
	}
	rec, err := r.cfg.Store.Run(ctx, nil, run)
	switch {
	case err != nil:
		return agent.Started{}, stepFailed(fmt.Sprintf("read run %s", run), err)
	case stopRecorded(rec) && !restart:
		r.endWithoutCommand(ctx, rs)
		return started, nil
	}
	cs, rf, err := r.startCommand(ctx, rs, sandbox)
	switch {
	case err != nil:
		return agent.Started{}, err
	case rf != nil:
		return r.refused(ctx, rs, *rf, sandbox, restart)
	case !cs.Unknown:
		cs.Reason = ""
	case cs.Reason == "":
		cs.Reason = reasonUnknownStart
	}
	if err := r.cfg.Store.RecordCommand(ctx, run, cs.ID, cs.Reason); err != nil {
		return agent.Started{}, stepFailed(fmt.Sprintf("record the command of run %s", run), err)
	}
	first := firstInput(rs)
	r.followRun(ctx, lineSpec{
		Run: run, Session: rs.Session.ID, Kind: rs.Session.Kind, Command: cs.ID, First: first,
		End: func(ctx context.Context, f *claudecode.Follower) { r.endRun(ctx, run, first.Text, f) },
	})
	r.deliverLateStops(ctx, run, cs.ID)
	started.Unknown, started.UnknownReason = cs.Unknown, cs.Reason
	return started, nil
}

// deliverLateStops delivers a stop, interrupt or termination recorded after
// the launch's last check, when the request found neither a command nor a
// line: a termination cancels cmd, a stop and an interrupt go to the run's
// line, which writes each of them once, after the first input. An interrupt
// the line already made or was resumed with is not asked for again.
func (r *Runner) deliverLateStops(ctx context.Context, run ids.RunID, cmd ids.CommandID) {
	rec, err := r.cfg.Store.Run(ctx, nil, run)
	switch {
	case err != nil:
		r.log.WarnContext(ctx, "runner: failed to read the run after starting its line", "run", run, "error", errorClass(err))
		return
	case rec.Outcome != nil:
		return
	case rec.TerminatedByUser:
		if err = r.cfg.Exec.Cancel(ctx, cmd); err != nil {
			r.log.WarnContext(ctx, "runner: failed to cancel the command", "run", run, "error", errorClass(err))
		}
		return
	}
	l := r.liveLine(ctx, run)
	if l == nil || (rec.StopRequestedAt.IsZero() && !rec.Interrupted) {
		return
	}
	var ierr error
	if err = l.do(ctx, func(lctx context.Context) {
		if !rec.StopRequestedAt.IsZero() {
			l.stop(lctx)
		}
		if rec.Interrupted && !l.interrupted {
			ierr = l.interrupt(lctx)
		}
	}); err == nil {
		err = ierr
	}
	if err != nil && !errors.Is(err, errLineEnded) {
		r.log.WarnContext(ctx, "runner: failed to deliver a stop recorded before the line", "run", run, "error", errorClass(err))
	}
}

func stopRecorded(rec agent.RunRecord) bool {
	return !rec.StopRequestedAt.IsZero() || rec.Interrupted || rec.TerminatedByUser
}

func firstInput(rs port.RunState) port.Message {
	m := port.Message{
		Purpose: agent.PurposeFirstInput,
		Text:    firstInputText(messageFilePath(rs.Launch.WorkDir, rs.Session.ID, rs.Run.ID)),
	}
	if len(rs.Messages) > 0 {
		m.ID = rs.Messages[0].ID
	}
	return m
}

// readyToken registers token as run's token credential; with token empty it
// keeps the run's credential, or gives the run a new token when it has none.
func (r *Runner) readyToken(ctx context.Context, run ids.RunID, token string) error {
	if token != "" {
		return r.registerToken(ctx, run, token)
	}
	_, ok, err := r.findToken(ctx, run)
	if err != nil || ok {
		return err
	}
	return r.newToken(ctx, run)
}

// newToken gives run a new token: the digest is stored before the
// credential is registered.
func (r *Runner) newToken(ctx context.Context, run ids.RunID) error {
	token, digest, err := r.cfg.Tokens.Issue()
	if err != nil {
		return stepFailed("issue a run token", err)
	}
	if err := r.cfg.Store.SetRunToken(ctx, run, digest); err != nil {
		return stepFailed(fmt.Sprintf("store the token digest of run %s", run), err)
	}
	return r.registerToken(ctx, run, token)
}

// refusal is why a launch certainly did not start.
type refusal struct {
	reason  agent.NotStartedReason
	missing []string
	detail  string
}

// readySandbox makes the session's sandbox available at the session's
// sandbox turn. Refused mounts get the sandbox destroyed, the session left
// without a recorded sandbox and one created once more under the run's
// second key; a launch that cannot start gets a refusal.
func (r *Runner) readySandbox(ctx context.Context, rs port.RunState) (ids.SandboxID, *refusal, error) {
	release, err := r.sandboxTurn(ctx, rs.Session.ID)
	if err != nil {
		return "", nil, err
	}
	defer release()
	id := rs.Session.SandboxID
	if id != "" && rs.EndedArchitect == "" {
		err = r.cfg.Exec.ResumeSandbox(ctx, id)
	} else {
		id, err = r.createSandbox(ctx, rs, "sandbox")
	}
	drop := func(id ids.SandboxID) {
		if id == "" {
			return
		}
		if derr := r.cfg.Exec.DestroySandbox(ctx, id); derr != nil {
			r.log.WarnContext(ctx, "runner: failed to destroy the sandbox", "session", rs.Session.ID, "error", errorClass(derr))
		}
	}
	var rejected *port.MountRejectedError
	if errors.As(err, &rejected) {
		drop(id)
		if err = r.cfg.Store.SetSandbox(ctx, rs.Session.ID, ""); err != nil {
			return "", nil, stepFailed(fmt.Sprintf("clear the sandbox of session %s", rs.Session.ID), err)
		}
		if id, err = r.createSandbox(ctx, rs, "sandbox-2"); errors.As(err, &rejected) {
			drop(id)
			return "", &refusal{reason: agent.NotStartedSandboxUnavailable, detail: detailMountsRefused}, nil
		}
	}
	var refused *port.StartRefusedError
	switch {
	case err == nil:
		return id, nil, nil
	case errors.As(err, &refused):
		return "", &refusal{reason: refused.Reason, detail: refused.Detail}, nil
	case errors.Is(err, port.ErrBackendUnreachable):
		return "", &refusal{reason: agent.NotStartedBackendUnreachable}, nil
	}
	return "", nil, stepFailed("make the sandbox available", err)
}

// createSandbox creates a sandbox of rs's session under the key made of the
// run and suffix, and records an id exec returns, also with an error.
func (r *Runner) createSandbox(ctx context.Context, rs port.RunState, suffix string) (ids.SandboxID, error) {
	id, err := r.cfg.Exec.CreateSandbox(ctx, port.SandboxSpec{
		Key: ids.IdempotencyKey(string(rs.Run.ID) + "/" + suffix), Session: rs.Session.ID,
		Project: rs.Session.Owner.Project, Image: rs.Launch.Image, Mounts: rs.Launch.Mounts, Env: rs.Launch.Env,
	})
	if id == "" {
		return "", err
	}
	if serr := r.cfg.Store.SetSandbox(ctx, rs.Session.ID, id); err == nil {
		err = serr
	}
	return id, err
}

func (r *Runner) writeRunFiles(ctx context.Context, rs port.RunState) error {
	project, session, run := rs.Session.Owner.Project, rs.Session.ID, rs.Run.ID
	msg, err := r.cfg.Briefs.MessageFile(port.MessageFileInput{
		Kind: rs.Session.Kind, Message: rs.Message, RunDir: runDir(rs.Launch.WorkDir, session, run),
		AllowedKinds: rs.Run.AllowedKinds,
	})
	if err != nil {
		return stepFailed("render the message file", err)
	}
	expect, err := r.cfg.Results.Expect(rs.Run.AllowedKinds)
	if err != nil {
		return stepFailed("render "+results.ExpectFile, err)
	}
	for _, f := range []struct {
		name string
		data []byte
	}{{messageFileName, msg}, {results.ExpectFile, expect}} {
		if err := r.cfg.Exec.WriteFile(ctx, runFile(project, session, run, f.name), f.data); err != nil {
			return stepFailed("write "+f.name, err)
		}
	}
	return nil
}

// startCommand starts rs's command in sandbox. exec reporting the run token's
// own name missing gets the run a new token and one more try when the
// credential module no longer has the token's credential; a credential still
// there is kept, never deleted and registered again under its name. The
// token's name is never reported as missing, and a refusal that named
// nothing else is sandbox_unavailable with a fixed detail, as the caller
// cannot provide the token.
func (r *Runner) startCommand(ctx context.Context, rs port.RunState, sandbox ids.SandboxID) (port.CommandStart, *refusal, error) {
	run, token := rs.Run.ID, tokenVariable(rs.Run.ID)
	env, err := r.commandEnv(rs)
	if err != nil {
		return port.CommandStart{}, nil, stepFailed("build the command environment", err, agent.ErrInvalidRequest)
	}
	spec := port.CommandSpec{
		Key: ids.IdempotencyKey(run), Run: run, Sandbox: sandbox, Args: rs.CommandLine, Env: env,
		WorkDir: rs.Launch.WorkDir, Credentials: append(slices.Clone(rs.Run.Credentials), token), KeepStdinOpen: true,
	}
	cs, err := r.cfg.Exec.StartCommand(ctx, spec)
	var refused *port.StartRefusedError
	if errors.As(err, &refused) && slices.Contains(refused.Missing, token) {
		_, kept, ferr := r.findToken(ctx, run)
		if ferr == nil && !kept {
			if ferr = r.newToken(ctx, run); ferr == nil {
				cs, err = r.cfg.Exec.StartCommand(ctx, spec)
			}
		}
		if ferr != nil {
			return port.CommandStart{}, nil, ferr
		}
	}
	switch {
	case errors.As(err, &refused):
		missing := slices.DeleteFunc(slices.Clone(refused.Missing), func(n string) bool { return n == token })
		if len(missing) == 0 && len(refused.Missing) > 0 {
			return cs, &refusal{reason: agent.NotStartedSandboxUnavailable, detail: detailRunCredential}, nil
		}
		return cs, &refusal{refused.Reason, missing, refused.Detail}, nil
	case err != nil:
		return cs, nil, stepFailed("start the command", err)
	}
	return cs, nil, nil
}

// commandEnv is the environment of rs's command. claudecode builds it from
// the run, its directory and the settings only, so a redo rebuilds the first
// launch's; the brief, which Command requires, does not enter it.
func (r *Runner) commandEnv(rs port.RunState) (map[string]string, error) {
	cmd, err := r.runLaunch(runLaunchSpec{
		Kind: rs.Session.Kind, Session: rs.Session.ID, Run: rs.Run.ID, Brief: "-", Config: rs.Launch,
	}).Command()
	return cmd.Env, err
}

// notStarted ends rs's run as not started, which releases its key, deletes
// its token credential and has the sandbox this launch made available
// suspended, or destroyed for an ended architect.
func (r *Runner) notStarted(ctx context.Context, rs port.RunState, rf refusal, sandbox ids.SandboxID) error {
	run, session := rs.Run.ID, rs.Session.ID
	if err := r.cfg.Store.RecordNotStarted(ctx, run, rf.reason, rf.missing, rf.detail); err != nil {
		return stepFailed(fmt.Sprintf("record that run %s did not start", run), err)
	}
	r.log.InfoContext(ctx, "runner: run did not start", "run", run, "session", session, "reason", string(rf.reason))
	if err := r.deleteToken(ctx, run); err != nil {
		r.log.WarnContext(ctx, "runner: failed to delete the token credential", "run", run, "error", errorClass(err))
	}
	if sandbox != "" {
		r.startLine(ctx, run, workerFunc(func(ctx context.Context) {
			if rs.EndedArchitect != "" {
				r.destroySandbox(ctx, session, sandbox)
				return
			}
			r.suspendIdle(ctx, run, session)
		}))
	}
	return fmt.Errorf("runner: launch run %s: %w", run, &agent.NotStartedError{
		Session: session, Run: run, Reason: rf.reason, MissingCredentials: rf.missing, Detail: rf.detail,
	})
}

// endWithoutCommand runs the end procedure of rs's run, stopped before its
// command, on a processing line of its own.
func (r *Runner) endWithoutCommand(ctx context.Context, rs port.RunState) {
	run, first := rs.Run.ID, firstInput(rs).Text
	r.startLine(ctx, run, workerFunc(func(ctx context.Context) { r.endRun(ctx, run, first, nil) }))
}

// workerFunc is a processing line that runs one function.
type workerFunc func(ctx context.Context)

func (w workerFunc) work(ctx context.Context) { w(ctx) }

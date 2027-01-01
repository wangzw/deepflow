package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// mode says which record a start request is made for.
type mode int

const (
	// modeFirst is a new starting record, requested by the Start call that made it.
	modeFirst mode = iota
	// modeTurn is a queued record at its turn.
	modeTurn
	// modeResend is a starting record without a backend command id, whose earlier request may have
	// reached the sandbox module, resent by a Start or Relaunch call.
	modeResend
	// modeResendTurn is such a record resent at its turn in its main clone's queue.
	modeResendTurn
)

// resend says the record's earlier request may have started the command.
func (m mode) resend() bool { return m == modeResend || m == modeResendTurn }

// atTurn says the request is made in the background when the main clone's queue moves on.
func (m mode) atTurn() bool { return m == modeTurn || m == modeResendTurn }

var (
	// errSkipped reports a queued record that was no longer queued at its turn.
	errSkipped = errors.New("command: no longer queued")
	// errUnknownOutcome is the cause given for a starting record whose start request had no known
	// outcome, when the record is asked for again.
	errUnknownOutcome = errors.New("command: the outcome of the start request is not known")
	// errEndedAlready is the cause given when the sandbox module answers a start request with a
	// command that has already ended.
	errEndedAlready = errors.New("command: the sandbox module holds the command as already ended")
	// errFoundByKey is the cause given when a resend did not start the command and the sandbox module
	// holds the command under its key.
	errFoundByKey = errors.New("command: the resend did not start, and the sandbox module holds the command under its key")
	// errSandboxUnread is the cause given for a resend whose sandbox record could not be read, until
	// the resend is made again.
	errSandboxUnread = errors.New("command: the sandbox record could not be read, so the resend is made again later")
)

func ptr[T any](v T) *T { return &v }

// Start records the command and requests its start, as exec.Commands.Start. Calls with the same
// tenant and key run one at a time. A command behind an unfinished command of the same main clone is
// queued and requested at its turn in the background. An existing record that is starting without a
// backend command id is requested again as Relaunch does. A record change that fails once the
// outcome is known is tried again until it succeeds or the service closes, and Start waits for it. A
// context without a tenant fails with an error matching tenant.ErrNoTenantInContext.
func (s *Service) Start(ctx context.Context, r exec.StartRequest) (exec.StartResult, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return exec.StartResult{}, fmt.Errorf("command: start: %w", tenant.ErrNoTenantInContext)
	}
	if err := r.Validate(); err != nil {
		return exec.StartResult{}, err
	}
	if s.isClosed() {
		return exec.StartResult{}, errClosed
	}
	sb, err := s.sandboxOf(ctx, r.Sandbox)
	if err != nil {
		return exec.StartResult{}, err
	}
	unlock, err := s.keys.lock(ctx, lockKey{tenant: tid, key: r.Key})
	if err != nil {
		return exec.StartResult{}, err
	}
	defer unlock()
	rec, created, err := s.register(ctx, tid, sb, r)
	var se *StateError
	switch {
	case errors.As(err, &se) && se.Record == "sandbox":
		return exec.StartResult{}, notStartedIn(SandboxState(se.State))
	case err != nil:
		return exec.StartResult{}, err
	case created && rec.State == exec.CommandQueued:
		return exec.StartResult{ID: rec.ID, State: exec.CommandQueued}, nil
	case created:
		return s.request(ctx, rec, modeFirst)
	case rec.State == exec.CommandStarting && rec.BackendCommandID == "":
		return s.request(ctx, rec, modeResend)
	}
	return resultOf(rec), nil
}

// Relaunch requests the start of a starting record without a backend command id again, with the
// same key and the launch environment taken again.
//
// A record that names a main clone is requested only as the head of that clone's queue. It becomes
// the head of an empty queue; in a queue with a head it goes behind the head and behind the other
// commands created before it, ahead of the rest, and waits for its turn, answered meanwhile as
// starting with an outcome that is not known. Resent records of one main clone therefore never run at
// the same time; relaunched in creation order, they run in that order.
//
// Every answer that says the resend did not start, such as a sandbox that is not running, a state
// conflict without a command id or named credentials that cannot be given, is preceded by a lookup by
// key in the record's backend sandbox, where the earlier request went: found, the command is tracked
// as a start whose outcome is not known; not found, it did not start. When the sandbox module answers
// that the backend sandbox or the command is not there, the record ends lost and never confirmed
// started, the call is answered with it finished, and its main clone's queue moves on. When the
// lookup fails because the backend is unreachable, the record stays starting, the call is answered as
// starting with an outcome that is not known and the lookup's cause, and the lookup is made again in
// the background every RetryInterval until it answers or fails otherwise; a Start or Relaunch for the
// record meanwhile gets the same answer. Any other failure of the lookup, made by the call or in the
// background, is a defect: it is logged once, the record stays starting in its place in its main
// clone's queue, the lookup is not made again in this process, and the call and every later Start or
// Relaunch for the record are answered as starting with an outcome that is not known.
//
// When exec's record of the sandbox cannot be read, other than because there is none, the record
// likewise stays starting and keeps its place in its main clone's queue: the call is answered as
// starting with an outcome that is not known, and the resend is made again in the background every
// RetryInterval until the sandbox record is read; a Start or Relaunch for the record meanwhile gets
// the same answer.
//
// Outcomes and errors are those of Start, exec.ErrNoSuchCommand, and exec.ErrInvalidRequest for a
// record in any other state.
func (s *Service) Relaunch(ctx context.Context, id ids.CommandID) (exec.StartResult, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return exec.StartResult{}, fmt.Errorf("command: relaunch: %w", tenant.ErrNoTenantInContext)
	}
	if s.isClosed() {
		return exec.StartResult{}, errClosed
	}
	rec, err := s.records.Command(ctx, id)
	if err != nil {
		return exec.StartResult{}, err
	}
	unlock, err := s.keys.lock(ctx, lockKey{tenant: tid, key: rec.Key})
	if err != nil {
		return exec.StartResult{}, err
	}
	defer unlock()
	if rec, err = s.records.Command(ctx, id); err != nil {
		return exec.StartResult{}, err
	}
	if rec.State != exec.CommandStarting || rec.BackendCommandID != "" {
		return exec.StartResult{}, fmt.Errorf("%w: command %s is %s with backend command %q, not starting without one",
			exec.ErrInvalidRequest, id, rec.State, rec.BackendCommandID)
	}
	return s.request(ctx, rec, modeResend)
}

// TakeOver tracks again a command found unfinished at startup: a running record, or a starting one
// with a backend command id. A record that names a main clone joins that clone's queue as Relaunch
// places a record, so steps started later wait behind it; its reading tasks read on from the saved
// end of each stream, and its end is recorded as for any tracked command. It fails with
// exec.ErrNoSuchCommand, and with exec.ErrInvalidRequest for a record in any other state. A context
// without a tenant fails with an error matching tenant.ErrNoTenantInContext.
func (s *Service) TakeOver(ctx context.Context, id ids.CommandID) error {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return fmt.Errorf("command: take over: %w", tenant.ErrNoTenantInContext)
	}
	if s.isClosed() {
		return errClosed
	}
	rec, err := s.records.Command(ctx, id)
	if err != nil {
		return err
	}
	if rec.BackendCommandID == "" || (rec.State != exec.CommandRunning && rec.State != exec.CommandStarting) {
		return fmt.Errorf("%w: command %s is %s with backend command %q, not running or starting with one",
			exec.ErrInvalidRequest, id, rec.State, rec.BackendCommandID)
	}
	if rec.MainClone != "" {
		s.queues.place(queueKey{tenant: tid, clone: rec.MainClone}, rec.ID, rec.CreatedAt)
	}
	s.track(ctx, rec)
	return nil
}

func (s *Service) sandboxOf(ctx context.Context, ref exec.SandboxRef) (Sandbox, error) {
	if ref.ID != "" {
		return s.records.Sandbox(ctx, ref.ID)
	}
	return s.records.DedicatedSandbox(ctx, ref.DedicatedOf)
}

// register records the command, queued when its main clone's queue holds an unfinished command.
func (s *Service) register(ctx context.Context, tid tenant.ID, sb Sandbox, r exec.StartRequest) (Record, bool, error) {
	rec := Record{
		ID:               ids.New[ids.CommandID](),
		Key:              r.Key,
		Sandbox:          sb.ID,
		Origin:           r.Origin,
		Argv:             r.Argv,
		Dir:              r.Dir,
		Env:              r.Env,
		Credentials:      r.Credentials,
		KeepStdin:        r.KeepStdin,
		Timeout:          r.Timeout,
		MainClone:        r.MainClone,
		State:            exec.CommandStarting,
		CreatedAt:        s.now(),
		BackendSandboxID: sb.BackendID,
	}
	if r.MainClone == "" {
		return s.records.InsertCommand(ctx, rec)
	}
	var (
		out     Record
		created bool
		err     error
	)
	s.queues.register(queueKey{tenant: tid, clone: r.MainClone}, rec.CreatedAt, func(busy bool) (ids.CommandID, bool) {
		if busy {
			rec.State = exec.CommandQueued
		}
		out, created, err = s.records.InsertCommand(ctx, rec)
		return out.ID, err == nil && created
	})
	return out, created, err
}

func notStartedIn(state SandboxState) error {
	if state == SandboxDestroyed {
		return &exec.NotStartedError{Reason: exec.NotStartedDestroyed}
	}
	return &exec.NotStartedError{Reason: exec.NotStartedSuspended}
}

// resultOf answers for an existing record.
func resultOf(r Record) exec.StartResult {
	res := exec.StartResult{ID: r.ID, State: r.State}
	if r.State == exec.CommandStarting && r.BackendCommandID != "" {
		res.Unknown, res.Cause = true, errUnknownOutcome
	}
	return res
}

// request makes one start request for r and settles its outcome. The caller holds r's key. At its
// turn, a record's reads and changes before the request are tried again until they succeed.
func (s *Service) request(ctx context.Context, r Record, m mode) (exec.StartResult, error) {
	tid, _ := tenant.FromContext(ctx)
	if m.resend() {
		if why := s.lookups.pending(lookupKey{tenant: tid, id: r.ID}); why != nil {
			return unknownStart(r.ID, why), nil
		}
	}
	if m == modeResend && r.MainClone != "" &&
		!s.queues.place(queueKey{tenant: tid, clone: r.MainClone}, r.ID, r.CreatedAt) {
		return unknownStart(r.ID, errUnknownOutcome), nil
	}
	var sb Sandbox
	read := func(c context.Context) (err error) {
		sb, err = s.records.Sandbox(c, r.Sandbox)
		return err
	}
	var err error
	if m.atTurn() {
		err = s.retry(ctx, "reading the sandbox of a command at its turn", r.ID, read)
	} else {
		err = read(ctx)
	}
	switch {
	case errors.Is(err, errClosed):
		return exec.StartResult{}, err
	case err != nil && m == modeResend && !final(err):
		s.logFailure(ctx, "reading the sandbox before a resend", r.ID, err)
		return s.resendLater(ctx, r), nil
	case err != nil:
		s.logFailure(ctx, "reading the sandbox before a start request", r.ID, err)
		return s.didNotStart(ctx, r, m, fmt.Errorf("command: %s did not start: its sandbox could not be read", r.ID))
	case sb.State != SandboxRunning:
		return s.didNotStart(ctx, r, m, notStartedIn(sb.State))
	}
	if m == modeTurn {
		err = s.retry(ctx, "moving a queued command to starting", r.ID, func(c context.Context) error {
			moved, uerr := s.records.UpdateCommand(c, r.ID, []exec.CommandState{exec.CommandQueued},
				Update{State: ptr(exec.CommandStarting), BackendSandboxID: ptr(sb.BackendID)})
			if uerr == nil {
				r = moved
			}
			return uerr
		})
		switch {
		case errors.Is(err, errClosed):
			return exec.StartResult{}, err
		case err != nil:
			return exec.StartResult{}, errSkipped
		}
	}
	if err = s.signer.EnsureRunning(ctx, sb.ID); err != nil {
		s.logFailure(ctx, "ensuring the signing helper runs", r.ID, err)
	}
	env, err := s.delivery.LaunchEnv(ctx, port.Launch{
		Sandbox: sb.ID, BackendID: sb.BackendID, Command: r.ID, Origin: r.Origin, Names: r.Credentials,
	})
	if err != nil {
		var ns *exec.NotStartedError
		if errors.As(err, &ns) && ns.Reason == exec.NotStartedCredentials {
			return s.didNotStart(ctx, r, m, &exec.NotStartedError{Reason: exec.NotStartedCredentials, Missing: slices.Clone(ns.Missing)})
		}
		s.logFailure(ctx, "taking the launch environment", r.ID, err)
		return s.didNotStart(ctx, r, m, fmt.Errorf("command: %s did not start: its launch environment could not be taken", r.ID))
	}
	spec := sandbox.CommandSpec{
		IdempotencyKey: string(r.ID),
		Argv:           r.Argv,
		Dir:            r.Dir,
		Env:            environment(r.Env, s.tools.Env(), env),
		Stdin:          r.KeepStdin,
	}
	if r.Timeout > 0 {
		spec.Timeout = r.Timeout
	} else {
		spec.NoTimeout = true
	}
	cmd, err := s.sandboxes.Run(ctx, sb.BackendID, spec)
	switch {
	case err == nil && cmd.State == sandbox.CommandRunning:
		return s.accepted(ctx, r, sb.BackendID, cmd)
	case err == nil:
		return s.unknown(ctx, r, sb.BackendID, cmd.ID, errEndedAlready)
	case cmd.ID != "":
		s.logFailure(ctx, "start request with an unknown outcome", r.ID, err)
		return s.unknown(ctx, r, sb.BackendID, cmd.ID, cause(err))
	}
	s.logFailure(ctx, "start request refused", r.ID, err)
	switch {
	case errors.Is(err, sandbox.ErrStateConflict):
		return s.didNotStart(ctx, r, m, &exec.NotStartedError{Reason: exec.NotStartedSuspended})
	case errors.Is(err, sandbox.ErrSandboxNotFound):
		return s.didNotStart(ctx, r, m, &exec.NotStartedError{Reason: exec.NotStartedDestroyed})
	}
	return s.didNotStart(ctx, r, m, fmt.Errorf("command: %s did not start: %w", r.ID, cause(err)))
}

// unknownStart answers for a starting record whose start is not settled yet.
func unknownStart(id ids.CommandID, why error) exec.StartResult {
	return exec.StartResult{ID: id, State: exec.CommandStarting, Unknown: true, Cause: why}
}

// didNotStart settles a request the sandbox module did not start, or that was not made; a resend
// looks the command up by key first.
func (s *Service) didNotStart(ctx context.Context, r Record, m mode, why error) (exec.StartResult, error) {
	if m.resend() {
		return s.lookUp(ctx, r, why)
	}
	return s.notStarted(ctx, r, why)
}

// resendLater answers a resend whose sandbox record could not be read as a start whose outcome is
// not known, and makes the resend again in the background after RetryInterval. The record keeps its
// place in its main clone's queue, and a Start or Relaunch for it meanwhile gets the same answer.
func (s *Service) resendLater(ctx context.Context, r Record) exec.StartResult {
	tid, _ := tenant.FromContext(ctx)
	k := lookupKey{tenant: tid, id: r.ID}
	if s.lookups.set(k, errSandboxUnread) {
		s.spawn(ctx, func(bg context.Context) {
			if s.pause(bg) {
				s.resendAgain(bg, k, r)
			}
		})
	}
	return unknownStart(r.ID, errSandboxUnread)
}

// resendAgain makes the resend of r again under its key while the record is a starting one without
// a backend command id; when the record cannot be read, the resend is made later again.
func (s *Service) resendAgain(ctx context.Context, k lookupKey, r Record) {
	unlock, err := s.keys.lock(ctx, lockKey{tenant: k.tenant, key: r.Key})
	if err != nil {
		return
	}
	defer unlock()
	s.lookups.done(k)
	cur, err := s.records.Command(ctx, r.ID)
	switch {
	case err != nil && !final(err):
		s.logFailure(ctx, "reading a command to resend it again", r.ID, err)
		s.resendLater(ctx, r)
	case err == nil && cur.State == exec.CommandStarting && cur.BackendCommandID == "":
		_, _ = s.request(ctx, cur, modeResend)
	}
}

// environment merges the layers in order, a later layer winning on the same name.
func environment(layers ...map[string]string) map[string]string {
	env := map[string]string{}
	for _, l := range layers {
		maps.Copy(env, l)
	}
	return env
}

// lookupKey is a resend whose sandbox record could not be read or whose lookup by key failed, made
// or looked up again in the background, or held after its lookup failed as a defect.
type lookupKey struct {
	tenant tenant.ID
	id     ids.CommandID
}

// lookups holds the resends of lookupKey, with the cause callers are given meanwhile.
type lookups struct {
	mu sync.Mutex
	m  map[lookupKey]lookup
}

type lookup struct {
	why error
	// defect says the lookup failed as a defect; it is not made again in this process.
	defect bool
}

func (l *lookups) entries() map[lookupKey]lookup {
	if l.m == nil {
		l.m = map[lookupKey]lookup{}
	}
	return l.m
}

// set records k's cause unless k failed as a defect, and reports whether k was new.
func (l *lookups) set(k lookupKey, why error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := l.entries()
	old, had := m[k]
	if !old.defect {
		m[k] = lookup{why: why}
	}
	return !had
}

// hold records that k's lookup failed as a defect, with the cause callers are given from then on,
// and reports whether it was not recorded so before.
func (l *lookups) hold(k lookupKey, why error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := l.entries()
	if m[k].defect {
		return false
	}
	m[k] = lookup{why: why, defect: true}
	return true
}

// pending returns k's cause while it waits in the background or is held after a defect, else nil.
func (l *lookups) pending(k lookupKey) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m[k].why
}

// done forgets k unless it is held after a defect.
func (l *lookups) done(k lookupKey) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.m[k].defect {
		delete(l.m, k)
	}
}

// lookUp decides a resend that did not start, with why, by looking the command up by key: found, it
// is tracked as a start whose outcome is not known; not found, it did not start; the backend sandbox
// or the command not there, it ends lost. When the lookup fails because the backend is unreachable,
// the record stays starting and the lookup is made again in the background; any other failure is a
// defect, settled by holdDefect.
func (s *Service) lookUp(ctx context.Context, r Record, why error) (exec.StartResult, error) {
	backendID, err := s.findByKey(ctx, r)
	switch {
	case err == nil:
		return s.settleLookup(ctx, r, backendID, why)
	case errors.Is(err, sandbox.ErrRuntimeUnavailable):
		return s.lookLater(ctx, r, why, err), nil
	case ctx.Err() != nil:
		return exec.StartResult{}, fmt.Errorf("command: looking %s up by key: %w", r.ID, ctx.Err())
	case notThere(err):
		return s.lost(ctx, r, "ending a command that is not there as lost")
	}
	return s.holdDefect(ctx, r, err), nil
}

// lookLater answers a resend whose lookup by key found the backend unreachable as a start whose
// outcome is not known, and makes the lookup again in the background every RetryInterval.
func (s *Service) lookLater(ctx context.Context, r Record, why, err error) exec.StartResult {
	s.logFailure(ctx, "looking a command up by key", r.ID, err)
	c := cause(err)
	tid, _ := tenant.FromContext(ctx)
	k := lookupKey{tenant: tid, id: r.ID}
	if s.lookups.set(k, c) {
		s.spawn(ctx, func(bg context.Context) {
			defer s.lookups.done(k)
			for s.pause(bg) {
				if s.lookAgain(bg, k, r, why) {
					return
				}
			}
		})
	}
	return unknownStart(r.ID, c)
}

// findByKey returns the id of the command the sandbox module holds under r's key in r's backend
// sandbox, where the earlier request went, or "" when it holds none.
func (s *Service) findByKey(ctx context.Context, r Record) (string, error) {
	found, err := s.sandboxes.Commands(ctx, r.BackendSandboxID, sandbox.CommandQuery{IdempotencyKey: string(r.ID)})
	switch {
	case err != nil:
		return "", err
	case len(found) == 0:
		return "", nil
	}
	return found[0].ID, nil
}

// notThere says the sandbox module answered that the sandbox or the command is not there.
func notThere(err error) bool {
	return errors.Is(err, sandbox.ErrSandboxNotFound) || errors.Is(err, sandbox.ErrCommandNotFound)
}

// holdDefect settles a lookup by key that failed as a defect: the defect is logged once, the record
// stays starting in its place in its main clone's queue, the lookup is not made again in this
// process, and this and every later Start or Relaunch for the record are answered as starting with an
// outcome that is not known.
func (s *Service) holdDefect(ctx context.Context, r Record, err error) exec.StartResult {
	tid, _ := tenant.FromContext(ctx)
	c := cause(err)
	if s.lookups.hold(lookupKey{tenant: tid, id: r.ID}, c) {
		s.logDefect(ctx, "looking a command up by key", r.ID, err)
	}
	return unknownStart(r.ID, c)
}

func (s *Service) settleLookup(ctx context.Context, r Record, backendID string, why error) (exec.StartResult, error) {
	if backendID == "" {
		return s.notStarted(ctx, r, why)
	}
	return s.unknown(ctx, r, r.BackendSandboxID, backendID, errFoundByKey)
}

// lookAgain makes a failed lookup again under r's key and settles it as lookUp does, and reports
// whether it is over: answered, failed other than because the backend is unreachable, or the record
// is no longer a starting one without a backend command id.
func (s *Service) lookAgain(ctx context.Context, k lookupKey, r Record, why error) bool {
	unlock, err := s.keys.lock(ctx, lockKey{tenant: k.tenant, key: r.Key})
	if err != nil {
		return true
	}
	defer unlock()
	cur, err := s.records.Command(ctx, r.ID)
	switch {
	case errors.Is(err, exec.ErrNoSuchCommand):
		return true
	case err != nil:
		s.logFailure(ctx, "reading a command to look it up by key again", r.ID, err)
		return false
	case cur.State != exec.CommandStarting || cur.BackendCommandID != "":
		return true
	}
	backendID, err := s.findByKey(ctx, cur)
	switch {
	case err == nil:
		_, _ = s.settleLookup(ctx, cur, backendID, why)
	case errors.Is(err, sandbox.ErrRuntimeUnavailable):
		s.logFailure(ctx, "looking a command up by key", r.ID, err)
		s.lookups.set(k, cause(err))
		return false
	case ctx.Err() != nil:
		return true
	case notThere(err):
		_, _ = s.lost(ctx, cur, "ending a command that is not there as lost")
	default:
		s.holdDefect(ctx, cur, err)
	}
	return true
}

// accepted records a command the sandbox module started.
func (s *Service) accepted(ctx context.Context, r Record, backend string, cmd sandbox.Command) (exec.StartResult, error) {
	r.BackendSandboxID, r.BackendCommandID = backend, cmd.ID
	r.ConfirmedStarted = true
	s.track(ctx, r)
	return s.settle(ctx, r, Update{
		State:            ptr(exec.CommandRunning),
		StartedAt:        ptr(cmd.StartedAt),
		ConfirmedStarted: ptr(true),
		BackendSandboxID: ptr(backend),
		BackendCommandID: ptr(cmd.ID),
	}, exec.StartResult{ID: r.ID, State: exec.CommandRunning})
}

// unknown records the backend ids of a start whose outcome is not known; the record stays starting.
func (s *Service) unknown(ctx context.Context, r Record, backend, commandID string, why error) (exec.StartResult, error) {
	r.BackendSandboxID, r.BackendCommandID = backend, commandID
	s.track(ctx, r)
	return s.settle(ctx, r, Update{BackendSandboxID: ptr(backend), BackendCommandID: ptr(commandID)},
		exec.StartResult{ID: r.ID, State: exec.CommandStarting, Unknown: true, Cause: why})
}

// settle applies u to a starting record and returns res. A record someone else has moved on is
// answered with its state; when the service closes first, res is returned unrecorded.
func (s *Service) settle(ctx context.Context, r Record, u Update, res exec.StartResult) (exec.StartResult, error) {
	bg, cancel := s.detach(ctx)
	defer cancel()
	err := s.retry(bg, "recording the outcome of a start request", r.ID, func(c context.Context) error {
		_, err := s.records.UpdateCommand(c, r.ID, []exec.CommandState{exec.CommandStarting}, u)
		return err
	})
	switch {
	case err == nil, errors.Is(err, errClosed):
		return res, nil
	case errors.Is(err, ErrStateConflict):
		return s.current(bg, r.ID)
	}
	return exec.StartResult{}, err
}

// notStarted settles a command that definitely did not start: a record never queued is deleted,
// which frees its key, and the caller gets why; a queued one ends lost and never confirmed started.
// A record someone else has moved on is answered with its state. The main clone queue moves on.
func (s *Service) notStarted(ctx context.Context, r Record, why error) (exec.StartResult, error) {
	if r.Queued {
		return s.lost(ctx, r, "ending a queued command that did not start")
	}
	bg, cancel := s.detach(ctx)
	defer cancel()
	err := s.retry(bg, "deleting a command that did not start", r.ID, func(c context.Context) error {
		return s.records.DeleteCommand(c, r.ID)
	})
	s.nextTurn(bg, r)
	switch {
	case err == nil:
		return exec.StartResult{}, why
	case errors.Is(err, ErrStateConflict):
		return s.current(bg, r.ID)
	}
	return exec.StartResult{}, err
}

// lost ends a queued or starting record lost and never confirmed started, and answers it finished;
// what names the change in the log. A record someone else has moved on is answered with its state.
// The main clone queue moves on.
func (s *Service) lost(ctx context.Context, r Record, what string) (exec.StartResult, error) {
	bg, cancel := s.detach(ctx)
	defer cancel()
	err := s.retry(bg, what, r.ID, func(c context.Context) error {
		_, err := s.records.UpdateCommand(c, r.ID, []exec.CommandState{exec.CommandQueued, exec.CommandStarting}, Update{
			State:            ptr(exec.CommandFinished),
			FinishedAt:       ptr(s.now()),
			Reason:           ptr(exec.EndLost),
			ConfirmedStarted: ptr(false),
		})
		return err
	})
	s.nextTurn(bg, r)
	switch {
	case err == nil:
		return exec.StartResult{ID: r.ID, State: exec.CommandFinished}, nil
	case errors.Is(err, ErrStateConflict):
		return s.current(bg, r.ID)
	}
	return exec.StartResult{}, err
}

func (s *Service) current(ctx context.Context, id ids.CommandID) (exec.StartResult, error) {
	r, err := s.records.Command(ctx, id)
	if err != nil {
		return exec.StartResult{}, err
	}
	return resultOf(r), nil
}

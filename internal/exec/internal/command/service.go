package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/output"
)

const defaultInterval = 5 * time.Second

// Options are the dependencies and settings of a Service.
type Options struct {
	// Sandboxes is speed's sandbox module.
	Sandboxes sandbox.Sandboxes
	// Pinger asks the sandbox module's backend whether it is reachable now; Get and List use it for a
	// command whose output is not being read.
	Pinger sandbox.Pinger
	// Records holds the command records.
	Records Records
	// Output is the store of saved output, over the service's output directory.
	Output *output.Store
	// Delivery gives the environment of every launch.
	Delivery port.Delivery
	// Tools gives the variables added to every command.
	Tools port.Tools
	// Signer starts the sandbox's signing helper before every launch.
	Signer port.Signer
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logger receives the service log; nil discards it.
	Logger *slog.Logger
	// RetryInterval is the wait before a failed record change, read or end judgement is tried again;
	// zero or less is 5 s.
	RetryInterval time.Duration
	// TouchInterval is the shortest interval between two writes of a command's last output time;
	// zero or less is 5 s.
	TouchInterval time.Duration
}

// Service launches commands in sandboxes, tracks them and saves their output. It is safe for
// concurrent use.
type Service struct {
	sandboxes sandbox.Sandboxes
	pinger    sandbox.Pinger
	records   Records
	output    *output.Store
	delivery  port.Delivery
	tools     port.Tools
	signer    port.Signer
	now       func() time.Time
	log       *slog.Logger
	retryWait time.Duration
	touchWait time.Duration

	// openWriter opens a stream's writer; tests replace it to make writes fail.
	openWriter func(output.Key) (streamWriter, error)
	// followWait, when set, is called as a following Next of an output reader starts to wait for more
	// of its stream or for a change; tests set it to know that the wait has begun.
	followWait func()

	life     context.Context
	stop     context.CancelFunc
	keys     keyLocks
	stdin    stdinLocks
	queues   queues
	lookups  lookups
	trackers trackers
	changed  changes

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// errClosed is returned by calls made after Close, and by work Close interrupted.
var errClosed = errors.New("command: service closed")

// New returns a Service. It fails with an error naming every missing dependency among Sandboxes,
// Pinger, Records, Output, Delivery, Tools and Signer.
func New(o Options) (*Service, error) {
	var missing []string
	for _, d := range []struct {
		name string
		nil  bool
	}{
		{"Sandboxes", o.Sandboxes == nil},
		{"Pinger", o.Pinger == nil},
		{"Records", o.Records == nil},
		{"Output", o.Output == nil},
		{"Delivery", o.Delivery == nil},
		{"Tools", o.Tools == nil},
		{"Signer", o.Signer == nil},
	} {
		if d.nil {
			missing = append(missing, d.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("command: missing %s", strings.Join(missing, ", "))
	}
	s := &Service{
		sandboxes: o.Sandboxes,
		pinger:    o.Pinger,
		records:   o.Records,
		output:    o.Output,
		delivery:  o.Delivery,
		tools:     o.Tools,
		signer:    o.Signer,
		now:       o.Now,
		log:       o.Logger,
		retryWait: o.RetryInterval,
		touchWait: o.TouchInterval,

		openWriter: storeWriter(o.Output),
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	if s.retryWait <= 0 {
		s.retryWait = defaultInterval
	}
	if s.touchWait <= 0 {
		s.touchWait = defaultInterval
	}
	s.life, s.stop = context.WithCancel(context.Background())
	return s, nil
}

// Close stops the work the service runs in the background, the reading tasks and the judgements of
// commands' ends among it, and waits for it to end. Stream writers are closed without finishing, so a
// follower of an unfinished stream gets an error, not io.EOF. Calls made afterwards fail. It is safe
// to call more than once.
func (s *Service) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	s.stop()
	s.wg.Wait()
	return nil
}

func (s *Service) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// detach returns a context that keeps ctx's values, the tenant among them, and ends only when the
// service closes.
func (s *Service) detach(ctx context.Context) (context.Context, context.CancelFunc) {
	c, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(s.life, cancel)
	return c, func() {
		stop()
		cancel()
	}
}

// spawn runs fn in the background with a context detached from ctx that carries the service's logger
// for what fn calls; Close waits for it. After Close it does nothing.
func (s *Service) spawn(ctx context.Context, fn func(context.Context)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	bg, cancel := s.detach(log.WithLogger(ctx, s.log))
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		fn(bg)
	}()
}

// retry runs change until it succeeds or fails in a way another try cannot change (final). Other
// failures are logged and tried again after RetryInterval; when ctx ends first it returns errClosed.
func (s *Service) retry(ctx context.Context, what string, id ids.CommandID, change func(context.Context) error) error {
	for {
		err := change(ctx)
		if err == nil || final(err) {
			return err
		}
		s.logFailure(ctx, what, id, err)
		if !s.pause(ctx) {
			return errClosed
		}
	}
}

// final says another try cannot change a failure with err: a state conflict, a missing record, an
// invalid request or a missing tenant.
func final(err error) bool {
	return errors.Is(err, ErrStateConflict) || errors.Is(err, exec.ErrNoSuchCommand) ||
		errors.Is(err, exec.ErrNoSuchSandbox) || errors.Is(err, exec.ErrInvalidRequest) ||
		errors.Is(err, tenant.ErrNoTenantInContext)
}

// pause waits RetryInterval and reports true, or reports false when ctx ends first.
func (s *Service) pause(ctx context.Context) bool {
	t := time.NewTimer(s.retryWait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// logFailure logs a failure with its class and the ids only. err's text stays out: it may carry the
// sandbox module's words or host paths, and sessions can read the service log.
func (s *Service) logFailure(ctx context.Context, what string, id ids.CommandID, err error) {
	tid, _ := tenant.FromContext(ctx)
	s.log.WarnContext(ctx, "command: "+what,
		slog.String("tenant", string(tid)), slog.String("command", string(id)),
		slog.String("class", className(err)))
}

// logDefect logs a defect at error level with its class and the ids only, as logFailure does.
func (s *Service) logDefect(ctx context.Context, what string, id ids.CommandID, err error) {
	tid, _ := tenant.FromContext(ctx)
	s.log.ErrorContext(ctx, "command: defect: "+what,
		slog.String("tenant", string(tid)), slog.String("command", string(id)),
		slog.String("class", className(err)))
}

var classes = []struct {
	err  error
	name string
}{
	{sandbox.ErrRuntimeUnavailable, "runtime unavailable"},
	{sandbox.ErrStateConflict, "state conflict"},
	{sandbox.ErrSandboxNotFound, "sandbox not found"},
	{sandbox.ErrCommandNotFound, "command not found"},
	{sandbox.ErrIdempotencyConflict, "idempotency conflict"},
	{sandbox.ErrInvalidRequest, "invalid request"},
	{sandbox.ErrSandboxBusy, "sandbox busy"},
	{sandbox.ErrSupervisorUnavailable, "supervisor unavailable"},
	{ErrStateConflict, "record state conflict"},
	{output.ErrCorrupt, "corrupt output file"},
	{output.ErrWriterBroken, "broken output writer"},
	{context.DeadlineExceeded, "deadline exceeded"},
	{context.Canceled, "cancelled"},
}

// className names the class of err for the log and for callers, never its text.
func className(err error) string {
	for _, c := range classes {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "unclassified"
}

// cause words an error of the sandbox module for a caller: it matches exec.ErrBackendUnavailable
// when the runtime is unavailable and no sentinel otherwise.
func cause(err error) error {
	if errors.Is(err, sandbox.ErrRuntimeUnavailable) {
		return fmt.Errorf("command: the sandbox module is unreachable: %w", exec.ErrBackendUnavailable)
	}
	return errors.New("command: the sandbox module answered: " + className(err))
}

// outputFailure words a failure of the output store for a caller: the command, the stream and the
// failure's class, never the store's text, which names host paths.
func outputFailure(doing string, id ids.CommandID, stream string, err error) error {
	return fmt.Errorf("command: %s the %s of %s: %s", doing, stream, id, className(err))
}

// lockKey is a caller's key within one tenant.
type lockKey struct {
	tenant tenant.ID
	key    ids.IdempotencyKey
}

// keyLocks lets the calls for one key run one at a time.
type keyLocks struct {
	mu sync.Mutex
	m  map[lockKey]*keyLock
	// waiting, when set, is called as a call starts to wait for a key another call holds; tests set
	// it to know that the wait has begun.
	waiting func()
}

type keyLock struct {
	held chan struct{}
	refs int
}

// lock waits until k is free or ctx ends, and returns the function that frees it.
func (l *keyLocks) lock(ctx context.Context, k lockKey) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	if l.m == nil {
		l.m = map[lockKey]*keyLock{}
	}
	kl := l.m[k]
	if kl == nil {
		kl = &keyLock{held: make(chan struct{}, 1)}
		l.m[k] = kl
	}
	kl.refs++
	l.mu.Unlock()
	unlock := func() {
		<-kl.held
		l.release(k, kl)
	}
	select {
	case kl.held <- struct{}{}:
		return unlock, nil
	default:
	}
	if l.waiting != nil {
		l.waiting()
	}
	select {
	case kl.held <- struct{}{}:
		return unlock, nil
	case <-ctx.Done():
		l.release(k, kl)
		return nil, ctx.Err()
	}
}

func (l *keyLocks) release(k lockKey, kl *keyLock) {
	l.mu.Lock()
	defer l.mu.Unlock()
	kl.refs--
	if kl.refs == 0 {
		delete(l.m, k)
	}
}

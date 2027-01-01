package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

var (
	_ exec.Sandboxes = (*Service)(nil)
	_ port.Signer    = (*Service)(nil)
	_ port.Lifecycle = (*Service)(nil)
)

// Config holds what New needs; every field is required.
type Config struct {
	Sandboxes sandbox.Sandboxes
	// Pinger is the sandbox module's probe of the backend, which it provides beside Sandboxes.
	Pinger   sandbox.Pinger
	Records  Records
	Paths    port.Paths
	Delivery port.Delivery
	Tools    port.Tools
	External port.External
	Clock    clock.Clock
	// UID and GID are the service process's user and group, the identity commands run as.
	UID, GID uint32
	// ProgramDir and MountSources are exec.Options.ProgramDir and exec.Options.MountSources.
	ProgramDir   string
	MountSources []exec.MountSource
}

// Service manages sandboxes in the sandbox module and in exec's records.
type Service struct {
	cfg Config
	// programSource is the name of the mount source whose root is cfg.ProgramDir.
	programSource string
	turns         turnTable
	signers       signerArgvs
	// signerPoll is how often cancelSigner asks whether the signing helper has ended.
	signerPoll time.Duration
}

// New returns a Service, or an error naming every problem of c.
func New(c Config) (*Service, error) {
	var errs []error
	missing := func(name string, isNil bool) {
		if isNil {
			errs = append(errs, fmt.Errorf("lifecycle config: %s is nil", name))
		}
	}
	missing("Sandboxes", c.Sandboxes == nil)
	missing("Pinger", c.Pinger == nil)
	missing("Records", c.Records == nil)
	missing("Paths", c.Paths == nil)
	missing("Delivery", c.Delivery == nil)
	missing("Tools", c.Tools == nil)
	missing("External", c.External == nil)
	missing("Clock", c.Clock == nil)
	if c.UID == 0 {
		errs = append(errs, errors.New("lifecycle config: UID is 0"))
	}
	if c.GID == 0 {
		errs = append(errs, errors.New("lifecycle config: GID is 0"))
	}
	program, ok := programSource(c.ProgramDir, c.MountSources)
	if !ok {
		errs = append(errs, fmt.Errorf("lifecycle config: ProgramDir %q is not the root of a non-project mount source", c.ProgramDir))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &Service{
		cfg:           c,
		programSource: program,
		turns:         turnTable{m: map[ids.SandboxID]*turn{}},
		signers:       signerArgvs{m: map[ids.SandboxID][]string{}},
		signerPoll:    defaultSignerPoll,
	}, nil
}

func programSource(dir string, sources []exec.MountSource) (string, bool) {
	if dir == "" {
		return "", false
	}
	for _, s := range sources {
		if !s.Projects && s.Root == dir {
			return s.Name, true
		}
	}
	return "", false
}

func (s *Service) now() time.Time { return clock.NowUTC(s.cfg.Clock) }

func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

// resolve returns the record of the sandbox ref names: the one with the id, or the project's
// undestroyed dedicated sandbox.
func (s *Service) resolve(ctx context.Context, ref exec.SandboxRef) (SandboxRecord, error) {
	if err := ref.Validate(); err != nil {
		return SandboxRecord{}, err
	}
	if err := requireTenant(ctx); err != nil {
		return SandboxRecord{}, err
	}
	var rec SandboxRecord
	err := s.cfg.Records.View(ctx, func(_ context.Context, tx RecordTx) (err error) {
		if ref.ID != "" {
			rec, err = tx.GetSandbox(ref.ID)
		} else {
			rec, err = tx.DedicatedSandbox(ref.DedicatedOf)
		}
		return err
	})
	return rec, err
}

// take waits for the sandbox's turn, reads its record in it and returns the function that ends the
// turn; on an error the turn is not held.
func (s *Service) take(ctx context.Context, id ids.SandboxID) (SandboxRecord, func(), error) {
	if err := requireTenant(ctx); err != nil {
		return SandboxRecord{}, nil, err
	}
	release, err := s.turns.acquire(ctx, id)
	if err != nil {
		return SandboxRecord{}, nil, err
	}
	rec, err := s.resolve(ctx, exec.ByID(id))
	if err != nil {
		release()
		return SandboxRecord{}, nil, err
	}
	return rec, release, nil
}

// turn is the queue of one sandbox id: ch holds the token of the running operation.
type turn struct {
	ch   chan struct{}
	refs int
}

type turnTable struct {
	mu sync.Mutex
	m  map[ids.SandboxID]*turn
}

// acquire waits for the sandbox's turn and returns the function that ends it. A wait ends with
// ctx's error when ctx ends first.
func (t *turnTable) acquire(ctx context.Context, id ids.SandboxID) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	e := t.m[id]
	if e == nil {
		e = &turn{ch: make(chan struct{}, 1)}
		t.m[id] = e
	}
	e.refs++
	t.mu.Unlock()

	select {
	case e.ch <- struct{}{}:
		return func() {
			<-e.ch
			t.drop(id, e)
		}, nil
	case <-ctx.Done():
		t.drop(id, e)
		return nil, ctx.Err()
	}
}

func (t *turnTable) drop(id ids.SandboxID, e *turn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e.refs--; e.refs == 0 {
		delete(t.m, id)
	}
}

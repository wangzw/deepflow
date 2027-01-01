package token

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// HolderKind is the kind of the holder under which the keeper reads a
// credential; it equals the external module's name.
const HolderKind = "external"

// Store is what the keeper needs from the module's tables. ctx carries the
// tenant and each method commits in its own transaction.
type Store interface {
	// ForgeCredential returns the credential id recorded for the forge, "" when
	// none is recorded.
	ForgeCredential(ctx context.Context, forgeURL string) (string, error)
	// RecordForgeCredential records id for the forge, replacing an earlier one.
	RecordForgeCredential(ctx context.Context, forgeURL, id string) error
	// TokenState returns the stored token state; a forge never recorded is valid.
	TokenState(ctx context.Context, forgeURL string) (invalid bool, failure external.TokenFailure, err error)
	// SetTokenState writes the token state and, when invalid differs from the
	// stored value, appends one change per confirmed project of the forge at
	// at. It reports whether the state flipped.
	SetTokenState(ctx context.Context, forgeURL string, invalid bool, failure external.TokenFailure, at time.Time) (bool, error)
}

// Roster lists the tenants; speed's tenant.Catalog satisfies it.
type Roster interface {
	List(ctx context.Context) ([]tenant.Tenant, error)
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

// Options configures a Keeper.
type Options struct {
	Clock       clock.Clock
	Credentials credential.Credentials
	Uses        credential.Uses
	Store       Store
	Roster      Roster
	// Wake is called, without blocking, after the gate's token state changes;
	// nil is allowed.
	Wake func()
	// Logger receives log lines that hold no token; nil discards them.
	Logger *slog.Logger
}

// Keeper holds the forge tokens in memory, keeps the credential copy in line
// with them, gates requests and records the token state. It is safe for
// concurrent use.
type Keeper struct {
	opts Options
	gate *gate
	// run fetches a token; tests replace it.
	run func(ctx context.Context, f forge.Forge) (string, error)

	mu     sync.RWMutex
	forges map[string]*forgeSource
}

// New returns a Keeper with no forge.
func New(o Options) *Keeper {
	k := &Keeper{opts: o, run: runToken, forges: map[string]*forgeSource{}}
	k.gate = newGate(o.Clock, k.held, o.Wake)
	return k
}

// AddForge registers a supported forge by its URL; adding one twice replaces
// it. Call it before the keeper is used.
func (k *Keeper) AddForge(f forge.Forge) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.forges[f.URL()] = &forgeSource{forge: f, credLock: make(chan struct{}, 1)}
}

// Source returns the token source.
func (k *Keeper) Source() forge.TokenSource { return source{k} }

// Gate returns the request gate.
func (k *Keeper) Gate() forge.Gate { return k.gate }

func (k *Keeper) forgeSource(forgeURL string) *forgeSource {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.forges[forgeURL]
}

// held returns the digest of the token held for the forge.
func (k *Keeper) held(forgeURL string) (digest, bool) {
	fs := k.forgeSource(forgeURL)
	if fs == nil {
		return digest{}, false
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if !fs.has {
		return digest{}, false
	}
	return digestOf(fs.token), true
}

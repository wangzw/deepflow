package token

import (
	"context"
	"fmt"
	"sync"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// forgeSource is one forge's token and the run in flight.
type forgeSource struct {
	forge forge.Forge

	// credLock serialises the credential steps of the forge; it holds one slot
	// so a waiting caller can give up with its ctx.
	credLock chan struct{}

	mu     sync.Mutex
	token  string
	has    bool
	flight *flight
}

// flight is one run of the token command that every waiting caller shares.
type flight struct {
	done  chan struct{}
	token string
	err   error
}

// source implements forge.TokenSource.
type source struct{ k *Keeper }

// Token implements forge.TokenSource.
func (s source) Token(ctx context.Context, forgeURL string) (string, error) {
	return s.get(ctx, forgeURL, false)
}

// Refresh implements forge.TokenSource.
func (s source) Refresh(ctx context.Context, forgeURL string) (string, error) {
	return s.get(ctx, forgeURL, true)
}

func (s source) get(ctx context.Context, forgeURL string, force bool) (string, error) {
	fs := s.k.forgeSource(forgeURL)
	if fs == nil {
		return "", fmt.Errorf("%w: %s", external.ErrUnknownForge, forgeURL)
	}
	fs.mu.Lock()
	if !force && fs.has {
		token := fs.token
		fs.mu.Unlock()
		return token, nil
	}
	fl := fs.flight
	if fl == nil {
		fl = &flight{done: make(chan struct{})}
		fs.flight = fl
		go s.k.runFlight(context.WithoutCancel(ctx), fs, fl)
	}
	fs.mu.Unlock()

	select {
	case <-fl.done:
		return fl.token, fl.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// runFlight runs the command under its own limit, independent of the starting caller's
// cancellation, and publishes the outcome: success replaces the held token, failure
// clears it.
func (k *Keeper) runFlight(ctx context.Context, fs *forgeSource, fl *flight) {
	token, err := k.run(ctx, fs.forge)
	fs.mu.Lock()
	if err != nil {
		fs.token, fs.has = "", false
	} else {
		fs.token, fs.has = token, true
	}
	fs.flight = nil
	fs.mu.Unlock()
	fl.token, fl.err = token, err
	close(fl.done)
}

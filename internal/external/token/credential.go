package token

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"
	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	staticKind  = "static"
	holderAlias = "token"
)

// credentialLocks serialises the credential steps of each forge source; an
// entry is a one-slot channel so a waiting caller can give up with its ctx.
var credentialLocks = struct {
	sync.Mutex
	m map[*forgeSource]chan struct{}
}{m: map[*forgeSource]chan struct{}{}}

// UpdateCredential brings the forge's token credential in line with the token
// the source holds, running the token command when none is held: it registers
// the credential, replaces a different value, replaces and enables a disabled
// one, and changes nothing when the value is equal. A failed fetch returns its
// *external.TokenError and changes nothing; a failure of the store or the
// credential module is returned wrapped and matches none of external's
// sentinels; an unknown forge gives an error wrapping external.ErrUnknownForge.
// The token state is left unchanged. The credential steps of one forge,
// ForgeTokenCredential's included, run one at a time; a caller still waiting
// when ctx ends gets ctx.Err().
func (k *Keeper) UpdateCredential(ctx context.Context, forgeURL string) error {
	fs, unlock, err := k.lockCredential(ctx, forgeURL)
	if err != nil {
		return err
	}
	defer unlock()
	token, err := k.Source().Token(ctx, forgeURL)
	if err != nil {
		return err
	}
	if err = k.syncCredential(ctx, fs.forge, token); err != nil {
		return err
	}
	k.gate.credentialUpdated(forgeURL, digestOf(token))
	return nil
}

// ForgeTokenCredential implements external.Materials.ForgeTokenCredential: it
// returns the id of the forge's recorded credential whatever its state, or runs
// the token command once and registers the credential. A failed fetch returns
// its *external.TokenError and changes neither the credential nor the token
// state; an unknown forge gives an error wrapping external.ErrUnknownForge. The
// token is never returned.
func (k *Keeper) ForgeTokenCredential(ctx context.Context, forgeURL string) (string, error) {
	fs, unlock, err := k.lockCredential(ctx, forgeURL)
	if err != nil {
		return "", err
	}
	defer unlock()
	id, c, err := k.recordedCredential(ctx, forgeURL)
	if err != nil {
		return "", err
	}
	if c != nil {
		return id, nil
	}
	token, err := k.Source().Refresh(ctx, forgeURL)
	if err != nil {
		return "", err
	}
	if id, err = k.register(ctx, fs.forge, id, token); err != nil {
		return "", err
	}
	k.gate.credentialUpdated(forgeURL, digestOf(token))
	return id, nil
}

// disableCredential disables the forge's recorded credential; it does nothing
// when none is recorded or the recorded one no longer exists.
func (k *Keeper) disableCredential(ctx context.Context, forgeURL string) error {
	_, unlock, err := k.lockCredential(ctx, forgeURL)
	if err != nil {
		return err
	}
	defer unlock()
	id, err := k.opts.Store.ForgeCredential(ctx, forgeURL)
	if err != nil {
		return fmt.Errorf("reading the token credential id of %s: %w", forgeURL, err)
	}
	if id == "" {
		return nil
	}
	if err = k.opts.Credentials.Disable(ctx, id); err != nil && !errors.Is(err, credential.ErrNotFound) {
		return fmt.Errorf("disabling token credential %s of %s: %w", id, forgeURL, err)
	}
	return nil
}

func (k *Keeper) lockCredential(ctx context.Context, forgeURL string) (*forgeSource, func(), error) {
	fs := k.forgeSource(forgeURL)
	if fs == nil {
		return nil, nil, fmt.Errorf("%w: %s", external.ErrUnknownForge, forgeURL)
	}
	credentialLocks.Lock()
	lock := credentialLocks.m[fs]
	if lock == nil {
		lock = make(chan struct{}, 1)
		credentialLocks.m[fs] = lock
	}
	credentialLocks.Unlock()
	select {
	case lock <- struct{}{}:
		return fs, func() { <-lock }, nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

// recordedCredential returns the recorded id and the credential's view; the
// view is nil when no id is recorded or the credential does not exist.
func (k *Keeper) recordedCredential(ctx context.Context, forgeURL string) (string, *credential.Credential, error) {
	id, err := k.opts.Store.ForgeCredential(ctx, forgeURL)
	if err != nil {
		return "", nil, fmt.Errorf("reading the token credential id of %s: %w", forgeURL, err)
	}
	if id == "" {
		return "", nil, nil
	}
	c, err := k.opts.Credentials.Get(ctx, id)
	switch {
	case errors.Is(err, credential.ErrNotFound):
		return id, nil, nil
	case err != nil:
		return "", nil, fmt.Errorf("reading token credential %s of %s: %w", id, forgeURL, err)
	}
	return id, &c, nil
}

func (k *Keeper) syncCredential(ctx context.Context, f forge.Forge, token string) error {
	forgeURL := f.URL()
	id, c, err := k.recordedCredential(ctx, forgeURL)
	if err != nil {
		return err
	}
	if c == nil {
		_, err = k.register(ctx, f, id, token)
		return err
	}
	switch c.Unavailable {
	case "":
		var v credential.Value
		if v, err = k.currentValue(ctx, forgeURL, id); err != nil {
			return err
		}
		if subtle.ConstantTimeCompare(v.Fields[external.CredentialFieldPassword], []byte(token)) == 1 {
			return nil
		}
		return k.replace(ctx, f, id, token)
	case credential.UnavailableDisabled:
		if err = k.replace(ctx, f, id, token); err != nil {
			return err
		}
		if err = k.opts.Credentials.Enable(ctx, id); err != nil {
			return fmt.Errorf("enabling token credential %s of %s: %w", id, forgeURL, err)
		}
		return nil
	default:
		return fmt.Errorf("token credential %s of %s is unavailable: %s", id, forgeURL, c.Unavailable)
	}
}

// currentValue reads the credential's value through the holder. A holder that
// does not reach the credential, because its alias is missing or still names an
// earlier credential, holds it again once.
func (k *Keeper) currentValue(ctx context.Context, forgeURL, id string) (credential.Value, error) {
	h := holderOf(forgeURL)
	v, err := k.opts.Uses.Value(ctx, h, holderAlias)
	if errors.Is(err, credential.ErrNotFound) || errors.Is(err, credential.ErrUnavailable) {
		if err = k.hold(ctx, forgeURL, id); err != nil {
			return credential.Value{}, err
		}
		v, err = k.opts.Uses.Value(ctx, h, holderAlias)
	}
	if err != nil {
		return credential.Value{}, fmt.Errorf("reading the value of token credential %s of %s: %w", id, forgeURL, err)
	}
	return v, nil
}

// register creates the credential under id, or under a fresh id recorded first
// when id is empty or still referenced, and holds it.
func (k *Keeper) register(ctx context.Context, f forge.Forge, id, token string) (string, error) {
	forgeURL := f.URL()
	var err error
	if id == "" {
		if id, err = k.newCredentialID(ctx, forgeURL); err != nil {
			return "", err
		}
	}
	err = k.create(ctx, f, id, token)
	// ErrIDTaken also matches ErrInvalidSpec, so it is tested before anything else.
	if errors.Is(err, credential.ErrIDTaken) {
		if id, err = k.newCredentialID(ctx, forgeURL); err != nil {
			return "", err
		}
		err = k.create(ctx, f, id, token)
	}
	switch {
	case errors.Is(err, credential.ErrNameTaken):
		return "", fmt.Errorf("registering the token credential of %s: another credential is named %q: %w",
			forgeURL, credentialName(forgeURL), err)
	case err != nil:
		return "", fmt.Errorf("registering token credential %s of %s: %w", id, forgeURL, err)
	}
	if err = k.hold(ctx, forgeURL, id); err != nil {
		return "", err
	}
	return id, nil
}

func (k *Keeper) newCredentialID(ctx context.Context, forgeURL string) (string, error) {
	id := uuid.NewString()
	if err := k.opts.Store.RecordForgeCredential(ctx, forgeURL, id); err != nil {
		return "", fmt.Errorf("recording the token credential id of %s: %w", forgeURL, err)
	}
	return id, nil
}

func (k *Keeper) create(ctx context.Context, f forge.Forge, id, token string) error {
	_, err := k.opts.Credentials.Create(ctx, credential.Spec{
		ID:     id,
		Name:   credentialName(f.URL()),
		Kind:   staticKind,
		Fields: credentialFields(f, token),
	})
	return err
}

func (k *Keeper) replace(ctx context.Context, f forge.Forge, id, token string) error {
	if _, err := k.opts.Credentials.Replace(ctx, id, credentialFields(f, token)); err != nil {
		return fmt.Errorf("replacing the value of token credential %s of %s: %w", id, f.URL(), err)
	}
	return nil
}

func (k *Keeper) hold(ctx context.Context, forgeURL, id string) error {
	uses := map[string]credential.Use{holderAlias: {Credential: id}}
	if err := k.opts.Uses.Hold(ctx, holderOf(forgeURL), credential.HoldOptions{}, uses); err != nil {
		return fmt.Errorf("holding token credential %s of %s: %w", id, forgeURL, err)
	}
	return nil
}

func credentialFields(f forge.Forge, token string) map[string][]byte {
	return map[string][]byte{
		external.CredentialFieldUsername: []byte(f.TokenUsername()),
		external.CredentialFieldPassword: []byte(token),
	}
}

func credentialName(forgeURL string) string { return "forge token " + forgeURL }

func holderOf(forgeURL string) credential.Holder {
	return credential.Holder{Kind: HolderKind, ID: "forge-token:" + forgeURL}
}

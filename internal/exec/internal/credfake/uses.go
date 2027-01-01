package credfake

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/vislake/speed/pkg/credential"
)

type uses struct{ f *Fake }

var _ credential.Uses = uses{}

// Preview answers an error wrapping credential.ErrUnsupported.
func (uses) Preview(context.Context, credential.HoldOptions, map[string]credential.Use) (map[string]credential.DirRef, error) {
	return nil, unsupported("Preview")
}

// Hold replaces the complete set of uses of h; an empty set keeps the holder
// without uses. A new alias, or one pointed at another credential, must name
// an existing credential of the tenant, otherwise it answers
// credential.ErrInvalidUse; params and a renew-before ratio outside (0, 1)
// answer it too. HoldOptions are not checked.
func (u uses) Hold(ctx context.Context, h credential.Holder, _ credential.HoldOptions, set map[string]credential.Use) error {
	t, err := u.f.enter(ctx, Call{Method: MethodHold, Holder: h})
	if err != nil {
		return err
	}
	f := u.f
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.holders[t][h]
	next := make(map[string]held, len(set))
	for _, alias := range slices.Sorted(maps.Keys(set)) {
		use := set[alias]
		if inside := use.RenewBefore > 0 && use.RenewBefore < 1; use.RenewBefore != 0 && !inside {
			return fmt.Errorf("%w: alias %q: renew-before %v is outside (0, 1)", credential.ErrInvalidUse, alias,
				use.RenewBefore)
		}
		if len(use.Params) > 0 {
			return fmt.Errorf("%w: alias %q: credential %q takes no params", credential.ErrInvalidUse, alias,
				use.Credential)
		}
		if _, ok := f.creds[t][use.Credential]; ok {
			next[alias] = held{use: cloneUse(use)}
			continue
		}
		if old, ok := cur[alias]; ok && old.deleted && old.use.Credential == use.Credential {
			next[alias] = held{use: cloneUse(use), deleted: true}
			continue
		}
		return fmt.Errorf("%w: alias %q: credential %q does not exist", credential.ErrInvalidUse, alias,
			use.Credential)
	}
	if f.holders[t] == nil {
		f.holders[t] = map[credential.Holder]map[string]held{}
	}
	f.holders[t][h] = next
	return nil
}

// Value returns the current fields and version of the credential behind
// alias. It answers credential.ErrNotFound for an alias h does not hold,
// credential.ErrInvalidUse for a signing credential, and
// credential.ErrUnavailable while the credential cannot be handed out or
// after it was deleted.
func (u uses) Value(ctx context.Context, h credential.Holder, alias string) (credential.Value, error) {
	t, err := u.f.enter(ctx, Call{Method: MethodValue, Holder: h, Alias: alias})
	if err != nil {
		return credential.Value{}, err
	}
	f := u.f
	f.mu.Lock()
	defer f.mu.Unlock()
	use, ok := f.holders[t][h][alias]
	if !ok {
		return credential.Value{}, fmt.Errorf("%w: holder %s/%s has no alias %q", credential.ErrNotFound, h.Kind,
			h.ID, alias)
	}
	e, ok := f.creds[t][use.use.Credential]
	if use.deleted || !ok {
		return credential.Value{}, fmt.Errorf("%w: alias %q of holder %s/%s: reason %q", credential.ErrUnavailable,
			alias, h.Kind, h.ID, credential.ReasonDeleted)
	}
	if e.view.Form != credential.FormValue {
		return credential.Value{}, fmt.Errorf("%w: alias %q of holder %s/%s points at a %s credential",
			credential.ErrInvalidUse, alias, h.Kind, h.ID, e.view.Form)
	}
	if reason := e.unavailable(); reason != "" {
		return credential.Value{}, fmt.Errorf("%w: alias %q of holder %s/%s: reason %q", credential.ErrUnavailable,
			alias, h.Kind, h.ID, reason)
	}
	return credential.Value{Fields: cloneFields(e.fields), Version: e.view.Version}, nil
}

// Refresh answers an error wrapping credential.ErrUnsupported.
func (uses) Refresh(context.Context, credential.Holder) error {
	return unsupported("Refresh")
}

// Snapshot answers an error wrapping credential.ErrUnsupported.
func (uses) Snapshot(context.Context, credential.Holder) (credential.Snapshot, error) {
	return credential.Snapshot{}, unsupported("Snapshot")
}

// Directory answers an error wrapping credential.ErrUnsupported.
func (uses) Directory(context.Context, credential.Holder, string) (credential.DirRef, error) {
	return credential.DirRef{}, unsupported("Directory")
}

// Release removes h and its uses; it answers nil when there is no such holder.
func (u uses) Release(ctx context.Context, h credential.Holder) error {
	t, err := u.f.enter(ctx, Call{Method: MethodRelease, Holder: h})
	if err != nil {
		return err
	}
	u.f.mu.Lock()
	defer u.f.mu.Unlock()
	delete(u.f.holders[t], h)
	return nil
}

// Sequences answers an error wrapping credential.ErrUnsupported.
func (uses) Sequences(context.Context, string, credential.Cursor, int) ([]credential.HolderSequence, credential.Cursor, error) {
	return nil, "", unsupported("Sequences")
}

// Keys answers an error wrapping credential.ErrUnsupported.
func (uses) Keys(context.Context, credential.Holder, string) ([]credential.PublicKey, error) {
	return nil, unsupported("Keys")
}

// Sign answers an error wrapping credential.ErrUnsupported.
func (uses) Sign(context.Context, credential.Holder, string, credential.SignRequest) ([]byte, error) {
	return nil, unsupported("Sign")
}

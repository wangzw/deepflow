package token

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/external"
)

// BeginRound starts an observation round of the forge. It runs the token
// command; when that fails it disables the forge's credential, marks the token
// unobtainable and returns the *external.TokenError. Otherwise it brings the
// credential in line with the token and answers whether the round may read the
// forge: nil when the forge is valid and not paused, or token-invalid with a
// probe now possible; a *external.TokenError when token-invalid with no probe
// possible; a *external.RateLimitError when paused. A credential update that
// fails is logged and the next round compares again; it does not stop the
// round while the forge is valid, and while the forge is token-invalid the
// round gets a *external.TokenError with the gate's failure, whatever an
// earlier round updated. The fetch and what follows it run under the forge's
// credential lock, one at a time with the other credential steps. An unknown
// forge gives an error wrapping external.ErrUnknownForge, and a caller whose
// ctx ends gets its error without a change of the token state.
func (k *Keeper) BeginRound(ctx context.Context, forgeURL string) error {
	fs, unlock, err := k.lockCredential(ctx, forgeURL)
	if err != nil {
		return err
	}
	fetched, err := k.roundCredential(ctx, fs, forgeURL)
	unlock()
	switch {
	case !fetched, err != nil && ctx.Err() != nil:
		return err
	case err != nil:
		k.logger().WarnContext(ctx, "updating the forge token credential failed", "forge", forgeURL, "class", credentialClass(err))
		if invalid, failure, _ := k.gate.tokenState(forgeURL); invalid {
			return &external.TokenError{Failure: failure, Text: "the token credential was not updated in this round"}
		}
	}
	return k.gate.check(forgeURL)
}

// roundCredential refreshes the token and brings the credential in line with
// it; when the token command fails it disables the credential and marks the
// token invalid instead. fetched reports whether the refresh succeeded. The
// caller holds the forge's credential lock.
func (k *Keeper) roundCredential(ctx context.Context, fs *forgeSource, forgeURL string) (fetched bool, err error) {
	if _, err = k.Source().Refresh(ctx, forgeURL); err != nil {
		var te *external.TokenError
		if errors.As(err, &te) {
			if derr := k.disableCredential(ctx, forgeURL); derr != nil {
				k.logger().WarnContext(ctx, "disabling the forge token credential failed", "forge", forgeURL, "class", credentialClass(derr))
			}
			k.gate.markInvalid(forgeURL, te.Failure)
		}
		return false, err
	}
	return true, k.updateCredential(ctx, fs, forgeURL)
}

func (k *Keeper) logger() *slog.Logger {
	if k.opts.Logger != nil {
		return k.opts.Logger
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// credentialClass names the class of a credential step's failure for the log.
func credentialClass(err error) string {
	return errclass.Of(err,
		errclass.Named{Err: credential.ErrNotFound, Name: "not-found"},
		errclass.Named{Err: credential.ErrUnavailable, Name: "unavailable"},
		errclass.Named{Err: credential.ErrIDTaken, Name: "id-taken"},
		errclass.Named{Err: credential.ErrNameTaken, Name: "name-taken"},
	)
}

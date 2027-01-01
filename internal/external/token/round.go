package token

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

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
// earlier round updated. An unknown forge gives an error wrapping
// external.ErrUnknownForge, and a caller whose ctx ends gets its error without
// a change of the token state.
func (k *Keeper) BeginRound(ctx context.Context, forgeURL string) error {
	if k.forgeSource(forgeURL) == nil {
		return fmt.Errorf("%w: %s", external.ErrUnknownForge, forgeURL)
	}
	if _, err := k.Source().Refresh(ctx, forgeURL); err != nil {
		var te *external.TokenError
		if !errors.As(err, &te) {
			return err
		}
		if derr := k.disableCredential(ctx, forgeURL); derr != nil {
			k.logger().WarnContext(ctx, "disabling the forge token credential failed", "forge", forgeURL, "error", derr)
		}
		k.gate.markInvalid(forgeURL, te.Failure)
		return err
	}
	if err := k.UpdateCredential(ctx, forgeURL); err != nil {
		if ctx.Err() != nil {
			return err
		}
		k.logger().WarnContext(ctx, "updating the forge token credential failed", "forge", forgeURL, "error", err)
		if invalid, failure, _ := k.gate.tokenState(forgeURL); invalid {
			return &external.TokenError{Failure: failure, Text: "the token credential was not updated in this round"}
		}
	}
	return k.gate.check(forgeURL)
}

func (k *Keeper) logger() *slog.Logger {
	if k.opts.Logger != nil {
		return k.opts.Logger
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

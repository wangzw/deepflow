package projects

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// ActionKey returns the key of the action of kind that in records about the
// project, for the actions that do not advance: kind, a slash and 32 hex
// digits of the SHA-256 of in's project, kind and identity. The same input
// handled again gives the same key; another kind, input or project gives
// another.
func ActionKey(kind core.ActionKind, in core.Input) ids.IdempotencyKey {
	sum := sha256.Sum256([]byte(string(in.Project) + "\x00" + string(in.Kind) + "\x00" + in.Identity))
	return ids.IdempotencyKey(string(kind) + "/" + hex.EncodeToString(sum[:16]))
}

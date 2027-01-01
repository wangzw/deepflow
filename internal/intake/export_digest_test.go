package intake

import (
	"context"

	"gorm.io/gorm"
)

// Exports of the digest for the external test package.
type (
	DigestPosition = digestPosition
	DigestRequest  = digestRequest
	DigestVector   = digestVector
	DigestConfig   = digestConfig
	DigestService  = digestService
)

var (
	EncodeDigestPosition = digestVector.encode
	DecodeDigestPosition = decodeDigestPosition
	ErrDigestPosition    = errDigestPosition
	NewDigester          = newDigester
)

// DigestTail calls the unexported tail of d.
func DigestTail(ctx context.Context, d *digestService, tx *gorm.DB) (digestPosition, error) {
	return d.tail(ctx, tx)
}

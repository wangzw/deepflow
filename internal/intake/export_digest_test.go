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
	DigestItems    = digestItems
	DigestItem     = digestItem
	DigestCategory = digestCategory
	Digest         = digest
)

const DigestSourceCap = digestSourceCap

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

// DigestCollect calls the unexported collect of d.
func DigestCollect(ctx context.Context, d *digestService, tx *gorm.DB, req digestRequest) (digestItems, error) {
	return d.collect(ctx, tx, req)
}

// DigestRender calls the unexported render of d.
func DigestRender(ctx context.Context, d *digestService, tx *gorm.DB, req digestRequest) (digest, error) {
	return d.render(ctx, tx, req)
}

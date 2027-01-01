package intake

// Exports of the digest for the external test package.
type (
	DigestPosition = digestPosition
	DigestRequest  = digestRequest
	DigestVector   = digestVector
)

var (
	EncodeDigestPosition = digestVector.encode
	DecodeDigestPosition = decodeDigestPosition
	ErrDigestPosition    = errDigestPosition
)

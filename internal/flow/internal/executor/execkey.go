package executor

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// MaxExecKeyLen is the longest key ExecKey returns: 255, the longest
// idempotency key, less "/flow-verify-submission", so that a script step can
// append "/<step>" to it (design-flow "脚本步骤").
const MaxExecKeyLen = 232

// ExecKey returns the key of an execution of the action keyed key after
// failures recorded failures: unchanged while no failure is recorded, and
// another one after each (design-flow "错误与失败语义"). The result is a
// valid key of at most MaxExecKeyLen bytes for a valid key. It is
// "<key>/<failures>" when that fits; otherwise key is cut at a character
// boundary and followed by "/<digest>.<failures>", digest being 128 bits of
// the SHA-256 of the whole key in hexadecimal, so long keys sharing a prefix
// give different results.
func ExecKey(key ids.IdempotencyKey, failures int) ids.IdempotencyKey {
	n := strconv.Itoa(failures)
	if len(key)+1+len(n) <= MaxExecKeyLen {
		return key + "/" + ids.IdempotencyKey(n)
	}
	sum := sha256.Sum256([]byte(key))
	// The "." keeps a shortened result apart from a whole one, whose part
	// after the last "/" is the decimal count alone.
	tail := "/" + hex.EncodeToString(sum[:16]) + "." + n
	cut := MaxExecKeyLen - len(tail)
	for cut > 0 && !utf8.RuneStart(key[cut]) {
		cut--
	}
	return key[:cut] + ids.IdempotencyKey(tail)
}

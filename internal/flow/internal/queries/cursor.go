package queries

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/wangzw/deepflow/internal/flow"
)

// listKind names a paged list; a cursor serves only the list that gave it out.
type listKind string

// The paged lists.
const (
	listRequirements listKind = "requirements"
	listReports      listKind = "reports"
	listGrants       listKind = "grants"
	listActions      listKind = "actions"
)

// A cursor is the URL-safe base64 of the list's name, a zero byte, the key,
// and the first cursorSumLen bytes of the SHA-256 of what precedes them. The
// sum tells an altered or cut cursor; it is no secret.
const cursorSumLen = 8

var cursorEncoding = base64.RawURLEncoding.Strict()

// encodeCursor returns the cursor of list whose next page starts after the
// element with key, the key in the list's order.
func encodeCursor(list listKind, key string) string {
	body := []byte(string(list) + "\x00" + key)
	sum := sha256.Sum256(body)
	return cursorEncoding.EncodeToString(append(body, sum[:cursorSumLen]...))
}

// decodeCursor returns the key of cursor, which list gave out. A cursor that
// list did not give out, that another list gave out or that was altered is
// flow.ErrInvalidRequest.
func decodeCursor(list listKind, cursor string) (string, error) {
	refused := fmt.Errorf("%w: cursor: not given out by the %s list", flow.ErrInvalidRequest, list)
	raw, err := cursorEncoding.DecodeString(cursor)
	if err != nil || len(raw) <= cursorSumLen {
		return "", refused
	}
	body, sum := raw[:len(raw)-cursorSumLen], raw[len(raw)-cursorSumLen:]
	if want := sha256.Sum256(body); !bytes.Equal(sum, want[:cursorSumLen]) {
		return "", refused
	}
	name, key, ok := strings.Cut(string(body), "\x00")
	if !ok || name != string(list) || key == "" {
		return "", refused
	}
	return key, nil
}

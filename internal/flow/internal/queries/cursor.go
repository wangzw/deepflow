package queries

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"sort"
	"strings"
	"time"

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

// timeKey returns the key part of t: text that sorts as t does.
func timeKey(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000000000Z") }

// paged returns the page of list that follows cursor, which is empty for the
// first page, and the cursor of the page after it, empty on the last. all
// is in the list's order, key(e) increases along it, and key is what cursors
// carry. A cursor that the list did not give out is flow.ErrInvalidRequest.
func paged[T any](list listKind, all []T, cursor string, limit int, key func(T) string) ([]T, string, error) {
	start := 0
	if cursor != "" {
		after, err := decodeCursor(list, cursor)
		if err != nil {
			return nil, "", err
		}
		start = sort.Search(len(all), func(i int) bool { return key(all[i]) > after })
	}
	end := min(start+limit, len(all))
	if end == len(all) {
		return all[start:end], "", nil
	}
	return all[start:end], encodeCursor(list, key(all[end-1])), nil
}

// checkList returns invalid, the result of the query's Validate, or, when it
// is nil, the refusal of cursor if list did not give it out.
func checkList(list listKind, invalid error, cursor string) error {
	if invalid != nil || cursor == "" {
		return invalid
	}
	_, err := decodeCursor(list, cursor)
	return err
}

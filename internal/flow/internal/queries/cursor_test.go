package queries

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
)

// TestListCursor checks that a cursor gives back its key to the list that
// gave it out, and that a cursor of another list, an altered or cut one and
// any other text are flow.ErrInvalidRequest.
func TestListCursor(t *testing.T) {
	lists := []listKind{listRequirements, listReports, listGrants, listActions}
	keys := []string{"1", "00000000-0000-0000-0000-0000000000a1", "2027-01-02T09:00:00Z|r:7", "需求"}
	refused := func(t *testing.T, list listKind, cursor, why string) {
		t.Helper()
		if key, err := decodeCursor(list, cursor); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: %s cursor %q gave %q, %v; want ErrInvalidRequest", why, list, cursor, key, err)
		}
	}
	for _, list := range lists {
		for _, key := range keys {
			c := encodeCursor(list, key)
			if got, err := decodeCursor(list, c); err != nil || got != key {
				t.Errorf("%s cursor of %q decodes to %q, %v", list, key, got, err)
			}
			if c == "" {
				t.Errorf("%s cursor of %q is empty", list, key)
			}
			for _, other := range lists {
				if other != list {
					refused(t, other, c, "another list's cursor")
				}
			}
		}
	}

	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	c := encodeCursor(listGrants, keys[2])
	for i := range len(c) {
		j := (strings.IndexByte(alphabet, c[i]) + 1) % len(alphabet)
		refused(t, listGrants, c[:i]+alphabet[j:j+1]+c[i+1:], "altered cursor")
	}
	refused(t, listGrants, c[:len(c)-1], "cut cursor")
	refused(t, listGrants, c[:4], "short cursor")
	refused(t, listGrants, c+"A", "lengthened cursor")
	for _, text := range []string{"", "junk", "2", "grants:2", "!!!!"} {
		refused(t, listGrants, text, "text not given out")
	}
	refused(t, listGrants, encodeCursor(listGrants, ""), "cursor without a key")
}

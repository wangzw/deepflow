package querykinds

import (
	"encoding/base64"
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestCursorRoundTrip(t *testing.T) {
	for _, key := range [][]string{{"a"}, {"2027-01-01T00:00:00Z", "x/y:z"}, {"", "é\x00"}} {
		cursor := encodeCursor("ledger.item", key...)
		if cursor == "" {
			t.Fatalf("empty cursor for %q", key)
		}
		got, err := decodeCursor("ledger.item", cursor, len(key))
		if err != nil {
			t.Fatalf("decode %q: %v", key, err)
		}
		if !slices.Equal(got, key) {
			t.Errorf("round trip: got %q want %q", got, key)
		}
	}
	for _, parts := range []int{0, 1, 2} {
		key, err := decodeCursor("ledger.item", "", parts)
		if err != nil || key != nil {
			t.Errorf("empty cursor, parts %d: got %q, %v; want no position", parts, key, err)
		}
	}
}

func TestCursorRejected(t *testing.T) {
	good := encodeCursor("ledger.item", "t", "id")
	raw := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	cases := map[string]struct {
		cursor, kind string
		parts        int
	}{
		"not base64":      {"!!not base64!!", "ledger.item", 2},
		"truncated":       {good[:len(good)-4], "ledger.item", 2},
		"not json":        {raw("plain"), "ledger.item", 2},
		"altered version": {raw(`{"v":2,"k":"ledger.item","key":["t","id"]}`), "ledger.item", 2},
		"unknown field":   {raw(`{"v":1,"k":"ledger.item","key":["t","id"],"x":1}`), "ledger.item", 2},
		"other kind":      {good, "ledger.event", 2},
		"wrong parts":     {good, "ledger.item", 1},
		"empty looking":   {raw(`{}`), "ledger.item", 0},
		"no key":          {encodeCursor("ledger.item"), "ledger.item", 1},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := decodeCursor(c.kind, c.cursor, c.parts)
			if !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Fatalf("got %v, want ErrInvalidFilter", err)
			}
		})
	}
}

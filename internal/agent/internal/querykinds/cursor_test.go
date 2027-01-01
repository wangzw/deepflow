package querykinds

import (
	"encoding/base64"
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestCursorRoundTrip(t *testing.T) {
	for _, key := range [][]string{{"a"}, {"2027-01-01T00:00:00Z", "run-1"}, {"", "x/y:z", "é\x00"}} {
		cursor := encodeCursor("agent.run", key...)
		if cursor == "" {
			t.Fatalf("empty cursor for %q", key)
		}
		got, err := decodeCursor("agent.run", cursor, len(key))
		if err != nil {
			t.Fatalf("decode %q: %v", key, err)
		}
		if !slices.Equal(got, key) {
			t.Errorf("round trip: got %q want %q", got, key)
		}
	}
}

func TestCursorEmptyIsNoPosition(t *testing.T) {
	for _, parts := range []int{0, 1, 2} {
		key, err := decodeCursor("agent.run", "", parts)
		if err != nil || key != nil {
			t.Errorf("parts %d: got %q, %v; want no position and no error", parts, key, err)
		}
	}
}

func TestCursorRejected(t *testing.T) {
	good := encodeCursor("agent.run", "t", "id")
	altered := []byte(good)
	altered[len(altered)-2] ^= 1
	forged := base64.RawURLEncoding.EncodeToString([]byte(`["agent.run","t","id"]`))
	cases := map[string]struct {
		cursor string
		kind   string
		parts  int
	}{
		"not base64":  {"!!not base64!!", "agent.run", 2},
		"checksum":    {base64.RawURLEncoding.EncodeToString([]byte("short")), "agent.run", 2},
		"truncated":   {good[:len(good)-4], "agent.run", 2},
		"altered":     {string(altered), "agent.run", 2},
		"no checksum": {forged, "agent.run", 2},
		"other kind":  {good, "agent.session", 2},
		"wrong parts": {good, "agent.run", 1},
		"no key":      {encodeCursor("agent.run"), "agent.run", 1},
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

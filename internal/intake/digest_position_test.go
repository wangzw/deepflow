package intake

import (
	"errors"
	"math"
	"strings"
	"testing"
)

// TestDigestPositionRoundTrip checks that a position decodes to the vector it
// was encoded from, that the empty position is the start of every source and
// that the text starts with the version prefix.
func TestDigestPositionRoundTrip(t *testing.T) {
	for _, v := range []digestVector{
		{},
		{Ledger: 1, Anomalies: 2, Controls: 3, Entries: 4},
		{Ledger: math.MaxUint64, Controls: 7},
	} {
		p := v.encode()
		if !strings.HasPrefix(string(p), digestPositionVersion) {
			t.Errorf("encode(%+v) = %q, want prefix %q", v, p, digestPositionVersion)
		}
		got, err := decodeDigestPosition(p)
		if err != nil || got != v {
			t.Errorf("decode(%q) = %+v, %v; want %+v", p, got, err, v)
		}
	}
	if p := (digestVector{Ledger: 1, Anomalies: 2, Controls: 3, Entries: 4}).encode(); p != "v1:1,2,3,4" {
		t.Errorf("encode = %q, want the stored format v1:1,2,3,4", p)
	}
	if got, err := decodeDigestPosition(""); err != nil || got != (digestVector{}) {
		t.Errorf("decode(\"\") = %+v, %v; want all zeros", got, err)
	}
}

// TestDigestPositionRejectsMalformed checks that every position text encode
// cannot produce, and every range whose start is after its end in some
// source, is refused with the position error.
func TestDigestPositionRejectsMalformed(t *testing.T) {
	for _, p := range []digestPosition{
		"1,2,3,4",
		"v2:1,2,3,4",
		"V1:1,2,3,4",
		"v1:",
		"v1:1,2,3",
		"v1:1,2,3,4,5",
		"v1:1,-2,3,4",
		"v1:1,2,x,4",
		"v1:1,2,3,",
		"v1:+1,2,3,4",
		"v1:01,2,3,4",
		"v1: 1,2,3,4",
		"v1:1,2,3,18446744073709551616",
	} {
		if v, err := decodeDigestPosition(p); !errors.Is(err, errDigestPosition) {
			t.Errorf("decode(%q) = %+v, %v; want errDigestPosition", p, v, err)
		}
	}

	to := digestVector{Ledger: 5, Anomalies: 5, Controls: 5, Entries: 5}
	if err := checkDigestRange(to, to); err != nil {
		t.Errorf("equal ends: %v", err)
	}
	if err := checkDigestRange(digestVector{}, to); err != nil {
		t.Errorf("from the start: %v", err)
	}
	for _, from := range []digestVector{
		{Ledger: 6, Anomalies: 0, Controls: 0, Entries: 0},
		{Ledger: 0, Anomalies: 6, Controls: 0, Entries: 0},
		{Ledger: 0, Anomalies: 0, Controls: 6, Entries: 0},
		{Ledger: 0, Anomalies: 0, Controls: 0, Entries: 6},
	} {
		if err := checkDigestRange(from, to); !errors.Is(err, errDigestPosition) {
			t.Errorf("checkDigestRange(%+v, %+v) = %v; want errDigestPosition", from, to, err)
		}
	}
}

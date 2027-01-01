package intake

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// digestPositionVersion starts every encoded position. Decoding accepts only
// this version, so a change of the digest's sources bumps it and positions
// encoded before are rejected as errDigestPosition.
const digestPositionVersion = "v1:"

// errDigestPosition is matched by every error for a position the digester
// cannot use; it is a defect of the caller.
var errDigestPosition = errors.New("intake: invalid digest position")

// digestSources names the modules of the components, in encoding order.
var digestSources = [4]string{"ledger", "reconcile", "flow", "intake"}

// digestVector is a decoded position: the last change read of each source.
type digestVector struct {
	Ledger    uint64
	Anomalies uint64
	Controls  uint64
	Entries   uint64
}

func (v digestVector) components() [4]uint64 {
	return [4]uint64{v.Ledger, v.Anomalies, v.Controls, v.Entries}
}

func (v digestVector) encode() digestPosition {
	c := v.components()
	parts := make([]string, len(c))
	for i, n := range c {
		parts[i] = strconv.FormatUint(n, 10)
	}
	return digestPosition(digestPositionVersion + strings.Join(parts, ","))
}

// decodeDigestPosition returns the vector of p. The empty position is the
// start of every source. Anything but the exact text encode produces is an
// errDigestPosition.
func decodeDigestPosition(p digestPosition) (digestVector, error) {
	if p == "" {
		return digestVector{}, nil
	}
	body, ok := strings.CutPrefix(string(p), digestPositionVersion)
	if !ok {
		return digestVector{}, fmt.Errorf("%w: %q does not start with %q", errDigestPosition, p, digestPositionVersion)
	}
	parts := strings.Split(body, ",")
	var c [4]uint64
	if len(parts) != len(c) {
		return digestVector{}, fmt.Errorf("%w: %q has %d components, want %d", errDigestPosition, p, len(parts), len(c))
	}
	for i, s := range parts {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != s {
			return digestVector{}, fmt.Errorf("%w: %q: the %s component is not a plain unsigned number", errDigestPosition, p, digestSources[i])
		}
		c[i] = n
	}
	return digestVector{Ledger: c[0], Anomalies: c[1], Controls: c[2], Entries: c[3]}, nil
}

// checkDigestRange returns an errDigestPosition when from is after to in any
// source.
func checkDigestRange(from, to digestVector) error {
	f, t := from.components(), to.components()
	for i := range f {
		if f[i] > t[i] {
			return fmt.Errorf("%w: from %s is after to %s in the %s component", errDigestPosition, from.encode(), to.encode(), digestSources[i])
		}
	}
	return nil
}

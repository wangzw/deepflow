package credentials

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// Grant is the part of a grant that decides which credentials a run gets.
type Grant struct {
	// Credentials are the names of the credentials the grant carries.
	Credentials []string
	// Until is when the grant lapses, nil for one that lasts until revoked.
	Until *time.Time
	// RevokedAt is when the grant was revoked, nil when it was not.
	RevokedAt *time.Time
}

func (g Grant) inForce(at time.Time) bool {
	if g.RevokedAt != nil && !g.RevokedAt.After(at) {
		return false
	}
	return g.Until == nil || g.Until.After(at)
}

// Handout splits the credentials of one run of an engineer at at. hand is the
// credentials the run gets: each name the plan names that a grant in force
// carries, in the plan's order, then the build credentials not yet in it.
// withheld is the named credentials no grant in force carries, which are not
// build credentials either. A name appears once. Only names are compared.
func Handout(named []string, grants []Grant, build []string, at time.Time) (hand, withheld []string) {
	carried := map[string]bool{}
	for _, g := range grants {
		if g.inForce(at) {
			for _, n := range g.Credentials {
				carried[n] = true
			}
		}
	}
	seen := map[string]bool{}
	for _, n := range named {
		if seen[n] {
			continue
		}
		seen[n] = true
		if carried[n] || slices.Contains(build, n) {
			hand = append(hand, n)
		} else {
			withheld = append(withheld, n)
		}
	}
	for _, n := range build {
		if !seen[n] {
			seen[n] = true
			hand = append(hand, n)
		}
	}
	return hand, withheld
}

// Withhold records in rec that the names in withheld, those of a done
// start's core.SessionStarted.Withheld, were put into the architect's mailbox
// for the plan version, and returns the names to put there now: those the
// record does not hold for this version. The record of
// another version is replaced. A version that is not positive, or no names,
// leave rec as it is. rec is not changed.
func Withhold(rec core.EngineRecord, version int, withheld []string) (core.EngineRecord, []string) {
	if version <= 0 || len(withheld) == 0 {
		return rec, nil
	}
	var have []string
	if rec.Withheld.Version == version {
		have = rec.Withheld.Names
	}
	names := slices.Clone(have)
	var fresh []string
	for _, n := range withheld {
		if !slices.Contains(names, n) {
			names = append(names, n)
			fresh = append(fresh, n)
		}
	}
	if len(fresh) == 0 {
		return rec, nil
	}
	rec.Withheld = core.WithheldCredentials{Version: version, Names: names}
	return rec, fresh
}

//go:build browser

package webtest

import "testing"

// propsLangs are the languages of the property checks, one skeleton each.
var propsLangs = []string{"en", "zh"}

// openProps opens the scripted skeleton with the real views in lang and
// returns its rig over fixtures.
func openProps(t *testing.T, lang string, fixtures []RigFixture) *Rig {
	t.Helper()
	s := OpenSkeleton(t, SkeletonOptions{Lang: lang, AllowViolations: true})
	return NewRig(t, lang, s, s.Stream, fixtures)
}

// TestBrowserPropertyRenderEveryFixture checks that every view state of the
// matrix renders every snapshot fixture of its stream, fully expanded, in
// both languages, with no console error, exception, policy violation or
// missing Chinese text and with every panel its view returned.
func TestBrowserPropertyRenderEveryFixture(t *testing.T) {
	fixtures := RigFixtures(t)
	for _, lang := range propsLangs {
		t.Run(lang, func(t *testing.T) {
			r := openProps(t, lang, fixtures)
			r.Walk(func(RigEntry, RigFixture) {
				r.Violations()
				r.CheckPanels()
			})
		})
	}
}

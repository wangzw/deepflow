//go:build browser

package dashboard_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/dashboard/webtest"
)

// TestBrowserRealStreamRenderEveryFixture walks the matrix of view states of
// the browser properties through the real stream: every snapshot fixture, with
// its project and conversation as the UUIDs the stream accepts, is rendered on
// every view state that fits it, in English and fully expanded, with no
// console error, exception or policy violation and with every panel its view
// returned.
func TestBrowserRealStreamRenderEveryFixture(t *testing.T) {
	fixtures := webtest.RigFixtures(t)
	if len(fixtures) == 0 {
		t.Fatal("there is no snapshot fixture")
	}
	p := openRealPage(t, "")
	for i := range fixtures {
		fixtures[i].Project = p.srv.ID(fixtures[i].Project)
		fixtures[i].Conversation = p.srv.ID(fixtures[i].Conversation)
	}
	r := webtest.NewRig(t, "en", p.Skeleton, p, fixtures)
	r.Walk(func(webtest.RigEntry, webtest.RigFixture) {
		r.Violations()
		r.CheckPanels()
	})
}

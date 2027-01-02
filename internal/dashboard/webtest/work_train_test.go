//go:build browser

package webtest

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// TestBrowserWorkTrain checks the merge train panel: the segments and the
// queue in the order given, the state texts, the urgent mark, the check
// request link, the blocker row, the branch states and the pause mark of a
// paused project, which carries the pause time.
func TestBrowserWorkTrain(t *testing.T) {
	const branch = `.work-train-branch[data-key="project-a/main"]`
	states := map[string][]string{
		"en": {"Building", "Awaiting an answer", "Awaiting a check", "Checking", "Passed", "Failed"},
		"zh": {"构建中", "等答复", "等待检查", "检查中", "已通过", "已失败"},
	}
	broken := map[string]string{"en": "Broken", "zh": "有故障"}
	paused := map[string]string{"en": "Paused", "zh": "已暂停"}
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/train.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})

			if got := workAttrs(p, ".work-train-branch", "data-key"); !slices.Equal(got, []string{"project-a/main", "project-a/release", "project-b/main"}) {
				t.Fatalf("branches = %q, want the three of the fixture in order", got)
			}
			if got := workTexts(p, ".work-train-project-name"); !slices.Equal(got, []string{"Project A", "Project B"}) {
				t.Errorf("project names = %q, want both projects", got)
			}

			segments := workAttrs(p, branch+" .work-train-segments .work-train-item", "data-key")
			if want := []string{"191", "192", "193", "194", "195", "196"}; !slices.Equal(segments, want) {
				t.Errorf("segments = %q, want %q", segments, want)
			}
			queue := workAttrs(p, branch+" .work-train-queue .work-train-item", "data-key")
			if want := []string{"197", "198", "199", "200", "201"}; !slices.Equal(queue, want) {
				t.Errorf("queue = %q, want %q", queue, want)
			}
			if got := workTexts(p, branch+" .work-train-segments .work-train-item-state"); !slices.Equal(got, states[lang]) {
				t.Errorf("segment state texts = %q, want %q", got, states[lang])
			}
			queued := workTexts(p, branch+" .work-train-queue .work-train-item-state")
			if len(queued) != 5 || slices.Compact(slices.Clone(queued))[0] != queued[0] || len(slices.Compact(slices.Clone(queued))) != 1 {
				t.Errorf("queue state texts = %q, want one text five times", queued)
			}

			if got := workAttrs(p, ".work-urgent", "data-urgent-key"); !slices.Equal(got, []string{"197"}) {
				t.Errorf("urgent marks on %q, want only 197", got)
			}
			check := branch + ` .work-train-item[data-key="198"] a.work-check`
			if got := workAttrs(p, check, "href"); !slices.Equal(got, []string{"https://github.com/example/project-a/pull/198"}) {
				t.Errorf("check request hrefs = %q, want the fixture's url", got)
			}
			if got := workAttrs(p, check, "rel"); len(got) != 1 || !strings.Contains(got[0], "noopener") {
				t.Errorf("check request rel = %q, want noopener", got)
			}
			if got := p.Count(branch + " a.work-check"); got != 1 {
				t.Errorf("check request anchors = %d, want 1", got)
			}

			for _, key := range []string{"199", "200", "201"} {
				if got := p.Count(branch + fmt.Sprintf(` .work-train-item[data-key=%q] .work-wait`, key)); got != 1 {
					t.Errorf("item %s waits = %d, want 1", key, got)
				}
			}
			if got := p.Count(branch + ` .work-train-queue .work-wait`); got != 3 {
				t.Errorf("queue waits = %d, want 3", got)
			}
			if got := p.Text(branch + ` .work-train-item[data-key="199"] .work-behind`); !strings.Contains(got, "#198") {
				t.Errorf("behind text = %q, want unit 198", got)
			}
			if got := p.Count(branch + ` .work-train-item[data-key="191"] .work-time[data-time][data-time-format="since"]`); got != 1 {
				t.Errorf("time marks of a segment = %d, want 1", got)
			}

			blocker := branch + " .work-train-blocker"
			if got := p.Count(blocker); got != 1 {
				t.Fatalf("blockers = %d, want 1", got)
			}
			if got := p.Text(blocker); !strings.Contains(got, "#134") {
				t.Errorf("blocker = %q, want the held unit", got)
			}
			reasons := workTexts(p, blocker+" .work-reason")
			if len(reasons) != 2 || !strings.Contains(reasons[0], "reviewing the plan") || !strings.Contains(reasons[1], "conflicts with main") {
				t.Errorf("blocker reasons = %q, want the two hold reasons", reasons)
			}
			if got := p.Text(blocker + " .work-segments-waiting"); !strings.Contains(got, "2") {
				t.Errorf("segments waiting = %q, want 2", got)
			}
			if got := p.Count(blocker + ` > .work-time[data-time][data-time-format="since"]`); got != 1 {
				t.Errorf("blocker time marks = %d, want 1", got)
			}

			release := `.work-train-branch[data-key="project-a/release"]`
			if got := p.Text(release + " .work-train-state"); !strings.Contains(got, broken[lang]) {
				t.Errorf("release state = %q, want %q", got, broken[lang])
			}
			if got := p.Count(release + ` .work-train-state .work-time[data-time-format="since"]`); got != 1 {
				t.Errorf("release time marks = %d, want 1", got)
			}
			other := `.work-train-branch[data-key="project-b/main"]`
			if got := p.Text(other + " .work-train-state"); !strings.Contains(got, paused[lang]) {
				t.Errorf("project-b state = %q, want %q", got, paused[lang])
			}
			if got := p.Count(other + ` .work-train-state .work-time`); got != 0 {
				t.Errorf("project-b state time marks = %d, want none", got)
			}
			if got := workTexts(p, ".work-train-paused .pill"); !slices.Equal(got, []string{paused[lang]}) {
				t.Errorf("pause marks = %q, want one %q", got, paused[lang])
			}
			if got := p.Count(`.work-train-project[data-key="project-b"] .work-train-paused .work-time[data-time-format="since"]`); got != 1 {
				t.Errorf("project-b pause time marks = %d, want 1", got)
			}
			if got := p.Count(branch + " .work-last-landed .work-time[data-time]"); got != 1 {
				t.Errorf("last landing time marks = %d, want 1", got)
			}
			noViolations(t, p)
		})

		t.Run(lang+"/empty", func(t *testing.T) {
			p := openWork(t, "work/train.js", "", Options{Fixture: "snapshot-empty.json", Lang: lang})
			if got := p.Count(".work-train-branch"); got != 0 {
				t.Errorf("branches = %d, want none", got)
			}
			if got := p.Count(".work-train .empty"); got != 1 {
				t.Errorf("empty texts = %d, want 1", got)
			}
			noViolations(t, p)
		})
	}
}

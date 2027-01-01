package agent

import "testing"

func TestSessionRecordDir(t *testing.T) {
	if got := SessionRecordDir("/var/lib/deepflow/claude"); got != "/var/lib/deepflow/claude/projects" {
		t.Fatalf("SessionRecordDir = %q", got)
	}
}

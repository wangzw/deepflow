package agent

import "path"

// SessionRecordDir returns the directory of Claude Code's session records
// inside its configuration directory claudeConfigDir.
func SessionRecordDir(claudeConfigDir string) string {
	return path.Join(claudeConfigDir, "projects")
}

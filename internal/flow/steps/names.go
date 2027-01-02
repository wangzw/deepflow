package steps

import "strings"

// Name is the subcommand of a step of the step program.
type Name string

// The steps of the flow engine.
const (
	CheckTarget      Name = "flow-check-target"
	Fetch            Name = "flow-fetch"
	Checkout         Name = "flow-checkout"
	WorktreeCreate   Name = "flow-worktree-create"
	WorktreeCheck    Name = "flow-worktree-check"
	WorktreeRemove   Name = "flow-worktree-remove"
	VerifySubmission Name = "flow-verify-submission"
	ExportFix        Name = "flow-export-fix"
	ChangeSize       Name = "flow-change-size"
	LsRemote         Name = "flow-ls-remote"
)

// DeclaresMainClone reports whether the step declares the main clone to exec. It is true
// for every flow step; the caller passes the request's Repo as the main clone.
func (Name) DeclaresMainClone() bool { return true }

// ValidBranchName reports whether git check-ref-format --branch accepts name outside a
// repository: refs/heads/<name> is a valid ref, and name neither starts with "-" nor is
// "HEAD".
func ValidBranchName(name string) bool {
	return !strings.HasPrefix(name, "-") && name != "HEAD" && validRefName("refs/heads/"+name)
}

// validRefName implements git's check_refname_format without options: every
// slash-separated component is non-empty, does not start with "." and does not end with
// ".lock"; the name has no "..", no "@{", no control character, space, "~", "^", ":",
// "?", "*", "[" or "\", does not end with "." and is not "@".
func validRefName(ref string) bool {
	if ref == "@" || strings.HasSuffix(ref, ".") || strings.Contains(ref, "..") || strings.Contains(ref, "@{") {
		return false
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if c < 0x20 || c == 0x7f || strings.IndexByte(" ~^:?*[\\", c) >= 0 {
			return false
		}
	}
	for _, component := range strings.Split(ref, "/") {
		if component == "" || component[0] == '.' || strings.HasSuffix(component, ".lock") {
			return false
		}
	}
	return true
}

// validCommit reports whether s is a full commit id in lowercase hex: 40 characters for
// SHA-1, 64 for SHA-256.
func validCommit(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !lowerHexByte(s[i]) {
			return false
		}
	}
	return true
}

func lowerHexByte(c byte) bool { return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' }

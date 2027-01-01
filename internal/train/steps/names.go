package steps

import "strings"

// Name is the subcommand of a step of the step program.
type Name string

// The steps of the merge train.
const (
	Fetch      Name = "train-fetch"
	Replay     Name = "train-replay"
	BasicCheck Name = "train-basic-check"
	Restore    Name = "train-restore"
	Push       Name = "train-push"
	Hold       Name = "train-hold"
	Drop       Name = "train-drop"
	Sweep      Name = "train-sweep"
)

// DeclaresMainClone reports whether the step declares the main clone to exec. It is false
// for BasicCheck only.
func (n Name) DeclaresMainClone() bool { return n != BasicCheck }

// MaxIDLength is the longest build id or entry id ValidID accepts.
const MaxIDLength = 100

// ValidID reports whether s can be a build id or an entry id: 1 to MaxIDLength ASCII
// letters, digits and hyphens, not starting with a hyphen. UUID text passes.
func ValidID(s string) bool {
	if s == "" || len(s) > MaxIDLength || s[0] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !idByte(s[i]) {
			return false
		}
	}
	return true
}

func idByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-'
}

const (
	buildRefPrefix = "refs/deepflow/train/build/"
	fixedRefPrefix = "refs/deepflow/train/fixed/"
	branchPrefix   = "train/"
)

// BuildRef returns the ref that keeps the commits of a build reachable:
// refs/deepflow/train/build/<build>.
func BuildRef(build string) string { return buildRefPrefix + build }

// FixedRef returns the ref that keeps an entry's fixed segment reachable:
// refs/deepflow/train/fixed/<entry>.
func FixedRef(entry string) string { return fixedRefPrefix + entry }

// SegmentBranch returns the name of the branch a build's merge segment is pushed to:
// train/<build>.
func SegmentBranch(build string) string { return branchPrefix + build }

// validBranchName reports whether git check-ref-format accepts refs/heads/<name>.
func validBranchName(name string) bool { return validRefName("refs/heads/" + name) }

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

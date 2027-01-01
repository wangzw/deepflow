package reconcile

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ErrInvalidCauseKey is matched by every error that ParseCauseKey and the
// CauseKey constructors return.
var ErrInvalidCauseKey = errors.New("invalid cause key")

const (
	maxCauseKeyBytes = 255
	digestHexLen     = 32
)

// CauseKey identifies the cause of an anomaly. It is "<name>" or
// "<name>:<argument>"; the argument starts after the first colon and may
// contain colons itself. A key is at most 255 bytes. A key whose argument
// is a list of identifiers carries a digest of the list instead of the list,
// see WaitCycleKey.
type CauseKey string

// The shared markers that take no argument.
const (
	CausePlatformToken      CauseKey = "platform-token"
	CauseLoginExpired       CauseKey = "login-expired"
	CauseUsageLimit         CauseKey = "usage-limit"
	CauseModelServerError   CauseKey = "model-server-error"
	CauseSandboxBackend     CauseKey = "sandbox-backend"
	CauseSandboxCapacity    CauseKey = "sandbox-capacity"
	CausePlatformUnreadable CauseKey = "platform-unreadable"
	CausePlatformRateLimit  CauseKey = "platform-rate-limit"
)

const (
	nameRunSilent         = "run-silent"
	nameRunNotStopping    = "run-not-stopping"
	nameSegmentBuild      = "segment-build"
	nameSegmentCheck      = "segment-check"
	nameActionBlocked     = "action-blocked"
	nameActionPending     = "action-pending"
	nameEntryMismatch     = "entry-mismatch"
	nameItemUnexplained   = "item-unexplained"
	nameNeverMet          = "never-met"
	nameWaitCycle         = "wait-cycle"
	nameSandboxUnrecorded = "sandbox-unrecorded"
	nameProjectSandbox    = "project-sandbox"
	nameCredential        = "credential"
	stallPrefix           = "stall-"
)

// withArgument holds the names that require an argument, apart from the
// stall keys.
var withArgument = map[string]bool{
	nameRunSilent:         true,
	nameRunNotStopping:    true,
	nameSegmentBuild:      true,
	nameSegmentCheck:      true,
	nameActionBlocked:     true,
	nameActionPending:     true,
	nameEntryMismatch:     true,
	nameItemUnexplained:   true,
	nameNeverMet:          true,
	nameWaitCycle:         true,
	nameSandboxUnrecorded: true,
	nameProjectSandbox:    true,
	nameCredential:        true,
}

// digested holds the names whose argument is a list of identifiers. Such a
// key is built only by listKey, and its name must be listed here so that
// ParseCauseKey accepts nothing but the digest.
var digested = map[string]bool{
	nameWaitCycle: true,
}

// bare holds the names that take no argument.
var bare = map[string]bool{
	string(CausePlatformToken):      true,
	string(CauseLoginExpired):       true,
	string(CauseUsageLimit):         true,
	string(CauseModelServerError):   true,
	string(CauseSandboxBackend):     true,
	string(CauseSandboxCapacity):    true,
	string(CausePlatformUnreadable): true,
	string(CausePlatformRateLimit):  true,
}

// shared holds the ten shared markers by name.
var shared = map[string]bool{
	nameProjectSandbox: true,
	nameCredential:     true,
}

func init() {
	for n := range bare {
		shared[n] = true
	}
}

// ParseCauseKey returns s as a CauseKey when it is exactly a key that one of
// the constructors produces. The error matches ErrInvalidCauseKey.
func ParseCauseKey(s string) (CauseKey, error) {
	if s == "" {
		return "", invalidKey("empty")
	}
	if len(s) > maxCauseKeyBytes {
		return "", invalidKey("longer than %d bytes", maxCauseKeyBytes)
	}
	if !utf8.ValidString(s) {
		return "", invalidKey("not valid UTF-8")
	}
	name, arg, hasArg := strings.Cut(s, ":")
	if !validName(name) {
		return "", invalidKey("name %q is not lowercase letters, digits and hyphens", name)
	}
	switch {
	case bare[name]:
		if hasArg {
			return "", invalidKey("%s takes no argument", name)
		}
	case withArgument[name]:
		if !hasArg || arg == "" {
			return "", invalidKey("%s needs an argument", name)
		}
		if digested[name] && !isDigest(arg) {
			return "", invalidKey("%s argument is not %d lowercase hex characters", name, digestHexLen)
		}
	case strings.HasPrefix(name, stallPrefix) && len(name) > len(stallPrefix):
		if !hasArg || arg == "" {
			return "", invalidKey("%s needs an argument", name)
		}
	default:
		return "", invalidKey("unknown name %q", name)
	}
	if strings.IndexFunc(arg, blankOrControl) >= 0 {
		return "", invalidKey("argument has a blank or control character")
	}
	return CauseKey(s), nil
}

func blankOrControl(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }

func isDigest(s string) bool {
	if len(s) != digestHexLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func validName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func invalidKey(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidCauseKey, fmt.Sprintf(format, args...))
}

func build(name, arg string) (CauseKey, error) {
	return ParseCauseKey(name + ":" + arg)
}

func listKey(name string, list []string) (CauseKey, error) {
	if len(list) == 0 {
		return "", invalidKey("%s needs at least one identifier", name)
	}
	for _, id := range list {
		if id == "" || !utf8.ValidString(id) || strings.ContainsRune(id, ',') ||
			strings.IndexFunc(id, blankOrControl) >= 0 {
			return "", invalidKey("%s identifier %q is empty, not valid UTF-8, or has a comma, blank or control character", name, id)
		}
	}
	sorted := slices.Clone(list)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	sum := sha256.Sum256([]byte(strings.Join(sorted, ",")))
	return build(name, hex.EncodeToString(sum[:digestHexLen/2]))
}

// Name returns the part of the key before the first colon.
func (k CauseKey) Name() string {
	name, _, _ := strings.Cut(string(k), ":")
	return name
}

// Argument returns the part of the key after the first colon, empty when
// the key has none.
func (k CauseKey) Argument() string {
	_, arg, _ := strings.Cut(string(k), ":")
	return arg
}

// IsShared reports whether the key is one of the ten shared markers, which
// one cause can put on many objects at once.
func (k CauseKey) IsShared() bool {
	return shared[k.Name()]
}

// StopsDispatch reports whether the key is one of the four markers under
// which the engine stops dispatching: platform-token, login-expired,
// usage-limit and sandbox-backend.
func (k CauseKey) StopsDispatch() bool {
	switch k {
	case CausePlatformToken, CauseLoginExpired, CauseUsageLimit, CauseSandboxBackend:
		return true
	}
	return false
}

// String returns the key text.
func (k CauseKey) String() string { return string(k) }

// RunSilentKey is the key of a run that has written no output for too long.
func RunSilentKey(run ids.RunID) (CauseKey, error) { return build(nameRunSilent, string(run)) }

// RunNotStoppingKey is the key of a run that was told to stop and has not
// exited.
func RunNotStoppingKey(run ids.RunID) (CauseKey, error) {
	return build(nameRunNotStopping, string(run))
}

// SegmentBuildKey is the key of a merge segment being built for too long;
// entry is the opaque reference of the train entry.
func SegmentBuildKey(entry string) (CauseKey, error) { return build(nameSegmentBuild, entry) }

// SegmentCheckKey is the key of a merge segment being checked for too long;
// segment is the opaque reference of the segment.
func SegmentCheckKey(segment string) (CauseKey, error) { return build(nameSegmentCheck, segment) }

// ActionBlockedKey is the key of an engine action that is blocked; action is
// the opaque reference of the action.
func ActionBlockedKey(action string) (CauseKey, error) { return build(nameActionBlocked, action) }

// ActionPendingKey is the key of an engine action that has not been done;
// action is the opaque reference of the action.
func ActionPendingKey(action string) (CauseKey, error) { return build(nameActionPending, action) }

// EntryMismatchKey is the key of a unit and its train entries that disagree.
func EntryMismatchKey(unit ids.ItemID) (CauseKey, error) {
	return build(nameEntryMismatch, string(unit))
}

// ItemUnexplainedKey is the key of an open item that waits for nothing.
func ItemUnexplainedKey(item ids.ItemID) (CauseKey, error) {
	return build(nameItemUnexplained, string(item))
}

// EntryUnexplainedKey is the key of a train entry that waits for nothing;
// entry is the identifier of the entry.
func EntryUnexplainedKey(entry string) (CauseKey, error) {
	return build(nameItemUnexplained, entry)
}

// ReportedOnRead reports whether the key is one of the four markers that are
// reported as soon as they are read, without a time limit: item-unexplained,
// never-met, wait-cycle and sandbox-unrecorded.
func (k CauseKey) ReportedOnRead() bool {
	switch k.Name() {
	case nameItemUnexplained, nameNeverMet, nameWaitCycle, nameSandboxUnrecorded:
		return true
	}
	return false
}

// NeverMetKey is the key of a dependency or wait that cannot be met and that
// nobody handles; ref is the opaque reference of the dependency or wait.
func NeverMetKey(ref string) (CauseKey, error) { return build(nameNeverMet, ref) }

// WaitCycleKey is the key of a cycle of waits: "wait-cycle:" followed by the
// first 32 lowercase hex characters of the SHA-256 of the sorted,
// de-duplicated item identifiers joined by commas. The key is 43 bytes for a
// cycle of any length and does not depend on the order or repetition of the
// items. The key does not name the items; the anomaly lists every one of them
// in Affected. The error matches ErrInvalidCauseKey for an empty list or an
// identifier that is empty, not valid UTF-8, or has a comma, blank or control
// character.
func WaitCycleKey(items []ids.ItemID) (CauseKey, error) {
	list := make([]string, len(items))
	for i, id := range items {
		list[i] = string(id)
	}
	return listKey(nameWaitCycle, list)
}

// SandboxUnrecordedKey is the key of a sandbox that exec has no record of.
func SandboxUnrecordedKey(sandbox ids.SandboxID) (CauseKey, error) {
	return build(nameSandboxUnrecorded, string(sandbox))
}

// ProjectSandboxKey is the shared marker for a project whose sandbox cannot
// be had.
func ProjectSandboxKey(project ids.ProjectID) (CauseKey, error) {
	return build(nameProjectSandbox, string(project))
}

// CredentialKey is the shared marker for a credential that is missing or
// rejected.
func CredentialKey(name string) (CauseKey, error) { return build(nameCredential, name) }

// StallKey is the key of an engine stall record. kind is an opaque token of
// lowercase letters, digits and hyphens given by the flow adapter.
func StallKey(kind, object string) (CauseKey, error) {
	if kind == "" {
		return "", invalidKey("stall kind is empty")
	}
	if !validName(kind) {
		return "", invalidKey("stall kind %q is not lowercase letters, digits and hyphens", kind)
	}
	return build(stallPrefix+kind, object)
}

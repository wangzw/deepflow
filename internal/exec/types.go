package exec

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	// ProgramDir is where the service's program directory is mounted, read-only, in every sandbox.
	ProgramDir = "/opt/deepflow"
	// ProgramBinDir holds the bundled programs; commands reach them through
	// the preparation's links in /usr/local/bin.
	ProgramBinDir = "/opt/deepflow/bin"
)

// OriginID is the caller's origin of a command; exec does not interpret it.
type OriginID string

// SandboxKind is the kind of a sandbox.
type SandboxKind string

// Sandbox kinds.
const (
	KindSession   SandboxKind = "session"
	KindDedicated SandboxKind = "dedicated"
)

// Mount is a host directory mounted at the same path inside the sandbox.
type Mount struct {
	HostPath string
	ReadOnly bool
}

// Declaration is fixed when a sandbox is created.
type Declaration struct {
	Image  string
	Mounts []Mount
	// Env holds no credential value and applies to every command of the sandbox.
	Env map[string]string
}

// CreateRequest asks for a sandbox; an empty Project is service level.
type CreateRequest struct {
	Key         ids.IdempotencyKey
	Project     ids.ProjectID
	Kind        SandboxKind
	Labels      map[string]string
	Declaration Declaration
}

// SandboxRef names a sandbox by id or as the dedicated sandbox of a project; exactly one field is set.
type SandboxRef struct {
	ID          ids.SandboxID
	DedicatedOf ids.ProjectID
}

// ByID refers to the sandbox with the given id.
func ByID(id ids.SandboxID) SandboxRef { return SandboxRef{ID: id} }

// DedicatedOf refers to the undestroyed dedicated sandbox of a project.
func DedicatedOf(p ids.ProjectID) SandboxRef { return SandboxRef{DedicatedOf: p} }

// SandboxState is the state of a sandbox.
type SandboxState string

// Sandbox states.
const (
	SandboxRunning   SandboxState = "running"
	SandboxSuspended SandboxState = "suspended"
	SandboxDestroyed SandboxState = "destroyed"
)

// RecordStatus is what exec's records say about a sandbox the sandbox module has.
type RecordStatus string

// Record statuses.
const (
	RecordValid     RecordStatus = "valid"
	RecordDestroyed RecordStatus = "destroyed"
	RecordNone      RecordStatus = "none"
)

// ListQuery selects sandboxes; every label pair must match, an empty Project does not filter.
type ListQuery struct {
	Labels  map[string]string
	Project ids.ProjectID
}

// ListedSandbox is one sandbox the sandbox module has, with exec's record status.
type ListedSandbox struct {
	Record RecordStatus
	// ID, Project and Kind are empty when Record is RecordNone.
	ID ids.SandboxID
	// BackendID is the sandbox module's id and is always set.
	BackendID    string
	Project      ids.ProjectID
	Kind         SandboxKind
	Labels       map[string]string
	State        SandboxState
	CreatedAt    time.Time
	RunningSince *time.Time
	SuspendedAt  *time.Time
	DestroyedAt  *time.Time
}

// StartRequest asks for a command to run in a sandbox.
type StartRequest struct {
	Sandbox SandboxRef
	Key     ids.IdempotencyKey
	Origin  OriginID
	Argv    []string
	// Dir is a host path, the same inside the sandbox.
	Dir string
	// Env is recorded and holds no credential value.
	Env map[string]string
	// Credentials are names only.
	Credentials []string
	KeepStdin   bool
	// Timeout zero means no limit.
	Timeout time.Duration
	// MainClone is the host path of the main clone whose steps run one at a time; empty means no queue.
	MainClone string
}

// CommandState is the state of a command.
type CommandState string

// Command states.
const (
	CommandQueued   CommandState = "queued"
	CommandStarting CommandState = "starting"
	CommandRunning  CommandState = "running"
	CommandFinished CommandState = "finished"
)

// StartResult is the answer to a start request.
type StartResult struct {
	ID    ids.CommandID
	State CommandState
	// Unknown means the outcome of the start request is not known; Cause then explains why.
	Unknown bool
	Cause   error
}

// EndReason says why a command finished.
type EndReason string

// End reasons.
const (
	EndExited           EndReason = "exited"
	EndTimeout          EndReason = "timeout"
	EndCancelled        EndReason = "cancelled"
	EndSandboxDestroyed EndReason = "sandbox-destroyed"
	EndLost             EndReason = "lost"
)

// Stream names an output stream of a command.
type Stream string

// Output streams.
const (
	Stdout Stream = "stdout"
	Stderr Stream = "stderr"
)

// Chunk is a run of saved output bytes starting at Offset.
type Chunk struct {
	Offset int64
	Data   []byte
}

// Gap is a range [From, To) with no saved bytes.
type Gap struct {
	From, To int64
}

// OutputItem is a chunk, or a gap when Gap is not nil.
type OutputItem struct {
	Chunk Chunk
	Gap   *Gap
}

// StreamInfo is the saved end and the gaps of one stream, counted from offset 0.
type StreamInfo struct {
	End  int64
	Gaps []Gap
}

// MissingReason says why a named credential cannot be given.
type MissingReason string

// Reasons a credential is missing.
const (
	MissingAbsent      MissingReason = "absent"
	MissingUnreadable  MissingReason = "unreadable"
	MissingUnavailable MissingReason = "unavailable"
)

// MissingCredential is a credential name that cannot be obtained.
type MissingCredential struct {
	Name   string
	Reason MissingReason
}

// CredentialFetch is one telemetry record of taking named credentials for a command; it holds no value.
type CredentialFetch struct {
	At      time.Time
	Names   []string
	OK      bool
	Missing []MissingCredential
}

// CommandInfo is what exec records about a command.
type CommandInfo struct {
	ID          ids.CommandID
	Sandbox     ids.SandboxID
	Project     ids.ProjectID
	Key         ids.IdempotencyKey
	Origin      OriginID
	Argv        []string
	Dir         string
	Env         map[string]string
	Credentials []string
	KeepStdin   bool
	Timeout     time.Duration
	MainClone   string
	State       CommandState
	// CreatedAt is when exec recorded the command.
	CreatedAt  time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
	// Reason is set when the command is finished.
	Reason EndReason
	// ExitCode is set for EndExited, and for EndTimeout or EndCancelled when the backend gave one.
	ExitCode *int
	// ConfirmedStarted false on a lost command means it never started as far as anyone knows.
	ConfirmedStarted bool
	LastOutputAt     *time.Time
	Stdout, Stderr   StreamInfo
	Fetches          []CredentialFetch
	// BackendReachable is false when the backend cannot be reached now; State is then the last one known.
	BackendReachable bool
}

// CommandQuery selects the commands of a sandbox in creation order after After.
type CommandQuery struct {
	// State empty does not filter.
	State CommandState
	// Limit zero means all.
	Limit int
	After ids.CommandID
}

// WriteOutcome is what became of a standard input write.
type WriteOutcome string

// Write outcomes.
const (
	Written      WriteOutcome = "written"
	NotWritten   WriteOutcome = "not-written"
	WriteUnknown WriteOutcome = "unknown"
)

// FileRef names a file or directory under a project root or the service-level fixed directory.
type FileRef struct {
	// Project empty means the service-level fixed directory.
	Project ids.ProjectID
	// Path is slash-separated and relative; empty is the root itself, for listing only.
	Path string
}

// DirEntry is one entry of a directory listing.
type DirEntry struct {
	Name    string
	Dir     bool
	Symlink bool
	Size    int64
	ModTime time.Time
}

// UseKind is the kind of a credential use.
type UseKind string

// Credential use kinds.
const (
	UseToken     UseKind = "token"
	UseSignature UseKind = "signature"
)

// UseOutcome is the outcome of a credential use.
type UseOutcome string

// Credential use outcomes.
const (
	UseSucceeded    UseOutcome = "success"
	UseNoCredential UseOutcome = "no-credential" //nolint:gosec // G101: an outcome name, not a credential
	UseFailed       UseOutcome = "failed"
)

// CredentialUse is one audited use of a credential from inside a sandbox.
type CredentialUse struct {
	Kind UseKind
	At   time.Time
	// BackendID is the sandbox module's id the record was written under.
	BackendID string
	// Platform (the platform address) and Host (the host in the helper request, empty for the CLI
	// wrapper) are for tokens. Platform is empty when the audit row gives no platform address.
	Platform string
	Host     string
	// Credential names the credential used as the audit row gives it: the text of the aliases detail
	// for a token and for an SSH signing request that ended at the credential helper, the
	// credential_id detail for a signature the credential manager handled.
	Credential string
	Outcome    UseOutcome
	// Cause is the credential module's classification of a failure, opaque.
	Cause string
	// The fingerprints are for signatures and come from the sandbox unverified.
	KeyFingerprint     string
	HostKeyFingerprint string
	// HostName is the reverse lookup of HostKeyFingerprint in known_hosts, empty when not found.
	HostName string
}

// UseQuery selects credential uses, read newest first; zero times do not bound, zero Limit is the default page size.
type UseQuery struct {
	Since, Until time.Time
	Limit        int
	Cursor       string
}

// UsePage is one page of credential uses, newest first; Next is empty on the last page.
type UsePage struct {
	Uses []CredentialUse
	Next string
}

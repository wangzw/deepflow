package intake

import (
	"context"
	"encoding/json"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// ControlOrigin is what every control carries to flow besides its own fields.
type ControlOrigin struct {
	// Key is toolKey of the caller's conversation and key: flow's key of the
	// control.
	Key          ids.IdempotencyKey
	Conversation ids.ConversationID
	// Words are the user's words the calling run received, verbatim; possibly
	// empty.
	Words string
}

// ControlReply is a provider's answer to a control: ControlApplied,
// ControlNotApplied with Reason, or ControlPending when flow accepted the
// control and its result comes later on the control-result stream under the
// origin's key.
type ControlReply struct {
	Outcome ControlOutcome
	Reason  string
}

// FlowControls is intake's port to flow's controls of the project,
// requirement, pending-item, grant and instruction group. The adapter belongs
// to the assembly.
//
// Every method takes the tenant from ctx and is called outside any
// transaction. The same o.Key returns the first reply and does not take effect
// again. A refusal is a reply with ControlNotApplied and a reason; an error
// means flow did not record the control, and the caller retries with the same
// key. The adapter validates flow's reply with flow's
// ControlReply.Validate(kind) before mapping it; a reply that fails is an
// error. It maps flow's ErrInvalidRequest, returned without recording the
// control, to an error wrapping ErrInvalidRequest.
type FlowControls interface {
	RegisterProject(ctx context.Context, o ControlOrigin, directory string) (ProjectRegistration, error)
	// SetPolicy passes parameters, a JSON object, verbatim; flow decodes and
	// validates it.
	SetPolicy(ctx context.Context, o ControlOrigin, project ids.ProjectID, parameters json.RawMessage) (PolicySet, error)
	SubmitRequirement(ctx context.Context, o ControlOrigin, r RequirementSubmission) (RequirementSubmitted, error)
	WithdrawRequirement(ctx context.Context, o ControlOrigin, requirement ids.RequirementID) (ControlReply, error)
	AnswerPending(ctx context.Context, o ControlOrigin, a PendingAnswer) (PendingAnswered, error)
	GiveGrant(ctx context.Context, o ControlOrigin, g GrantRequest) (GrantGiven, error)
	RevokeGrant(ctx context.Context, o ControlOrigin, grant string) (ControlReply, error)
	// AddInstruction stores the instruction as the user said it: the adapter
	// passes o.Words as the instruction's words.
	AddInstruction(ctx context.Context, o ControlOrigin, project ids.ProjectID) (InstructionAdded, error)
	DeleteInstruction(ctx context.Context, o ControlOrigin, instruction string) (ControlReply, error)
}

// ProjectRegistration is the reply to RegisterProject: the registered
// project and its remote.
type ProjectRegistration struct {
	ControlReply
	Project ids.ProjectID
	Remote  string
}

// PolicySet is the reply to SetPolicy. MissingCredentials are the credential
// names the parameters declare that the credential directory lacks; they do
// not make the control fail.
type PolicySet struct {
	ControlReply
	MissingCredentials []string
}

// RequirementSubmission is a requirement as the assistant session stated it;
// the user's verbatim words are the origin's Words.
type RequirementSubmission struct {
	Project            ids.ProjectID
	Statement          string
	DesignDocument     string
	TargetBranch       string
	CompletionCriteria string
}

// RequirementSubmitted is the reply to SubmitRequirement. Requirement is
// empty until flow has registered the requirement.
type RequirementSubmitted struct {
	ControlReply
	Requirement ids.RequirementID
}

// GrantTerms are the terms of a grant. Exactly one of Until, not the zero
// time, and UntilRevoked is set; whether Until lies in the future and whether
// the credential names are usable are flow's checks.
type GrantTerms struct {
	Scope        string
	Until        *time.Time
	UntilRevoked bool
	Credentials  []string
}

// GrantRequest asks for a grant of a project; the user's words of the grant
// are the origin's Words.
type GrantRequest struct {
	Project ids.ProjectID
	GrantTerms
}

// PendingAnswer is the user's answer to a pending item. At least one of
// Choice and Content is set; flow interprets Choice against the item's
// options. Grant, when set, is stored as a grant along with the answer.
type PendingAnswer struct {
	Pending ids.PendingID
	Choice  string
	Content string
	Grant   *GrantTerms
}

// PendingAnswered is the reply to AnswerPending. EarlierAnswer is set on a
// refusal because the item was already answered or withdrawn; Grant is the
// stored grant's identifier, and MissingCredentials are as in GrantGiven.
type PendingAnswered struct {
	ControlReply
	EarlierAnswer      string
	Grant              string
	MissingCredentials []string
}

// GrantGiven is the reply to GiveGrant: the stored grant's identifier and the
// credential names it carries that the credential directory lacks, which do
// not make the control fail.
type GrantGiven struct {
	ControlReply
	Grant              string
	MissingCredentials []string
}

// InstructionAdded is the reply to AddInstruction: the stored instruction's
// identifier.
type InstructionAdded struct {
	ControlReply
	Instruction string
}

// ControlFeedResult is a result of a user control on flow's control-result
// stream.
type ControlFeedResult struct {
	// Key is the control's key: "<conversation>:<caller's key>" for controls
	// made through intake.
	Key     ids.IdempotencyKey
	Outcome ControlOutcome
	Reason  string
}

// ControlFeedPage is a page of the control-result stream.
type ControlFeedPage struct {
	// Results are in commit order.
	Results []ControlFeedResult
	// Next is the position after the last record scanned for the page,
	// which may lie past the last result, so an empty page can advance it
	// too. It always advances past the position read after when Results is
	// non-empty.
	Next string
}

// ControlResultFeed is intake's port to flow's control-result stream. The
// adapter belongs to the assembly. Its Waiter is flow's change sequence.
type ControlResultFeed interface {
	changeseq.Waiter

	// ControlResultsAfter returns at most limit results of the tenant in ctx
	// after the position after, read in tx, the caller's transaction. It
	// scans until it has limit results or reaches the stream's tail, so a
	// page shorter than limit means every record up to the tail was
	// scanned. Positions are opaque; empty means the start. An error is a
	// failure the caller retries.
	ControlResultsAfter(ctx context.Context, tx *gorm.DB, after string, limit int) (ControlFeedPage, error)
}

// controlRoster lists the tenants whose control results are followed and
// enters them. speed's tenant catalogue satisfies it.
type controlRoster interface {
	List(ctx context.Context) ([]tenant.Tenant, error)
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

// controlCall is one call of a control tool, handed to controlRunner.
type controlCall struct {
	// Key is the caller's key, checked by toolKey.
	Key string
	// Control is the tool ID.
	Control string
	// Target is the object of the control, shown as "at whom".
	Target string
	// Keyed is true when the provider is idempotent by the origin's key; a
	// settled entry of a call with Keyed false is not invoked again.
	Keyed bool
	// Invoke forwards the control to its provider after the control entry is
	// committed.
	Invoke func(ctx context.Context, o ControlOrigin) (ControlReply, error)
}

// controlRecord is the control entry of a call as stored after the reply.
type controlRecord struct {
	Entry   EntryNo
	Outcome ControlOutcome
	Reason  string
}

// controlRunner records a control in the caller's conversation and forwards
// it.
type controlRunner interface {
	// run records call's control entry as pending with the words of the
	// caller's run and commits, then invokes call.Invoke, then writes a
	// final reply onto the entry if it is still pending. It returns
	// ErrNotAssistant for a caller without a conversation,
	// ErrConversationNotFound or ErrConversationDiscarded for the caller's
	// conversation, and ErrInvalidRequest for a key toolKey refuses or one
	// already used in the conversation for another control or target. An
	// error of Invoke is returned unchanged and leaves the entry pending. An
	// invalid reply is an error and leaves the entry pending too: an outcome
	// other than ControlApplied, ControlNotApplied and ControlPending,
	// ControlNotApplied without a reason, or ControlPending from
	// register-project, which returns its final outcome.
	run(ctx context.Context, c Caller, call controlCall) (controlRecord, error)
}

// controlDeps is what the control tools are built from.
type controlDeps struct {
	Guard     toolGuard
	Runner    controlRunner
	Flow      FlowControls
	Items     FlowItemControls
	Reconcile ReconcileControls
}

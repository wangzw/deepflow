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

// controlOrigin is what every control carries to flow besides its own fields.
type controlOrigin struct {
	// Key is toolKey of the caller's conversation and key: flow's key of the
	// control.
	Key          ids.IdempotencyKey
	Conversation ids.ConversationID
	// Words are the user's words the calling run received, verbatim; possibly
	// empty.
	Words string
}

// controlReply is flow's answer to a control: ControlApplied,
// ControlNotApplied with Reason, or ControlPending when flow accepted the
// control and its result comes later on the control-result stream under the
// origin's key.
type controlReply struct {
	Outcome ControlOutcome
	Reason  string
}

// flowControls is intake's port to flow's controls of the project,
// requirement, pending-item, grant and instruction group. The adapter belongs
// to the assembly.
//
// Every method takes the tenant from ctx and is called outside any
// transaction. The same o.Key returns the first reply and does not take effect
// again. A refusal is a reply with ControlNotApplied and a reason; an error
// means flow did not record the control, and the caller retries with the same
// key. The adapter validates flow's reply with ControlReply.Validate(kind)
// before mapping it; a reply that fails is an error.
type flowControls interface {
	registerProject(ctx context.Context, o controlOrigin, directory string) (projectRegistration, error)
	// setPolicy passes parameters, a JSON object, verbatim; flow decodes and
	// validates it.
	setPolicy(ctx context.Context, o controlOrigin, project ids.ProjectID, parameters json.RawMessage) (policySet, error)
	submitRequirement(ctx context.Context, o controlOrigin, r requirementSubmission) (requirementSubmitted, error)
	withdrawRequirement(ctx context.Context, o controlOrigin, requirement ids.RequirementID) (controlReply, error)
	answerPending(ctx context.Context, o controlOrigin, a pendingAnswer) (pendingAnswered, error)
	giveGrant(ctx context.Context, o controlOrigin, g grantRequest) (grantGiven, error)
	revokeGrant(ctx context.Context, o controlOrigin, grant string) (controlReply, error)
	// addInstruction stores the instruction as the user said it: the adapter
	// passes o.Words as the instruction's words.
	addInstruction(ctx context.Context, o controlOrigin, project ids.ProjectID) (instructionAdded, error)
	deleteInstruction(ctx context.Context, o controlOrigin, instruction string) (controlReply, error)
}

// projectRegistration is the reply to registerProject: the registered
// project and its remote.
type projectRegistration struct {
	controlReply
	Project ids.ProjectID
	Remote  string
}

// policySet is the reply to setPolicy. MissingCredentials are the credential
// names the parameters declare that the credential directory lacks; they do
// not make the control fail.
type policySet struct {
	controlReply
	MissingCredentials []string
}

// requirementSubmission is a requirement as the assistant session stated it;
// the user's verbatim words are the origin's Words.
type requirementSubmission struct {
	Project            ids.ProjectID
	Statement          string
	DesignDocument     string
	TargetBranch       string
	CompletionCriteria string
}

// requirementSubmitted is the reply to submitRequirement. Requirement is
// empty until flow has registered the requirement.
type requirementSubmitted struct {
	controlReply
	Requirement ids.RequirementID
}

// grantTerms are the terms of a grant. Exactly one of Until, not the zero
// time, and UntilRevoked is set; whether Until lies in the future and whether
// the credential names are usable are flow's checks.
type grantTerms struct {
	Scope        string
	Until        *time.Time
	UntilRevoked bool
	Credentials  []string
}

// grantRequest asks for a grant of a project; the user's words of the grant
// are the origin's Words.
type grantRequest struct {
	Project ids.ProjectID
	grantTerms
}

// pendingAnswer is the user's answer to a pending item. At least one of
// Choice and Content is set; flow interprets Choice against the item's
// options. Grant, when set, is stored as a grant along with the answer.
type pendingAnswer struct {
	Pending ids.PendingID
	Choice  string
	Content string
	Grant   *grantTerms
}

// pendingAnswered is the reply to answerPending. EarlierAnswer is set on a
// refusal because the item was already answered or withdrawn; Grant is the
// stored grant's identifier, and MissingCredentials are as in grantGiven.
type pendingAnswered struct {
	controlReply
	EarlierAnswer      string
	Grant              string
	MissingCredentials []string
}

// grantGiven is the reply to giveGrant: the stored grant's identifier and the
// credential names it carries that the credential directory lacks, which do
// not make the control fail.
type grantGiven struct {
	controlReply
	Grant              string
	MissingCredentials []string
}

// instructionAdded is the reply to addInstruction: the stored instruction's
// identifier.
type instructionAdded struct {
	controlReply
	Instruction string
}

// controlFeedResult is a result of a user control on flow's control-result
// stream.
type controlFeedResult struct {
	// Key is the control's key: "<conversation>:<caller's key>" for controls
	// made through intake.
	Key     ids.IdempotencyKey
	Outcome ControlOutcome
	Reason  string
}

// controlFeedPage is a page of the control-result stream.
type controlFeedPage struct {
	// Results are in commit order.
	Results []controlFeedResult
	// Next is the position after the last result: it always advances past
	// the position read after when Results is non-empty, and equals that
	// position when Results is empty.
	Next string
}

// controlResultFeed is intake's port to flow's control-result stream. The
// adapter belongs to the assembly. Its Waiter is flow's change sequence.
type controlResultFeed interface {
	changeseq.Waiter

	// controlResultsAfter returns at most limit results of the tenant in ctx
	// after the position after, read in tx, the caller's transaction.
	// Positions are opaque; empty means the start. An error is a failure the
	// caller retries.
	controlResultsAfter(ctx context.Context, tx *gorm.DB, after string, limit int) (controlFeedPage, error)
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
	Invoke func(ctx context.Context, o controlOrigin) (controlReply, error)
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
	Guard  toolGuard
	Runner controlRunner
	Flow   flowControls
}

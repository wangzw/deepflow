package kinds

// KindAssistantReply is the kind of an assistant session's reply to the user.
const KindAssistantReply Name = "assistant.reply"

// AssistantReply is the only result kind of an assistant session: at least one
// reply to the user and no other member.
type AssistantReply struct {
	Envelope
}

// ResultKind returns KindAssistantReply.
func (*AssistantReply) ResultKind() Name { return KindAssistantReply }

var _ = registerKind[AssistantReply](KindAssistantReply, repliesRequired)

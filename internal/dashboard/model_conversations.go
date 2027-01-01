package dashboard

// ConversationsBlock holds the conversations that are not discarded, as
// Conversations.List returns them, for the list at the top of the conversation
// bar. With a stream project it holds that project's and the global ones.
type ConversationsBlock struct {
	Conversations []ConversationSummary `json:"conversations"`
}

// Block returns BlockConversations.
func (ConversationsBlock) Block() BlockName { return BlockConversations }

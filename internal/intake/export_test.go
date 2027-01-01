package intake

// Exports for the external test package, which is the one that may import
// intake's subpackages.
type (
	NewEntry        = newEntry
	EntryChange     = entryChange
	ConversationRow = conversationRow
	EntryRow        = entryRow
	RunRow          = runRow
	PositionRow     = positionRow
)

var (
	AppendEntry      = appendEntry
	UpdateEntry      = updateEntry
	ReadPosition     = readPosition
	WritePosition    = writePosition
	ErrEntryNotFound = errEntryNotFound
)

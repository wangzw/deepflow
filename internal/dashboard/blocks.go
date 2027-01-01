package dashboard

// BlockName names one block of the pushed content (design-dashboard "块").
// Snapshot and update events key their blocks by it.
type BlockName string

const (
	BlockProjects      BlockName = "projects"
	BlockDispatchStop  BlockName = "dispatch_stop"
	BlockPending       BlockName = "pending"
	BlockAnomalies     BlockName = "anomalies"
	BlockDemands       BlockName = "demands"
	BlockUnits         BlockName = "units"
	BlockTrain         BlockName = "train"
	BlockRecent        BlockName = "recent"
	BlockUsage         BlockName = "usage"
	BlockConversations BlockName = "conversations"
)

// BlockNames returns the ten block names in the page's order, in a new slice
// on every call.
func BlockNames() []BlockName {
	return []BlockName{
		BlockProjects, BlockDispatchStop, BlockPending, BlockAnomalies, BlockDemands,
		BlockUnits, BlockTrain, BlockRecent, BlockUsage, BlockConversations,
	}
}

// BlockValue is the content of one block. The ten block types of this package
// implement it with value receivers, so a block and a pointer to it are both
// values. Block returns the name the value is pushed under. A reader leaves no
// list member of a block nil, so the page receives [] and never null.
type BlockValue interface {
	Block() BlockName
}

// NewBlockValue returns a pointer to a zero value of the block type named n,
// ready to decode into. It returns false for a name outside BlockNames.
func NewBlockValue(n BlockName) (BlockValue, bool) {
	switch n {
	case BlockProjects:
		return &ProjectsBlock{}, true
	case BlockDispatchStop:
		return &DispatchStopBlock{}, true
	case BlockPending:
		return &PendingBlock{}, true
	case BlockAnomalies:
		return &AnomaliesBlock{}, true
	case BlockDemands:
		return &DemandsBlock{}, true
	case BlockUnits:
		return &UnitsBlock{}, true
	case BlockTrain:
		return &TrainBlock{}, true
	case BlockRecent:
		return &RecentBlock{}, true
	case BlockUsage:
		return &UsageBlock{}, true
	case BlockConversations:
		return &ConversationsBlock{}, true
	}
	return nil, false
}

// Source names a lower module whose change sequence a block watches.
type Source string

const (
	SourceExternal  Source = "external"
	SourceTrain     Source = "train"
	SourceLedger    Source = "ledger"
	SourceAgent     Source = "agent"
	SourceTelemetry Source = "telemetry"
	SourceFlow      Source = "flow"
	SourceReconcile Source = "reconcile"
	SourceIntake    Source = "intake"
)

// Sources returns all eight sources, in a new slice on every call.
func Sources() []Source {
	return []Source{
		SourceExternal, SourceTrain, SourceLedger, SourceAgent,
		SourceTelemetry, SourceFlow, SourceReconcile, SourceIntake,
	}
}

// SourcesOf returns the sources whose changes require block n to be read
// again, in a new slice on every call; nil for a name outside BlockNames. The
// open conversation is not a block; it follows SourceIntake.
func SourcesOf(n BlockName) []Source {
	switch n {
	case BlockProjects:
		return []Source{SourceExternal}
	case BlockDispatchStop:
		return []Source{SourceFlow, SourceLedger}
	case BlockPending:
		return []Source{SourceLedger}
	case BlockAnomalies:
		return []Source{SourceReconcile, SourceFlow}
	case BlockDemands:
		return []Source{SourceFlow, SourceLedger}
	case BlockUnits:
		return []Source{SourceFlow, SourceLedger, SourceTrain, SourceAgent, SourceReconcile}
	case BlockTrain:
		return []Source{SourceTrain, SourceFlow}
	case BlockRecent:
		return []Source{SourceFlow, SourceLedger, SourceReconcile}
	case BlockUsage:
		return []Source{SourceTelemetry, SourceAgent}
	case BlockConversations:
		return []Source{SourceIntake}
	}
	return nil
}

package intake

import "gorm.io/gorm"

// queryDeps is what the five query tools need: the database the kinds read
// through, the kind registry and the ports to the lower modules. The
// assembly fills it in.
type queryDeps struct {
	DB        *gorm.DB
	Kinds     *queryKindRegistry
	Commands  QueryCommandOutputs
	Runs      QueryRunOutputs
	Log       ServiceLog
	Ledger    QueryLedgerOverview
	Reconcile QueryReconcileOverview
	Flow      QueryFlowOverview
}

// queryTools builds the five query tools. Every one is open to every session
// kind.
func queryTools(g toolGuard, d queryDeps) []tool {
	return []tool{
		newTool(g, queryKindsOperation(), AudienceAll, queryKindsHandler(d.Kinds)),
		newTool(g, queryListOperation(), AudienceAll, queryListHandler(d.DB, d.Kinds)),
		newTool(g, queryGetOperation(), AudienceAll, queryGetHandler(d.DB, d.Kinds)),
		newTool(g, queryOutputOperation(), AudienceAll, queryOutputHandler(d.Commands, d.Runs, d.Log)),
		newTool(g, queryOverviewOperation(), AudienceAll, queryOverviewHandler(d.DB, d.Ledger, d.Reconcile, d.Flow)),
	}
}

// queryInstructions is the usage text of the query tools, declared as the
// instructions of the MCP server.
const queryInstructions = `Query tools: read what deepflow keeps. They never change anything.

Start with query_kinds. It lists every kind of record, the fields of a full record and the filters query_list accepts for the kind. If the answer would exceed 32 KiB the last kinds are left out; truncated is true and omitted names them.

query_list takes a kind, an optional filter object (keys and values as query_kinds names them), an optional limit (default 50, at most 100) and a cursor. An answer gives id, title, status and time of each record, the total and next. Pass next as cursor to read the following page; an empty next is the last page. Titles are cut to 200 characters. An answer is at most 32 KiB; when entries do not fit, truncated is true and next is the cursor of the first entry left out.

query_get takes a kind and the id query_list showed. A text field longer than 8 KiB is cut; truncated lists the field, its size in bytes and the offset next. To read on, call query_get again with field and from set to that offset; each answer returns at most 8 KiB of it. An answer is at most 32 KiB: when the record does not fit, more text is cut (truncated then gives the new next) and a large value that is not text is left out (truncated lists it with omitted true).

query_output reads saved output: a command (command), one run of a session (run) or the service log (log true). For a command or run, stream is stdout (default) or stderr, and from is the byte offset; pass the next of the previous answer to continue, and stop when ended is true. gaps lists byte ranges that were not kept. For the log, pass next_position as position; since, until, module and contains narrow it. An answer is at most 32 KiB once encoded, so text with many quotes, newlines or control characters comes in smaller pieces; truncated is true when the answer stopped early, and next or next_position is where to continue.

query_overview gives the state of work in one project (or all projects when project is empty): item counts by state, open pending items, anomalies, waiting units and whether dispatch is stopped. Each list has at most 100 entries, titles and summaries at most 200 characters, and the answer at most 32 KiB; a list that lost entries has truncated true, and so does the answer when the size cut it.

Errors: a 404 names an unknown kind or a record that does not exist; a 422 names a bad filter, cursor, offset or id; a 502 names the module that failed to answer, and trying again later may work.`

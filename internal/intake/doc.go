// Package intake provides the MCP tools that query the state of the whole
// system and, for the assistant session only, control it, and it runs the
// assistant session and keeps its conversations.
//
// The package holds the contract the intake units and dashboard code against.
// Every file belongs to one area: conversations_* (the conversation interface
// and its implementation), dispatch_*, digest_*, live_*, guard_*, query_*,
// tell_*, control_*, assemble* (the entry that builds the other areas). Units
// add files of their own area and do not share a file. The assembly files,
// module.go, instance.go and adapter_*, live in the subpackage
// internal/intake/assembly, not in this package.
//
// Every operation takes the tenant from its context, and background work
// enters the tenant of the record it handles. intake opens every write
// transaction it makes and bumps its change sequence once after each commit.
package intake

// ModuleName is the name of the module in configuration, tables and logs.
const ModuleName = "intake"

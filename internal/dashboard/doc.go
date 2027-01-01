// Package dashboard provides the web page through which the user follows the work and talks to the assistant session, pushing changes over server-sent events.
//
// The root package holds the contract the dashboard units code against and,
// later, the server implementation files, one area per file name prefix:
// stream_* (the connection and the push core), block_<name>* (block readers),
// conversation_* and markdown* (the conversation interface and the Markdown
// renderer). Units add files of their own area and do not share a file. The
// frontend is in web/, the browser test support in webtest/, and the assembly
// files (the module value and the adapters to the lower modules) in the
// subpackage internal/dashboard/assembly.
//
// Every interface of the contract is exported, because the adapters in the
// assembly subpackage implement them. Every operation takes the tenant from
// its context; no request carries a tenant.
package dashboard

// ModuleName is the name of the module in configuration, tables and logs.
const ModuleName = "dashboard"

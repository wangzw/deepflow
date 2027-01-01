// Package exec is the execution interface: it creates, suspends, resumes and destroys sandboxes and runs commands in them.
//
// This root package holds the contract other modules and exec's own units share: the value types, the
// errors and the interfaces Sandboxes, Commands, OutputReader, Files, Credentials and CredentialUses.
// It imports none of exec's sub-packages and no speed package. The rules below hold for every method
// of the interfaces unless its comment says otherwise.
//
//   - The tenant comes from ctx (speed's tenant.FromContext). A context without one returns speed's
//     tenant.ErrNoTenantInContext unchanged. Credentials.DeclareVariables and Credentials.CheckName need
//     no tenant.
//   - No method takes a caller's transaction. Callers call exec outside their own transactions, and
//     queries report live backend state.
//   - A request is checked with its Validate method before anything else; a failure wraps
//     ErrInvalidRequest.
//   - Errors are matched with errors.Is against the sentinels and read with errors.As for the
//     structured ones. An error matching none of them means the operation failed and may be repeated
//     with the same arguments; WriteStdin is the exception, its outcome says whether to repeat.
package exec

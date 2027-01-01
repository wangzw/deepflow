// Package lifecycle implements exec.Sandboxes, the signing helper's supervision and the bringing of
// a record in line with the sandbox module, over speed's sandbox module and exec's sandbox records.
//
// Rules for every file of the package:
//   - The tenant comes from ctx; a context without one returns tenant.ErrNoTenantInContext unchanged.
//   - Operations on one sandbox id run one at a time in this process; operations on different
//     sandboxes run in parallel.
//   - No call to the sandbox module, the credential module or external runs inside a records
//     transaction.
//   - The text of an error from the sandbox module is neither returned nor logged, since sessions
//     read the service log; errors carry exec's own text, and the log names the sentinel that
//     matched and, for a refused mount, the directory the returned error names.
package lifecycle

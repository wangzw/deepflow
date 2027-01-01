// Package line runs train's processing lines: one line per project in each
// tenant, which runs the project's processings one at a time, in the order
// they were given. A processing handles an operation, the result of an
// action or the passing of the poll interval together with a round on every
// target branch of the project, in one transaction.
package line

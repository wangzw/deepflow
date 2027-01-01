// Package service implements train's operations and its event reads on top of
// the processing lines: each operation runs in one processing of its
// project, and the queries of train.Reader other than ReadEvents and the
// change wait are not part of it.
package service

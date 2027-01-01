// Package service implements stats.Service over the ports of
// internal/stats/port: it reads the facts of one scope in one read-only
// transaction and hands them to tally.Compute, which does all the counting.
package service

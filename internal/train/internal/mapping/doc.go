// Package mapping converts between train's core and its stored records: a
// project's records to one core state per target branch and back, the core's
// constants to the contract's strings, and a decision's events and reply to
// the contract's events, outcomes and rejections. It reads no database and no
// clock.
package mapping

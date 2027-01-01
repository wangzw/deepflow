// Package transcript reads Claude Code's session records: where a session's
// record lies in Claude Code's configuration directory and what one run of the
// session left in it. It knows the record layout and entries of Claude Code
// 2.1.352, reads only through port.SessionRecords and judges no outcome.
//
// The package never logs, and no text it returns holds a line of a record
// other than a Bash command's own text.
package transcript

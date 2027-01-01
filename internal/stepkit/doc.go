// Package stepkit holds what every script step of deepflow shares: a git runner that
// refuses repository configuration able to run programs (Git), the table of outcome exit
// codes (ExitCode), and the registration of subcommands on the bundled step program
// (Subcommand, Main).
//
// A subcommand is named <module>-<step>, for example train-replay, and is built on speed's
// client commands. Packages that provide subcommands import no package that registers
// speed modules or opens the database.
package stepkit

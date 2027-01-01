// Package credentials holds the rules of design-flow "授权和对外动作" for the
// credentials a session needs: which named credentials a run is handed and
// which are withheld, what happens when a credential cannot be obtained so a
// session does not start, and the second reading of the credential directory
// after the user answers that the files are in place. It registers the rules
// of the inputs that concern them and exports the helpers other decision
// units call. It is pure: it reads a snapshot and returns writes. Only
// credential names appear in anything it returns, never a value.
package credentials

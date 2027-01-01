package results

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// maxProblems bounds the problems one result reports.
const maxProblems = 50

// Problem is one reason a result file is not valid.
type Problem struct {
	// Path is the JSON pointer (RFC 6901) of the offending value in the result
	// file, empty for the whole file.
	Path string
	// Message says what is wrong, in one line of plain English.
	Message string
}

// InvalidError is the error of Check for a result file that is not valid.
type InvalidError struct {
	// Problems lists the problems ordered by path, then by the rule broken.
	// It holds at most 50; when there are more, a last problem for the whole
	// file says how many more.
	Problems []Problem
}

func (e *InvalidError) Error() string {
	return "invalid result: " + strings.Join(e.Reasons(), "; ")
}

// Reasons returns one line per problem, in the order of Problems, written
// "<path>: <message>" with "/" for the whole file. A path holding a character
// that cannot be printed is quoted, so that every reason stays one line.
func (e *InvalidError) Reasons() []string {
	reasons := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		path := p.Path
		switch {
		case path == "":
			path = "/"
		case strings.ContainsFunc(path, func(r rune) bool { return !unicode.IsPrint(r) }):
			path = strconv.Quote(path)
		}
		reasons[i] = path + ": " + p.Message
	}
	return reasons
}

// invalid orders the problems by path, then keyword, drops repeats and keeps
// at most maxProblems.
func invalid(ps []problem) *InvalidError {
	slices.SortStableFunc(ps, func(a, b problem) int {
		return cmp.Or(comparePointers(a.path, b.path), strings.Compare(a.keyword, b.keyword), strings.Compare(a.message, b.message))
	})
	ps = slices.Compact(ps)
	problems := make([]Problem, 0, min(len(ps), maxProblems+1))
	for _, p := range ps[:min(len(ps), maxProblems)] {
		problems = append(problems, Problem{Path: p.path, Message: p.message})
	}
	if len(ps) > maxProblems {
		problems = append(problems, Problem{Message: fmt.Sprintf("%d more problems are not reported", len(ps)-maxProblems)})
	}
	return &InvalidError{Problems: problems}
}

// fileProblem is the error for a single problem of the whole file.
func fileProblem(message string) *InvalidError {
	return &InvalidError{Problems: []Problem{{Message: message}}}
}

// comparePointers orders JSON pointers token by token, array indexes by
// value.
func comparePointers(a, b string) int {
	at, bt := strings.Split(a, "/"), strings.Split(b, "/")
	for i := range min(len(at), len(bt)) {
		if isIndex(at[i]) && isIndex(bt[i]) {
			if c := cmp.Compare(len(at[i]), len(bt[i])); c != 0 {
				return c
			}
		}
		if c := strings.Compare(at[i], bt[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(at), len(bt))
}

func isIndex(token string) bool {
	return token != "" && strings.Trim(token, "0123456789") == ""
}

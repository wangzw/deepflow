package host

import (
	"slices"
	"strings"
)

// ConfigError reports every problem found in a configuration at once.
// Error gives "invalid configuration <file>:" followed by one line per
// problem, "<key>: <value>: <requirement>", leaving out the parts that are
// empty. errors.Is and errors.As reach the cause of a problem that has one,
// such as fs.ErrNotExist for a configuration file that does not exist.
type ConfigError struct {
	// File is the absolute path of the configuration file; it is empty for a
	// document given to DecodeConfig.
	File string
	// Problems are ordered by Key; problems without a key come first.
	Problems []ConfigProblem
}

// ConfigProblem is one problem of a configuration.
type ConfigProblem struct {
	// Key is the full path of the key, such as paths.project-roots.work. It
	// is empty for a problem of the whole file or of the host.
	Key string
	// Value is the value as written: a scalar's text, "" for an empty
	// string, (not set) when the key is missing or null, and mapping or list
	// for a container.
	Value string
	// Requirement states what the value must be.
	Requirement string

	cause error
}

func newConfigError(file string, problems []ConfigProblem) *ConfigError {
	sorted := slices.Clone(problems)
	slices.SortStableFunc(sorted, func(a, b ConfigProblem) int { return strings.Compare(a.Key, b.Key) })
	return &ConfigError{File: file, Problems: sorted}
}

func (e *ConfigError) Error() string {
	var b strings.Builder
	b.WriteString("invalid configuration")
	if e.File != "" {
		b.WriteString(" ")
		b.WriteString(e.File)
	}
	b.WriteString(":")
	for _, p := range e.Problems {
		b.WriteString("\n")
		b.WriteString(p.line())
	}
	return b.String()
}

// Unwrap returns the causes of the problems that have one.
func (e *ConfigError) Unwrap() []error {
	var causes []error
	for _, p := range e.Problems {
		if p.cause != nil {
			causes = append(causes, p.cause)
		}
	}
	return causes
}

func (p ConfigProblem) line() string {
	parts := make([]string, 0, 3)
	for _, part := range []string{p.Key, p.Value, p.Requirement} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, ": ")
}

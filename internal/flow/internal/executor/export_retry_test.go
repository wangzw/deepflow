package executor

// RetryEntries is the number of entries of the retry table, for the external
// tests.
func (e *Executor) RetryEntries() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.retry)
}

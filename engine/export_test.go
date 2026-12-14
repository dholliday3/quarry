package engine

import "time"

// SetPassageFormat swaps the passage format for a test, as an upgrade
// would, and returns a function that puts it back.
func SetPassageFormat(f string) func() {
	old := passageFormat
	passageFormat = f
	return func() { passageFormat = old }
}

// SetAssistTimeouts shortens the model steps' deadlines for a test.
func SetAssistTimeouts(rewrite, pick time.Duration) func() {
	r, p := rewriteTimeout, pickTimeout
	rewriteTimeout, pickTimeout = rewrite, pick
	return func() { rewriteTimeout, pickTimeout = r, p }
}

// PassageFormat is the current passage format.
func PassageFormat() string { return passageFormat }

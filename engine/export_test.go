package engine

// SetPassageFormat swaps the passage format for a test, as an upgrade
// would, and returns a function that puts it back.
func SetPassageFormat(f string) func() {
	old := passageFormat
	passageFormat = f
	return func() { passageFormat = old }
}

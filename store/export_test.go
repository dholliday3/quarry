package store

// SetDeleteChunk shrinks DeleteSource's chunks for a test.
func SetDeleteChunk(n int) func() {
	old := deleteChunk
	deleteChunk = n
	return func() { deleteChunk = old }
}

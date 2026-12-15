//go:build race

package parse

// raceOverhead is the extra writable memory a race-detector build maps for
// its own bookkeeping; such builds are for tests only.
const raceOverhead = 1 << 30

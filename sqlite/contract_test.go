package sqlite_test

import (
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
)

var (
	_ store.Backend     = (*sqlite.DB)(nil)
	_ store.BatchWriter = (*sqlite.DB)(nil)
	_ search.Index      = (*sqlite.DB)(nil)
)

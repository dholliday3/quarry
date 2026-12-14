package bench

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// pgSizes reports the size of Quarry's document and passage tables and
// each of their indexes, in the schema the pool's search_path names.
func pgSizes(ctx context.Context, pool *pgxpool.Pool) (*PGSizes, error) {
	out := &PGSizes{}
	for _, t := range []string{"documents", "passages"} {
		ts := TableSize{Name: t}
		err := pool.QueryRow(ctx, `SELECT pg_total_relation_size(c.oid), pg_relation_size(c.oid), pg_indexes_size(c.oid),
				COALESCE(pg_total_relation_size(NULLIF(c.reltoastrelid, 0)), 0)
			FROM pg_class c WHERE c.oid = to_regclass($1)`, t).Scan(&ts.Total, &ts.Heap, &ts.Indexes, &ts.Toast)
		if err != nil {
			return nil, fmt.Errorf("size of %s: %w", t, err)
		}
		out.Tables = append(out.Tables, ts)
		out.Total += ts.Total
	}
	rows, err := pool.Query(ctx, `SELECT t.relname, i.relname, pg_relation_size(i.oid)
		FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class t ON t.oid = x.indrelid
		WHERE x.indrelid IN (to_regclass('documents'), to_regclass('passages'))
		ORDER BY t.relname, i.relname`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var s IndexSize
		if err := rows.Scan(&s.Table, &s.Name, &s.Bytes); err != nil {
			return nil, err
		}
		out.Indexes = append(out.Indexes, s)
	}
	return out, rows.Err()
}

// processMemory returns this process's resident set and its peak, from
// /proc on Linux; elsewhere the Go runtime's view.
func processMemory() (rss, peak, heap int64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heap = int64(ms.HeapAlloc)
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return int64(ms.Sys), int64(ms.Sys), heap
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		kb, _ := strconv.ParseInt(fields[1], 10, 64)
		switch fields[0] {
		case "VmRSS:":
			rss = kb << 10
		case "VmHWM:":
			peak = kb << 10
		}
	}
	return rss, peak, heap
}

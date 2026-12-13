package bench

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"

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

// typesenseJSON reads one of Typesense's JSON status endpoints.
func typesenseJSON(ctx context.Context, url, key, endpoint string) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(url, "/")+endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-TYPESENSE-API-KEY", key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("typesense %s: status %d", endpoint, resp.StatusCode)
	}
	var m map[string]any
	return m, json.NewDecoder(resp.Body).Decode(&m)
}

// number reads a metric Typesense reports as a string or a number.
func number(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case string:
		f, _ := strconv.ParseFloat(x, 64)
		return f
	}
	return 0
}

type tsSnapshot struct {
	allocated, resident, diskUsed, dataDir int64
}

func typesenseSnapshot(ctx context.Context, url, key, dataDir string) (tsSnapshot, error) {
	m, err := typesenseJSON(ctx, url, key, "/metrics.json")
	if err != nil {
		return tsSnapshot{}, err
	}
	s := tsSnapshot{
		allocated: int64(number(m["typesense_memory_allocated_bytes"])),
		resident:  int64(number(m["typesense_memory_resident_bytes"])),
		diskUsed:  int64(number(m["system_disk_used_bytes"])),
		dataDir:   duBytes(dataDir),
	}
	return s, nil
}

// typesenseStats keeps the numeric fields of /stats.json, flattened.
func typesenseStats(ctx context.Context, url, key string) map[string]float64 {
	m, err := typesenseJSON(ctx, url, key, "/stats.json")
	if err != nil {
		return nil
	}
	out := map[string]float64{}
	for k, v := range m {
		switch x := v.(type) {
		case float64:
			out[k] = x
		case map[string]any:
			for k2, v2 := range x {
				if f, ok := v2.(float64); ok {
					out[k+" "+k2] = f
				}
			}
		}
	}
	return out
}

// duBytes is the disk use of a directory, or 0 when it cannot be read.
func duBytes(dir string) int64 {
	if dir == "" {
		return 0
	}
	out, err := exec.Command("du", "-sb", dir).Output()
	if err != nil {
		return 0
	}
	f := strings.Fields(string(out))
	if len(f) == 0 {
		return 0
	}
	v, _ := strconv.ParseInt(f[0], 10, 64)
	return v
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

package sqlite_test

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/sqlite"
)

// QUARRY_SCAN_PASSAGES=290000 go test -run TestScanSpeed -v ./sqlite
func TestScanSpeed(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("QUARRY_SCAN_PASSAGES"))
	if n == 0 {
		t.Skip("set QUARRY_SCAN_PASSAGES to time a vector scan")
	}
	for _, full := range []bool{false, true} {
		d, err := sqlite.MeasureVectorScan(context.Background(), 768, n, sqlite.Options{FullPrecision: full})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%d passages x 768, full precision %v: %v", n, full, d)
	}
}

// QUARRY_OPEN_PATH=/path/to/quarry.db go test -run TestOpenTime -v ./sqlite
func TestOpenTime(t *testing.T) {
	path := os.Getenv("QUARRY_OPEN_PATH")
	if path == "" {
		t.Skip("set QUARRY_OPEN_PATH to time opening a database")
	}
	start := time.Now()
	db, err := sqlite.Open(context.Background(), path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st, err := db.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("opened %d passages in %v; heap %d MB, vectors %d MB, RSS %d MB", st.Passages, time.Since(start), ms.HeapAlloc>>20, st.VectorBytes>>20, rss()>>20)
}

func rss() int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[0] == "VmRSS:" {
			kb, _ := strconv.ParseInt(f[1], 10, 64)
			return kb * 1024
		}
	}
	return 0
}

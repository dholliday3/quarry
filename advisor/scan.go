// Package advisor decides which storage tier fits a workspace before
// anything is indexed:
//
//  1. Scan: list what the sources hold, metadata only (counts, sizes, kinds,
//     when things last changed). Nothing is stored.
//  2. Estimate: passages, disk, memory, indexing time and embedding cost.
//  3. Sample test: index a slice into a throwaway SQLite file, generate test
//     questions from it, and measure accuracy, speed and permission leaks.
//  4. Advise: the SQLite tier or the Postgres tier, with the reasons.
package advisor

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/dholliday3/quarry/parse"
)

// Item is one thing a source holds, as a scan sees it: no content.
type Item struct {
	ExternalID string
	// Kind is the file extension or the source's own type ("message", "page").
	Kind string
	// Bytes is the item's size at the source. For files this is the file
	// size; for text items, the text length.
	Bytes int64
	// UpdatedAt is Unix seconds; 0 when unknown.
	UpdatedAt int64
	// Supported is false for items Quarry cannot read text from.
	Supported bool
}

// Scanner lists a source's items without reading their content. A
// connector that can list cheaply (file listings, API list endpoints with
// sizes) implements it; the advisor never stores what it sees.
type Scanner interface {
	Scan(ctx context.Context, fn func(Item) error) error
}

// Inventory sums up a scan.
type Inventory struct {
	Items       int                  `json:"items"`
	Bytes       int64                `json:"bytes"`
	Unsupported int                  `json:"unsupported"`
	ByKind      map[string]KindStats `json:"by_kind"`
	// Changed30d counts items updated in the 30 days before the scan, the
	// basis for how much syncing will write.
	Changed30d int   `json:"changed_30d"`
	Undated    int   `json:"undated"`
	ScannedAt  int64 `json:"scanned_at"`
}

type KindStats struct {
	Items int   `json:"items"`
	Bytes int64 `json:"bytes"`
	// Sizes keeps each item's size, so the estimate can chunk items one by
	// one: one huge file and many small ones make very different passages.
	Sizes []int64 `json:"-"`
}

// Take runs scanners and sums what they list.
func Take(ctx context.Context, scanners ...Scanner) (Inventory, error) {
	inv := Inventory{ByKind: map[string]KindStats{}, ScannedAt: time.Now().Unix()}
	cutoff := time.Now().Add(-30 * 24 * time.Hour).Unix()
	for _, s := range scanners {
		err := s.Scan(ctx, func(it Item) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !it.Supported {
				inv.Unsupported++
				return nil
			}
			inv.Items++
			inv.Bytes += it.Bytes
			k := inv.ByKind[it.Kind]
			k.Items++
			k.Bytes += it.Bytes
			k.Sizes = append(k.Sizes, it.Bytes)
			inv.ByKind[it.Kind] = k
			switch {
			case it.UpdatedAt == 0:
				inv.Undated++
			case it.UpdatedAt >= cutoff:
				inv.Changed30d++
			}
			return nil
		})
		if err != nil {
			return inv, err
		}
	}
	return inv, nil
}

// Dir scans a folder by the files connector's rules: supported files up to
// parse.MaxFileBytes, hidden files and folders skipped, symlinks followed
// only to files inside the folder, and folders whose .quarry-acl names
// nobody left out. Folders it cannot read are counted, not fatal.
type Dir struct{ Root string }

// aclFile is the files connector's permission file.
const aclFile = ".quarry-acl"

func hidden(rel string) bool {
	for _, part := range strings.Split(rel, "/") {
		if strings.HasPrefix(part, ".") && part != "." {
			return true
		}
	}
	return false
}

func (d Dir) Scan(ctx context.Context, fn func(Item) error) error {
	_, err := d.walk(ctx, fn)
	return err
}

// walk calls fn for every file and returns how many folders it could not
// read.
func (d Dir) walk(ctx context.Context, fn func(Item) error) (int, error) {
	root, err := os.OpenRoot(d.Root)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	unreadable := 0
	closed := map[string]bool{} // folder -> its .quarry-acl names nobody
	isClosed := func(dir string) bool {
		for ; ; dir = path.Dir(dir) {
			c, ok := closed[dir]
			if !ok {
				c = false
				if data, err := root.ReadFile(path.Join(dir, aclFile)); err == nil {
					c = true
					for _, line := range strings.Split(string(data), "\n") {
						line, _, _ = strings.Cut(line, "#")
						if strings.TrimSpace(line) != "" {
							c = false
							break
						}
					}
					closed[dir] = c
					return c
				}
				closed[dir] = false
			} else if c {
				return true
			}
			if dir == "." {
				return false
			}
		}
	}
	err = fs.WalkDir(root.FS(), ".", func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			if p != "." {
				unreadable++
				if e != nil && e.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if p == "." || e.IsDir() {
			if p != "." && hidden(p) {
				return fs.SkipDir
			}
			return nil
		}
		if hidden(p) {
			return nil
		}
		var info fs.FileInfo
		switch {
		case e.Type()&fs.ModeSymlink != 0:
			if info, err = root.Stat(p); err != nil || !info.Mode().IsRegular() {
				return nil // leaves the folder, broken, or a folder
			}
		case e.Type().IsRegular():
			if info, err = e.Info(); err != nil {
				return nil
			}
		default:
			return nil
		}
		if isClosed(path.Dir(p)) {
			return nil
		}
		return fn(Item{
			ExternalID: p,
			Kind:       parse.Ext(p),
			Bytes:      info.Size(),
			UpdatedAt:  info.ModTime().Unix(),
			Supported:  parse.Supported(p) && info.Size() <= parse.MaxFileBytes,
		})
	})
	return unreadable, err
}

// Sample reads up to n supported files from the folder, spread evenly
// over the listing so one big subfolder does not dominate.
func (d Dir) Sample(ctx context.Context, n int) ([]SampleDoc, error) {
	var items []Item
	if err := d.Scan(ctx, func(it Item) error {
		if it.Supported {
			items = append(items, it)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ExternalID < items[j].ExternalID })
	root, err := os.OpenRoot(d.Root)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var out []SampleDoc
	for _, it := range spread(items, n) {
		doc := SampleDoc{ID: it.ExternalID, Title: path.Base(it.ExternalID), Kind: it.Kind, SourceBytes: it.Bytes}
		data, err := readCapped(root, it.ExternalID)
		if err == nil {
			doc.Text, err = parse.Extract(it.ExternalID, data)
		}
		if err != nil {
			doc.Unreadable = true
		}
		out = append(out, doc)
	}
	return out, nil
}

// readCapped reads a file, refusing one that grew past parse.MaxFileBytes
// since the scan.
func readCapped(root *os.Root, name string) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, parse.MaxFileBytes+1))
	if err == nil && len(data) > parse.MaxFileBytes {
		err = fmt.Errorf("%s is over %d bytes", name, parse.MaxFileBytes)
	}
	return data, err
}

// spread picks n items at even steps through the list.
func spread[T any](xs []T, n int) []T {
	if n <= 0 || len(xs) <= n {
		return xs
	}
	out := make([]T, 0, n)
	step := float64(len(xs)) / float64(n)
	for i := range n {
		out = append(out, xs[int(float64(i)*step)])
	}
	return out
}

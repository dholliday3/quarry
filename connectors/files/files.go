// Package files indexes a folder: Markdown and text, PDF, Word,
// PowerPoint, spreadsheets and HTML (whatever parse.Supported reads).
//
// Config:
//
//		{"path": "handbook", "acl": ["public"], "url_prefix": "https://git.example/docs"}
//
//	  - path: the folder. A relative path is taken inside Env.FilesRoot; any
//	    path must resolve, after symlinks, inside Env.FilesRoot. An empty
//	    FilesRoot disables the connector.
//	  - acl: the ACL of files no .quarry-acl covers (default ["public"]);
//	    default_acl is accepted as an older name.
//	  - url_prefix: optional; a document's URL is the prefix and its path.
//
// Permissions also come from .quarry-acl files: one token per line (# starts
// a comment), applying to the folder they sit in and everything below until
// a deeper .quarry-acl replaces them. A .quarry-acl with no tokens hides
// its folder: files nobody may read are not indexed.
//
// Hidden files and folders (a name starting with a dot) are skipped, as are
// files over parse.MaxFileBytes and symlinks: a symlink to a file is
// followed only when it stays inside the folder (reads go through os.Root,
// so nothing outside it is ever opened), and symlinked folders are not
// walked.
//
// The cursor records each file's size, modification time and ACL, so an
// unchanged file is not read again; a run ends with Retain, so deleted
// files are removed. A large folder is read over several batches.
package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/parse"
)

// Kind is the source kind this package registers.
const Kind = "files"

// ACLFile names the per-folder permission files.
const ACLFile = ".quarry-acl"

// Batch limits: a batch stops once it holds this many files or has read
// this many bytes; the rest follow in later batches of the same run.
const (
	maxBatchFiles = 200
	maxBatchBytes = 64 << 20
)

// Config is a files source's config.
type Config struct {
	Path       string   `json:"path"`
	ACL        []string `json:"acl"`
	DefaultACL []string `json:"default_acl"`
	URLPrefix  string   `json:"url_prefix"`
}

// Connector walks one folder.
type Connector struct {
	cfg        Config
	defaultACL []string
	env        connector.Env
	log        *slog.Logger
}

// New is the files Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := connector.DecodeConfig(config, &cfg); err != nil {
		return nil, fmt.Errorf("files source config: %w", err)
	}
	if env.FilesRoot == "" {
		return nil, errors.New("the files connector is disabled: no files root is configured")
	}
	if strings.TrimSpace(cfg.Path) == "" {
		return nil, errors.New("files source config: path is required")
	}
	tokens := cfg.ACL
	if tokens == nil {
		tokens = cfg.DefaultACL
	}
	if tokens == nil {
		tokens = []string{acl.Public}
	}
	def := acl.Normalize(tokens)
	if len(def) == 0 {
		return nil, errors.New("files source config: acl is empty, so nobody could read the files")
	}
	log := env.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	c := &Connector{cfg: cfg, defaultACL: def, env: env, log: log}
	// Fail early on a path that exists and leaves the root; a missing
	// folder is reported when a run starts.
	if _, err := c.resolve(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	return c, nil
}

// resolve returns the folder's real path, checking it is inside FilesRoot.
func (c *Connector) resolve() (string, error) {
	if c.env.FilesRoot == "" {
		return "", errors.New("the files connector is disabled: no files root is configured")
	}
	base, err := filepath.Abs(c.env.FilesRoot)
	if err != nil {
		return "", err
	}
	if base, err = filepath.EvalSymlinks(base); err != nil {
		return "", fmt.Errorf("files root: %w", err)
	}
	p := c.cfg.Path
	if !filepath.IsAbs(p) {
		p = filepath.Join(base, p)
	}
	real, err := filepath.EvalSymlinks(p)
	if err != nil {
		return "", fmt.Errorf("files source folder %s: %w", c.cfg.Path, err)
	}
	if !inside(base, real) {
		return "", fmt.Errorf("files source folder %s is outside the files root", c.cfg.Path)
	}
	st, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !st.IsDir() {
		return "", fmt.Errorf("files source path %s is not a folder", c.cfg.Path)
	}
	return real, nil
}

func inside(base, p string) bool {
	rel, err := filepath.Rel(base, p)
	if err != nil || filepath.IsAbs(rel) {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func (c *Connector) open() (*os.Root, error) {
	real, err := c.resolve()
	if err != nil {
		return nil, err
	}
	return os.OpenRoot(real)
}

// fileState is what the cursor remembers of a file.
type fileState struct {
	Size  int64  `json:"s"`
	MTime int64  `json:"m"` // Unix nanoseconds
	ACL   string `json:"a"` // fingerprint of the ACL it was sent with
}

type cursorState struct {
	// ACL is the config ACL of the run that wrote the cursor; when the
	// config changes, every file is sent again.
	ACL   []string             `json:"acl"`
	Files map[string]fileState `json:"files"`
}

// entry is one indexable file found by a walk.
type entry struct {
	rel  string
	size int64
	mod  int64
	acl  []string
}

func fingerprint(tokens []string) string {
	s := append([]string(nil), tokens...)
	sort.Strings(s)
	sum := sha256.Sum256([]byte(strings.Join(s, "\n")))
	return hex.EncodeToString(sum[:8])
}

func hidden(rel string) bool {
	for _, part := range strings.Split(rel, "/") {
		if strings.HasPrefix(part, ".") && part != "." {
			return true
		}
	}
	return false
}

// acls finds the ACL that applies to a folder: the nearest .quarry-acl at
// or above it, else the default.
type acls struct {
	root  *os.Root
	def   []string
	cache map[string][]string
}

func (a *acls) of(dir string) []string {
	if v, ok := a.cache[dir]; ok {
		return v
	}
	var v []string
	data, err := a.root.ReadFile(path.Join(dir, ACLFile))
	if err == nil {
		var tokens []string
		for _, line := range strings.Split(string(data), "\n") {
			line, _, _ = strings.Cut(line, "#")
			if line = strings.TrimSpace(line); line != "" {
				tokens = append(tokens, line)
			}
		}
		v = acl.Normalize(tokens)
	} else if !errors.Is(err, fs.ErrNotExist) {
		// An ACL file that exists but cannot be read hides its folder,
		// rather than letting it inherit wider permissions.
		v = []string{}
	} else if dir == "." {
		v = a.def
	} else {
		v = a.of(path.Dir(dir))
	}
	a.cache[dir] = v
	return v
}

// walk lists the indexable files under the root, sorted by path.
func (c *Connector) walk(root *os.Root) ([]entry, error) {
	as := &acls{root: root, def: c.defaultACL, cache: map[string][]string{}}
	var out []entry
	err := fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == "." {
			return nil
		}
		if hidden(p) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		var info fs.FileInfo
		switch {
		case d.IsDir():
			return nil
		case d.Type()&fs.ModeSymlink != 0:
			// Followed only to a file inside the root; os.Root refuses one
			// that leaves it.
			info, err = root.Stat(p)
			if err != nil {
				c.log.Debug("skipping a symlink that leaves the folder or is broken", "file", p, "error", err)
				return nil
			}
			if !info.Mode().IsRegular() {
				return nil
			}
		case d.Type().IsRegular():
			if info, err = d.Info(); err != nil {
				return err
			}
		default:
			return nil
		}
		if !parse.Supported(p) || info.Size() > parse.MaxFileBytes {
			return nil
		}
		tokens := as.of(path.Dir(p))
		if len(tokens) == 0 {
			return nil // nobody may read it
		}
		out = append(out, entry{rel: p, size: info.Size(), mod: info.ModTime().UnixNano(), acl: tokens})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].rel < out[j].rel })
	return out, err
}

// NextBatch walks the folder, sends the files that changed since the
// cursor, and ends the run with Retain once every changed file is sent.
func (c *Connector) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	root, err := c.open()
	if err != nil {
		return connector.Batch{}, err
	}
	defer root.Close()
	var st cursorState
	if cursor != "" {
		if err := json.Unmarshal([]byte(cursor), &st); err != nil {
			c.log.Warn("ignoring an unreadable files cursor; reading every file again", "error", err)
			st = cursorState{}
		}
	}
	if st.Files == nil || !sameTokens(st.ACL, c.defaultACL) {
		st = cursorState{ACL: c.defaultACL, Files: map[string]fileState{}}
	}
	entries, err := c.walk(root)
	if err != nil {
		return connector.Batch{}, fmt.Errorf("walk %s: %w", c.cfg.Path, err)
	}
	var events []connector.Event
	read, budget := 0, 0
	more := false
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return connector.Batch{}, err
		}
		now := fileState{Size: e.size, MTime: e.mod, ACL: fingerprint(e.acl)}
		if old, ok := st.Files[e.rel]; ok && old == now {
			continue
		}
		if read >= maxBatchFiles || budget >= maxBatchBytes {
			more = true
			break
		}
		read++
		budget += int(e.size)
		doc, err := c.document(root, e)
		// Remember the file either way: an unreadable one is tried again
		// when it changes.
		st.Files[e.rel] = now
		if err != nil {
			// Keeping the older copy would also keep its older ACL.
			c.log.Warn("could not read a file; indexing its title only", "file", e.rel, "error", err)
			doc = c.describe(e, "")
		}
		events = append(events, connector.Upsert{Doc: doc})
	}
	if !more {
		keep := make([]string, 0, len(entries))
		present := make(map[string]bool, len(entries))
		for _, e := range entries {
			keep = append(keep, e.rel)
			present[e.rel] = true
		}
		for rel := range st.Files {
			if !present[rel] {
				delete(st.Files, rel)
			}
		}
		events = append(events, connector.Retain{Keep: keep})
	}
	out, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(out), More: more}, nil
}

func sameTokens(a, b []string) bool {
	return fingerprint(a) == fingerprint(b) && len(a) == len(b)
}

// document reads and extracts one file.
func (c *Connector) document(root *os.Root, e entry) (connector.Document, error) {
	f, err := root.Open(e.rel)
	if err != nil {
		return connector.Document{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, parse.MaxFileBytes+1))
	if err != nil {
		return connector.Document{}, err
	}
	if len(data) > parse.MaxFileBytes {
		return connector.Document{}, parse.ErrTooLarge
	}
	text, err := parse.Extract(e.rel, data)
	if err != nil {
		return connector.Document{}, err
	}
	return c.describe(e, text), nil
}

func (c *Connector) describe(e entry, text string) connector.Document {
	d := connector.Document{
		ExternalID: e.rel,
		Title:      title(e.rel, text),
		Text:       text,
		UpdatedAt:  e.mod / 1e9,
		ACL:        e.acl,
	}
	if c.cfg.URLPrefix != "" {
		d.URL = strings.TrimRight(c.cfg.URLPrefix, "/") + "/" + e.rel
	}
	return d
}

// title is a Markdown file's first "# " heading, else the file name.
func title(rel, text string) string {
	name := path.Base(rel)
	switch parse.Ext(name) {
	case "md", "markdown", "mdx":
		for _, line := range strings.Split(text, "\n") {
			if t, ok := strings.CutPrefix(strings.TrimSpace(line), "# "); ok {
				if t = strings.TrimSpace(t); t != "" {
					return t
				}
			}
		}
	}
	return name
}

// Fetch reads one file live, with the same checks as a sync: inside the
// folder, not hidden, not reached through a symlinked folder, readable and
// readable by someone.
func (c *Connector) Fetch(ctx context.Context, externalID string) (connector.Document, error) {
	rel := externalID
	if rel == "" || path.Clean(rel) != rel || path.IsAbs(rel) || rel == "." || strings.HasPrefix(rel, "../") || rel == ".." || strings.Contains(rel, "\\") {
		return connector.Document{}, connector.ErrGone
	}
	if hidden(rel) || !parse.Supported(rel) {
		return connector.Document{}, connector.ErrGone
	}
	root, err := c.open()
	if err != nil {
		return connector.Document{}, err
	}
	defer root.Close()
	// The walk does not enter symlinked folders, so neither does Fetch.
	for dir := path.Dir(rel); dir != "."; dir = path.Dir(dir) {
		info, err := root.Lstat(dir)
		if err != nil || !info.IsDir() {
			return connector.Document{}, connector.ErrGone
		}
	}
	info, err := root.Stat(rel)
	if err != nil || !info.Mode().IsRegular() || info.Size() > parse.MaxFileBytes {
		// Missing, a symlink that leaves the folder, or not a file.
		return connector.Document{}, connector.ErrGone
	}
	as := &acls{root: root, def: c.defaultACL, cache: map[string][]string{}}
	tokens := as.of(path.Dir(rel))
	if len(tokens) == 0 {
		return connector.Document{}, connector.ErrGone
	}
	return c.document(root, entry{rel: rel, size: info.Size(), mod: info.ModTime().UnixNano(), acl: tokens})
}

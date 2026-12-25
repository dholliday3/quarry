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
//	  - acl: the ACL of files no .quarry-acl covers; default_acl is
//	    accepted as an older name. Required unless the server sets
//	    connectors.files.default_acl (Env.FilesDefaultACL): a folder is
//	    never shared with everyone by default.
//	  - url_prefix: optional; a document's URL is the prefix and its path.
//
// Permissions also come from .quarry-acl files: one token per line (# starts
// a comment), applying to the folder they sit in and everything below until
// a deeper .quarry-acl replaces them. A .quarry-acl with no tokens hides
// its folder: files nobody may read are not indexed.
//
// Hidden files and folders (a name starting with a dot) are skipped, as are
// files over parse.MaxFileBytes. A symlink to a file is read as its target,
// and followed only to a file inside the folder that is not hidden, that
// parse.Supported reads, and whose folder has the same ACL as the link's
// own: a link cannot publish a private or hidden file, nor put its own name
// in front of readers of another folder (the target is indexed in its own
// right). Reads go through os.Root, so nothing outside the folder is ever
// opened, and symlinked folders are not walked.
//
// The cursor records each file's size, modification time and ACL, so an
// unchanged file is not read again; a run ends with Retain, so deleted
// files are removed: every run is a prune. A walk that fails anywhere (a
// folder that cannot be read, a file that cannot be looked at) fails the
// run before any Retain, so a folder's files are never removed because it
// could not be listed. A large folder is read over several batches, from one
// walk kept between them; each batch works out the ACLs afresh, so a
// .quarry-acl changed during the run applies to the files sent after it.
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
	"sync"
	"time"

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

	// The walk of the run in progress, so its later batches do not walk
	// the whole folder again.
	mu    sync.Mutex
	run   *runWalk
	walks int // walks done, for tests
	// fsys is the folder as the walk reads it; tests replace it.
	fsys func(*os.Root) fs.FS
}

// runWalk is a walk kept for the next batch of the same run.
type runWalk struct {
	// cursor is the one the batch returned: the next batch continues from
	// this walk only when it is handed that cursor back.
	cursor  string
	base    string
	entries []entry
	// next is the first entry not yet sent or found unchanged.
	next int
}

// New is the files Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := env.DecodeConfig(config, &cfg); err != nil {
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
		tokens = env.FilesDefaultACL
	}
	if tokens == nil {
		return nil, errors.New(`files source config: acl is required: list who may read the files no .quarry-acl covers, such as ["public"] or ["group:files:staff"] (or set connectors.files.default_acl, QUARRY_FILES_DEFAULT_ACL, for every files source)`)
	}
	def := acl.Normalize(tokens)
	if len(def) == 0 {
		return nil, errors.New("files source config: acl is empty, so nobody could read the files")
	}
	for _, t := range def {
		// A source already stored keeps running, with nobody let in by it.
		if problem := acl.Problem(t); problem != "" && !env.StoredConfig {
			return nil, fmt.Errorf("files source config: acl entry %q lets nobody in: %s", t, problem)
		}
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

// open opens the folder, returning it and its real path.
func (c *Connector) open() (*os.Root, string, error) {
	real, err := c.resolve()
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(real)
	return root, real, err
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
	// Prune records the last run that ended in Retain, for the status page.
	Prune connector.PruneState `json:"prune"`
}

// entry is one indexable file found by a walk.
type entry struct {
	rel string
	// src is the file read: rel, or a symlink's target inside the folder.
	src string
	// info is src as the walk saw it; a file swapped since is not read.
	info fs.FileInfo
	size int64
	mod  int64
	acl  []string
}

// errChanged is a file replaced between the walk and the read.
var errChanged = errors.New("the file changed while it was read")

func fingerprint(tokens []string) string {
	s := append([]string(nil), tokens...)
	sort.Strings(s)
	sum := sha256.Sum256([]byte(strings.Join(s, "\n")))
	return hex.EncodeToString(sum[:8])
}

// Hidden reports whether a path inside the folder is hidden: some part of
// it starts with a dot. Hidden files and folders are not indexed.
func Hidden(rel string) bool {
	for _, part := range strings.Split(rel, "/") {
		if strings.HasPrefix(part, ".") && part != "." {
			return true
		}
	}
	return false
}

// ACLs finds the ACL that applies to a folder: the nearest .quarry-acl at
// or above it, else the default. An empty ACL means nobody may read the
// folder's files, so they are not indexed.
type ACLs struct {
	root  *os.Root
	def   []string
	cache map[string][]string
}

// NewACLs resolves ACLs inside root, with def where no .quarry-acl applies.
func NewACLs(root *os.Root, def []string) *ACLs {
	return &ACLs{root: root, def: def, cache: map[string][]string{}}
}

// Of returns the ACL of dir, a slash path inside the root ("." for the
// root itself).
func (a *ACLs) Of(dir string) []string {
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
		v = a.Of(path.Dir(dir))
	}
	a.cache[dir] = v
	return v
}

// File returns the ACL a file found at rel and read from src is indexed
// with: src is rel itself or, for a symlink, its target. It is empty when
// the file is not indexed: nobody may read src's folder, or rel is a link
// whose folder's ACL differs from its target's, since the link's name (its
// title) would otherwise reach readers of the other folder.
func (a *ACLs) File(rel, src string) []string {
	tokens := a.Of(path.Dir(src))
	if len(tokens) == 0 {
		return nil
	}
	if src != rel && !sameTokens(a.Of(path.Dir(rel)), tokens) {
		return nil
	}
	return tokens
}

// target returns the file a symlink inside the folder leads to, as a slash
// path inside the folder; base is the folder's real path. It fails for a
// link that is broken or leads outside the folder.
func target(base, rel string) (string, error) {
	real, err := filepath.EvalSymlinks(filepath.Join(base, filepath.FromSlash(rel)))
	if err != nil {
		return "", err
	}
	if !inside(base, real) {
		return "", fmt.Errorf("%s leads outside the folder", rel)
	}
	t, err := filepath.Rel(base, real)
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(t), nil
}

// Link resolves a symlink inside the folder to the file it is read as: a
// regular file inside the folder that is not hidden and that parse.Supported
// reads. Who may read it is ACLs.File's to say. root is the folder and base
// its real path. ok is false for a link the connector does not follow.
func Link(root *os.Root, base, rel string) (src string, info fs.FileInfo, ok bool) {
	t, err := target(base, rel)
	if err != nil || Hidden(t) || !parse.Supported(t) {
		return "", nil, false
	}
	// t was resolved outside root. A folder on its way swapped for a link
	// since would have t name another file, judged by the wrong folder's
	// ACL; so its folders must be folders, and the link must still lead to
	// t once t is looked at.
	if !realDirs(root, path.Dir(t)) {
		return "", nil, false
	}
	info, err = root.Lstat(t)
	if err != nil || !info.Mode().IsRegular() {
		return "", nil, false
	}
	if again, err := target(base, rel); err != nil || again != t {
		return "", nil, false
	}
	return t, info, true
}

// realDirs reports whether dir, a slash path inside root, and every folder
// above it are folders rather than links.
func realDirs(root *os.Root, dir string) bool {
	for ; dir != "."; dir = path.Dir(dir) {
		info, err := root.Lstat(dir)
		if err != nil || !info.IsDir() {
			return false
		}
	}
	return true
}

// walk lists the indexable files under the root, sorted by path, with the
// ACLs as resolves.
func (c *Connector) walk(root *os.Root, base string, as *ACLs) ([]entry, error) {
	c.walks++
	var out []entry
	fsys := root.FS()
	if c.fsys != nil {
		fsys = c.fsys(root)
	}
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// A folder that cannot be listed fails the walk: a Retain
			// after it would remove the folder's files.
			return err
		}
		if p == "." {
			return nil
		}
		if Hidden(p) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		src := p
		var info fs.FileInfo
		switch {
		case d.IsDir():
			return nil
		case d.Type()&fs.ModeSymlink != 0:
			// Read as its target, with the target's ACL.
			var ok bool
			if src, info, ok = Link(root, base, p); !ok {
				c.log.Debug("skipping a symlink that is broken, hidden, unsupported or leaves the folder", "file", p)
				return nil
			}
		case d.Type().IsRegular():
			if info, err = d.Info(); err != nil {
				return err
			}
		default:
			return nil
		}
		if !parse.Supported(p) || info.Size() > int64(parse.MaxFileBytes) {
			return nil
		}
		tokens := as.File(p, src)
		if len(tokens) == 0 {
			return nil // nobody may read it, or a link across ACLs
		}
		out = append(out, entry{rel: p, src: src, info: info, size: info.Size(), mod: info.ModTime().UnixNano(), acl: tokens})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].rel < out[j].rel })
	return out, err
}

// NextBatch walks the folder, sends the files that changed since the
// cursor, and ends the run with Retain once every changed file is sent.
// A run's later batches go on from its first batch's walk, with the ACLs
// read again.
func (c *Connector) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	run := c.run
	c.run = nil
	root, base, err := c.open()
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
	// Read afresh for each batch: a .quarry-acl added or changed since the
	// run's walk applies to every file sent after it.
	as := NewACLs(root, c.defaultACL)
	var entries []entry
	start := 0
	if run != nil && run.cursor == cursor && run.base == base {
		// The same run, handed back the cursor its last batch returned. A
		// file added since the walk waits for the next run, as it would had
		// the walk been a moment later.
		entries, start = run.entries, run.next
	} else if entries, err = c.walk(root, base, as); err != nil {
		return connector.Batch{}, fmt.Errorf("walk %s: %w", c.cfg.Path, err)
	}
	var events []connector.Event
	read, budget := 0, 0
	next := len(entries)
	for i := start; i < len(entries); i++ {
		e := entries[i]
		if err := ctx.Err(); err != nil {
			return connector.Batch{}, err
		}
		if e.acl = as.File(e.rel, e.src); len(e.acl) == 0 {
			// Closed since the walk; the Retain below removes it.
			continue
		}
		now := fileState{Size: e.size, MTime: e.mod, ACL: fingerprint(e.acl)}
		if old, ok := st.Files[e.rel]; ok && old == now {
			continue
		}
		if read >= maxBatchFiles || budget >= maxBatchBytes {
			next = i
			break
		}
		read++
		budget += int(e.size)
		doc, err := c.document(root, e)
		if errors.Is(err, errChanged) || errors.Is(err, fs.ErrNotExist) {
			// Replaced or removed since the walk: the next run sees it as
			// it is then.
			c.log.Debug("a file changed during the run; reading it next run", "file", e.rel)
			delete(st.Files, e.rel)
			continue
		}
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
	more := next < len(entries)
	if !more {
		keep := make([]string, 0, len(entries))
		present := make(map[string]bool, len(entries))
		for _, e := range entries {
			if len(as.File(e.rel, e.src)) == 0 {
				// Closed since the walk, perhaps after an earlier batch
				// of this run sent it: remove it now.
				continue
			}
			keep = append(keep, e.rel)
			present[e.rel] = true
		}
		for rel := range st.Files {
			if !present[rel] {
				delete(st.Files, rel)
			}
		}
		events = append(events, connector.Retain{Keep: keep})
		st.Prune.Finish(time.Now(), nil)
	}
	out, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	if more {
		c.run = &runWalk{cursor: string(out), base: base, entries: entries, next: next}
	}
	return connector.Batch{Events: events, Cursor: string(out), More: more}, nil
}

func sameTokens(a, b []string) bool {
	return fingerprint(a) == fingerprint(b) && len(a) == len(b)
}

// document reads and extracts one file. A file that is no longer the one
// the walk saw is errChanged: its ACL was worked out for the other.
func (c *Connector) document(root *os.Root, e entry) (connector.Document, error) {
	f, err := root.Open(e.src)
	if err != nil {
		return connector.Document{}, err
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !os.SameFile(info, e.info) {
		return connector.Document{}, errChanged
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(parse.MaxFileBytes)+1))
	if err != nil {
		return connector.Document{}, err
	}
	if len(data) > parse.MaxFileBytes {
		return connector.Document{}, parse.ErrTooLarge
	}
	// By the name of the file read: a link's own name may not say what
	// its target holds.
	text, err := parse.Extract(e.src, data)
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
	if Hidden(rel) || !parse.Supported(rel) {
		return connector.Document{}, connector.ErrGone
	}
	root, base, err := c.open()
	if err != nil {
		return connector.Document{}, err
	}
	defer root.Close()
	// The walk does not enter symlinked folders, so neither does Fetch.
	if !realDirs(root, path.Dir(rel)) {
		return connector.Document{}, connector.ErrGone
	}
	src := rel
	info, err := root.Lstat(rel)
	if err == nil && info.Mode()&fs.ModeSymlink != 0 {
		// As in a sync: read as its target, with the target's ACL, and only
		// when the link's folder has the same.
		var ok bool
		if src, info, ok = Link(root, base, rel); !ok {
			return connector.Document{}, connector.ErrGone
		}
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > int64(parse.MaxFileBytes) {
		// Missing or not a file.
		return connector.Document{}, connector.ErrGone
	}
	tokens := NewACLs(root, c.defaultACL).File(rel, src)
	if len(tokens) == 0 {
		return connector.Document{}, connector.ErrGone
	}
	doc, err := c.document(root, entry{rel: rel, src: src, info: info, size: info.Size(), mod: info.ModTime().UnixNano(), acl: tokens})
	if errors.Is(err, errChanged) {
		return connector.Document{}, fmt.Errorf("%s: %w; try again", rel, err)
	}
	return doc, err
}

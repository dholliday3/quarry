package google

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/parse"
)

// A fake Google Drive and Directory API serving a world, for tests.

const saEmail = "quarry-test@example.iam.gserviceaccount.com"

var (
	keyOnce sync.Once
	testKey *rsa.PrivateKey
)

// key is a throwaway RSA key made for this test run.
func key(t *testing.T) *rsa.PrivateKey {
	keyOnce.Do(func() {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		testKey = k
	})
	return testKey
}

func serviceAccount(t *testing.T, tokenURI string) map[string]any {
	der, err := x509.MarshalPKCS8PrivateKey(key(t))
	if err != nil {
		t.Fatal(err)
	}
	return map[string]any{
		"type":           "service_account",
		"client_email":   saEmail,
		"private_key_id": "test-key",
		"private_key":    string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"token_uri":      tokenURI,
	}
}

type gFile struct {
	ID, Name, Mime string
	Owner          string // email; none for a shared drive item
	// Drive is the shared drive holding the file, if any: its members can
	// open it, and it has no owner.
	Drive string
	Perms []map[string]any
	// Unlisted perms are left out of files.list, as for shared drive items.
	Unlisted  bool
	VisibleTo []string
	Content   []byte
	Trashed   bool
}

type gChange struct {
	Seq uint64
	// FileID is the changed file; "drive:<id>" is a change to a shared
	// drive itself, which has no file id.
	FileID  string
	Subject string // "" for everyone
}

type gMember struct{ Email, Type, Status string }

// gDrive is a shared drive: its members can open its files, and its
// permissions are what its files inherit.
type gDrive struct {
	ID       string
	Members  []string
	Managers []string
	Perms    []map[string]any
}

// permID is a permission's id: as in Drive, it names who is granted, so
// a shared drive's permission and the files inheriting it share it.
func permID(p map[string]any) string {
	switch p["type"] {
	case "domain":
		return "pid-domain-" + strings.ToLower(p["domain"].(string))
	case "anyone":
		return "anyoneWithLink"
	}
	email, _ := p["emailAddress"].(string)
	return "pid-" + strings.ToLower(email)
}

func withIDs(perms []map[string]any) []map[string]any {
	out := make([]map[string]any, len(perms))
	for i, p := range perms {
		q := map[string]any{"id": permID(p)}
		for k, v := range p {
			q[k] = v
		}
		out[i] = q
	}
	return out
}

type gWorld struct {
	Files   []*gFile
	Changes []gChange
	Seq     uint64
	Groups  []string // group emails, in order
	Members map[string][]gMember
	Users   []map[string]any // directory users
	Admin   string
	Drives  []*gDrive
	// OwnerOnlyPerms: only a file's owner sees its permissions, in a listing
	// or from the permissions endpoint (others get 403).
	OwnerOnlyPerms bool
}

func (w *gWorld) file(id string) *gFile {
	for _, f := range w.Files {
		if f.ID == id {
			return f
		}
	}
	return nil
}

func (w *gWorld) drive(id string) *gDrive {
	for _, d := range w.Drives {
		if d.ID == id {
			return d
		}
	}
	return nil
}

func (d *gDrive) member(who string) bool { return d != nil && slices.Contains(d.Members, who) }

// shared says whether a file was shared with who, or is theirs: what a
// listing of their own files (corpora=user) holds.
func (f *gFile) shared(who string) bool {
	return who == f.Owner || slices.Contains(f.VisibleTo, who)
}

// visible says whether who can open a file, as theirs, shared with them,
// or in a shared drive they are a member of.
func (w *gWorld) visible(f *gFile, who string) bool {
	return f.shared(who) || (f.Drive != "" && w.drive(f.Drive).member(who))
}

type fakeGoogle struct {
	mu          sync.Mutex
	world       func() *gWorld
	srv         *httptest.Server
	tokens      atomic.Int64
	staticToken string // access-token mode: this token acts as staticUser
	staticUser  string
	// calls counts API requests by path; guarded by mu.
	calls map[string]int
	// failFiles, when set, answers a files.list as who with the status it
	// returns, if not 0.
	failFiles func(who string, r *http.Request) int
	// failDirectory, when set, answers a Directory API request with the
	// status it returns, if not 0.
	failDirectory func(r *http.Request) int
	// failDrives, when set, answers a drives.list as who with the status
	// it returns, if not 0.
	failDrives func(who string) int
	// incomplete, when set and true, answers a files.list with
	// incompleteSearch, leaving out shared drive items as Drive does.
	incomplete func(who string, r *http.Request) bool
	// refuse, when set, answers an API request as who with a 403 giving
	// the reason it returns, if not "".
	refuse func(who string, r *http.Request) string
	// suspended, when set and true, mints no token for a user.
	suspended func(who string) bool
}

// pruneListing says whether a files.list is a prune's: it asks for no
// content links.
func pruneListing(r *http.Request) bool {
	return !strings.Contains(r.URL.Query().Get("fields"), "webViewLink")
}

func newFakeGoogle(t *testing.T, w func() *gWorld) *fakeGoogle {
	f := &fakeGoogle{world: w, calls: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

// config is a source config against the fake.
func (f *fakeGoogle) config(t *testing.T, extra map[string]any) json.RawMessage {
	cfg := map[string]any{"service_account": serviceAccount(t, f.srv.URL+"/token"), "api_base": f.srv.URL}
	for k, v := range extra {
		cfg[k] = v
	}
	raw, _ := json.Marshal(cfg)
	return raw
}

func (f *fakeGoogle) env() connector.Env {
	return connector.Env{HTTP: f.srv.Client(), AllowCustomEndpoints: true}
}

func (f *fakeGoogle) drive(t *testing.T, extra map[string]any) *Drive {
	t.Helper()
	c, err := NewDrive(f.config(t, extra), f.env())
	if err != nil {
		t.Fatal(err)
	}
	c.(*Drive).auth.sleep = noSleep
	return c.(*Drive)
}

func noSleep(context.Context, time.Duration) error { return nil }

func (f *fakeGoogle) groups(t *testing.T, extra map[string]any) *Groups {
	t.Helper()
	c, err := NewGroups(f.config(t, extra), f.env())
	if err != nil {
		t.Fatal(err)
	}
	c.(*Groups).auth.sleep = noSleep
	return c.(*Groups)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func apiError(w http.ResponseWriter, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": http.StatusText(code)}})
}

// verifyJWT checks the assertion's signature with the test key and
// returns its claims.
func verifyJWT(assertion string) (map[string]any, error) {
	parts := strings.Split(assertion, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("not a JWT")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(&testKey.PublicKey, crypto.SHA256, sum[:], sig); err != nil {
		return nil, err
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, err
	}
	var claims map[string]any
	return claims, json.Unmarshal(payload, &claims)
}

func (f *fakeGoogle) meta(w *gWorld, file *gFile, who string, listing bool) map[string]any {
	ids := []string{}
	for _, p := range withIDs(file.Perms) {
		ids = append(ids, p["id"].(string))
	}
	if file.Drive == "" {
		// Those it is shared with hold a permission, as its owner does.
		for _, u := range append([]string{file.Owner}, file.VisibleTo...) {
			if id := "pid-" + u; !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	v := map[string]any{
		"id": file.ID, "name": file.Name, "mimeType": file.Mime, "modifiedTime": "2026-12-01T10:00:00Z",
		"webViewLink": "https://drive.example/" + file.ID, "trashed": file.Trashed,
		"size": strconv.Itoa(len(file.Content)), "permissionIds": ids,
	}
	if file.Drive != "" {
		v["driveId"] = file.Drive
	} else {
		v["owners"] = []map[string]any{{"emailAddress": file.Owner, "displayName": strings.ToUpper(file.Owner[:1]) + file.Owner[1:strings.IndexByte(file.Owner, '@')]}}
	}
	show := true
	if w.OwnerOnlyPerms {
		show = who == file.Owner
	} else if listing && (file.Unlisted || file.Drive != "") {
		show = false
	}
	if show {
		v["permissions"] = withIDs(file.Perms)
	}
	return v
}

// page serves items n at a time; tokens are offsets.
func page[T any](items []T, token string, n int) ([]T, string) {
	start, _ := strconv.Atoi(token)
	start = min(start, len(items))
	end := min(start+n, len(items))
	if end < len(items) {
		return items[start:end], strconv.Itoa(end)
	}
	return items[start:end], ""
}

func (f *fakeGoogle) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/token" {
		_ = r.ParseForm()
		if r.FormValue("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" {
			apiError(w, http.StatusBadRequest)
			return
		}
		claims, err := verifyJWT(r.FormValue("assertion"))
		if err != nil || claims["iss"] != saEmail || claims["aud"] != f.srv.URL+"/token" {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		sub, _ := claims["sub"].(string)
		if strings.HasSuffix(sub, "@other.com") || (f.suspended != nil && f.suspended(sub)) {
			// Outside the domain the service account may act for, or not an
			// active user.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized_client"}`))
			return
		}
		f.tokens.Add(1)
		writeJSON(w, map[string]any{"access_token": "tok-" + sub, "token_type": "Bearer", "expires_in": 3600})
		return
	}
	bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	who := strings.TrimPrefix(bearer, "tok-")
	if f.staticToken != "" && bearer == f.staticToken {
		who = f.staticUser
	} else if !strings.HasPrefix(bearer, "tok-") {
		apiError(w, http.StatusUnauthorized)
		return
	}
	if f.refuse != nil {
		if reason := f.refuse(who, r); reason != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": 403, "message": reason,
				"errors": []map[string]any{{"domain": "usageLimits", "reason": reason, "message": reason}}}})
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	wd := f.world()
	f.calls[strings.TrimPrefix(r.URL.Path, "/")]++
	q := r.URL.Query()
	p := strings.TrimPrefix(r.URL.Path, "/")
	switch {
	case p == "drive/v3/about":
		writeJSON(w, map[string]any{"user": map[string]any{"emailAddress": who, "permissionId": "pid-" + who}})
	case p == "drive/v3/drives" && f.failDrives != nil && f.failDrives(who) != 0:
		apiError(w, f.failDrives(who))
	case p == "drive/v3/drives":
		var out []map[string]any
		for _, d := range wd.Drives {
			if d.member(who) {
				out = append(out, map[string]any{"id": d.ID, "capabilities": map[string]any{"canManageMembers": slices.Contains(d.Managers, who)}})
			}
		}
		items, next := page(out, q.Get("pageToken"), 2)
		writeJSON(w, map[string]any{"drives": items, "nextPageToken": next})
	case p == "drive/v3/changes/startPageToken":
		writeJSON(w, map[string]any{"startPageToken": strconv.FormatUint(wd.Seq, 10)})
	case p == "drive/v3/changes":
		from, off, _ := strings.Cut(q.Get("pageToken"), ":")
		seq, err := strconv.ParseUint(from, 10, 64)
		if err != nil {
			apiError(w, http.StatusBadRequest)
			return
		}
		var out []map[string]any
		for _, c := range wd.Changes {
			if c.Seq < seq || (c.Subject != "" && c.Subject != who) {
				continue
			}
			if id, ok := strings.CutPrefix(c.FileID, "drive:"); ok {
				out = append(out, map[string]any{"changeType": "drive", "driveId": id, "removed": true})
				continue
			}
			file := wd.file(c.FileID)
			if file != nil && wd.visible(file, who) {
				out = append(out, map[string]any{"changeType": "file", "fileId": c.FileID, "removed": false, "file": f.meta(wd, file, who, true)})
			} else {
				out = append(out, map[string]any{"changeType": "file", "fileId": c.FileID, "removed": true})
			}
		}
		items, next := page(out, off, 2)
		resp := map[string]any{"changes": items}
		if next != "" {
			resp["nextPageToken"] = from + ":" + next
		} else {
			resp["newStartPageToken"] = strconv.FormatUint(wd.Seq, 10)
		}
		writeJSON(w, resp)
	case p == "drive/v3/files":
		if f.failFiles != nil {
			if code := f.failFiles(who, r); code != 0 {
				apiError(w, code)
				return
			}
		}
		if pruneListing(r) {
			f.calls["prune "+who]++
		}
		incomplete := f.incomplete != nil && f.incomplete(who, r)
		corpora, driveID := q.Get("corpora"), q.Get("driveId")
		if q.Get("pageToken") == "" {
			// Listings begun, by corpus and user.
			f.calls["files.list "+corpora+" "+driveID+" "+who]++
		}
		if corpora == "drive" && !wd.drive(driveID).member(who) {
			apiError(w, http.StatusNotFound)
			return
		}
		var out []map[string]any
		for _, file := range wd.Files {
			var in bool
			switch corpora {
			case "", "user":
				in = file.shared(who)
			case "drive":
				in = file.Drive == driveID && wd.visible(file, who)
			case "allDrives":
				in = wd.visible(file, who) && !(incomplete && file.Drive != "")
			}
			if in && !file.Trashed {
				out = append(out, f.meta(wd, file, who, true))
			}
		}
		items, next := page(out, q.Get("pageToken"), 2)
		resp := map[string]any{"files": items, "nextPageToken": next}
		if incomplete {
			resp["incompleteSearch"] = true
		}
		writeJSON(w, resp)
	case strings.HasPrefix(p, "drive/v3/files/"):
		rest := strings.TrimPrefix(p, "drive/v3/files/")
		id, sub, _ := strings.Cut(rest, "/")
		if d := wd.drive(id); d != nil && sub == "permissions" {
			if !d.member(who) {
				apiError(w, http.StatusNotFound)
				return
			}
			items, next := page(withIDs(d.Perms), q.Get("pageToken"), 2)
			writeJSON(w, map[string]any{"permissions": items, "nextPageToken": next})
			return
		}
		file := wd.file(id)
		if file == nil || !wd.visible(file, who) {
			apiError(w, http.StatusNotFound)
			return
		}
		switch sub {
		case "":
			if q.Get("alt") == "media" {
				_, _ = w.Write(file.Content)
				return
			}
			writeJSON(w, f.meta(wd, file, who, false))
		case "export":
			if q.Get("mimeType") == "" {
				apiError(w, http.StatusBadRequest)
				return
			}
			if q.Get("mimeType") == "text/csv" {
				// Drive's CSV export holds the first tab only.
				text, _ := parse.Extract("x.xlsx", file.Content)
				first, _, _ := strings.Cut(text, "\n")
				_, _ = w.Write([]byte(first))
				return
			}
			_, _ = w.Write(file.Content)
		case "permissions":
			if wd.OwnerOnlyPerms && who != file.Owner {
				apiError(w, http.StatusForbidden)
				return
			}
			items, next := page(withIDs(file.Perms), q.Get("pageToken"), 1)
			writeJSON(w, map[string]any{"permissions": items, "nextPageToken": next})
		default:
			apiError(w, http.StatusNotFound)
		}
	case strings.HasPrefix(p, "admin/directory/v1/") && f.failDirectory != nil && f.failDirectory(r) != 0:
		apiError(w, f.failDirectory(r))
	case p == "admin/directory/v1/users":
		if who != wd.Admin {
			apiError(w, http.StatusForbidden)
			return
		}
		items, next := page(wd.Users, q.Get("pageToken"), 2)
		writeJSON(w, map[string]any{"users": items, "nextPageToken": next})
	case p == "admin/directory/v1/groups":
		if who != wd.Admin {
			apiError(w, http.StatusForbidden)
			return
		}
		var out []map[string]any
		for _, g := range wd.Groups {
			out = append(out, map[string]any{"email": g})
		}
		items, next := page(out, q.Get("pageToken"), 2)
		writeJSON(w, map[string]any{"groups": items, "nextPageToken": next})
	case strings.HasPrefix(p, "admin/directory/v1/groups/") && strings.HasSuffix(p, "/members"):
		if who != wd.Admin {
			apiError(w, http.StatusForbidden)
			return
		}
		group := strings.TrimSuffix(strings.TrimPrefix(p, "admin/directory/v1/groups/"), "/members")
		var out []map[string]any
		for _, m := range wd.Members[group] {
			v := map[string]any{"email": m.Email, "type": m.Type}
			if m.Status != "" {
				v["status"] = m.Status
			}
			out = append(out, v)
		}
		items, next := page(out, q.Get("pageToken"), 2)
		writeJSON(w, map[string]any{"members": items, "nextPageToken": next})
	default:
		apiError(w, http.StatusNotFound)
	}
}

func docx(paragraphs ...string) []byte {
	var body strings.Builder
	for _, p := range paragraphs {
		fmt.Fprintf(&body, `<w:p><w:r><w:t xml:space="preserve">%s</w:t></w:r></w:p>`, p)
	}
	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	fw, _ := z.Create("word/document.xml")
	fmt.Fprintf(fw, `<?xml version="1.0"?><w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>%s</w:body></w:document>`, body.String())
	_ = z.Close()
	return buf.Bytes()
}

// xlsx builds a workbook with one tab per cell text.
func xlsx(tabs ...string) []byte {
	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	for i, text := range tabs {
		fw, _ := z.Create(fmt.Sprintf("xl/worksheets/sheet%d.xml", i+1))
		fmt.Fprintf(fw, `<worksheet><sheetData><row><c t="inlineStr"><is><t>%s</t></is></c></row></sheetData></worksheet>`, text)
	}
	_ = z.Close()
	return buf.Bytes()
}

// pdf builds a one-page PDF holding text.
func pdf(text string) []byte {
	content := fmt.Sprintf("BT /F1 12 Tf 72 700 Td (%s) Tj ET", text)
	objects := []string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
		"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
		"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
		fmt.Sprintf("<< /Length %d >>\nstream\n%s\nendstream", len(content), content),
	}
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, len(objects))
	for i, o := range objects {
		offsets[i] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, o)
	}
	xref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(objects)+1)
	for _, off := range offsets {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(objects)+1, xref)
	return b.Bytes()
}

// count returns how many requests a path has had.
func (f *fakeGoogle) count(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[path]
}

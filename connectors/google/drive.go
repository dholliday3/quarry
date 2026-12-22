package google

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	admin "google.golang.org/api/admin/directory/v1"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/parse"
)

// DriveKind is the source kind of Drive.
const DriveKind = "google_drive"

// Drive crawls each listed user's files (or every user in the domain with
// all_users), exporting Docs, Sheets (every tab) and Slides and parsing PDFs
// and Office files up to parse.MaxFileBytes; other files are indexed by
// title. Each file's ACL comes from its Drive permissions: user:<email>,
// group:google:<group email>, domain:<domain>, and public for "anyone with
// the link". Only people who may share a file can read its permissions, so
// they are read as the crawling user and, failing that, as the file's
// owner. When nobody can read them (an owner outside the domain), the
// file is open to the crawled users its permission ids name, else to its
// owner: the same whichever user reads it (unreadableACL).
//
// Config, besides the shared keys:
//
//	{"users": ["ana@acme.com"], "all_users": false, "admin": "admin@acme.com",
//	 "prune_hours": 24}
//
// admin is the account the user list is read as, needed for all_users.
//
// A user's first crawl reads every file they can open, a page per batch:
// their own files and those shared with them, then each shared drive they
// are a member of, each listed with its own corpus (never allDrives, which
// may answer with part of the files and incompleteSearch; a listing that
// says it is incomplete fails). After it, their Changes feed drives
// incremental sync. A file is deleted when it is trashed, or when no
// crawled user can open it any more.
//
// The Changes feed does not report everything: files a user lost with a
// shared drive are not listed one by one, and files only a user no longer
// crawled could see are never mentioned again. So every prune_hours (24 by
// default; 0 means every run), after a run's crawls and changes, a prune
// lists every file again, ids and permissions only, a page per batch: each
// crawled user's own files, then each shared drive once, as a member who
// manages it if one is crawled. Each file's ACL is refreshed (SetACL, no
// content is read); a shared drive item that only inherits its drive's
// permissions takes them from the drive's, read once. Once every listing
// has ended, files none listed are removed (Retain). A listing that fails
// anywhere removes nothing; the prune is tried again within the hour.
//
// A user Drive can't be read as (suspended, deleted, or refused the API) is
// passed over, by a run and by a prune, so the others' changes and
// permissions stay current. Such a prune removes nothing, names the user as
// its error, and is due again after prune_hours. A run with nobody left to
// read as fails.
//
// A prune runs to its end within one run: the union of what it listed is
// held in memory, as a connector lives for one run and only the cursor
// outlives it, and the cursor is saved after every batch (a 100,000-file
// union would be megabytes of JSON written each time). So while it runs,
// the source's Changes wait for the next run; docs/settings.md says what a
// prune costs.
type Drive struct {
	auth  *auth
	cfg   driveConfig
	users []string
	now   func() time.Time
	// prune is how often every user's files are listed again.
	prune time.Duration
	// pruning is the prune in progress: what it has listed, kept in memory
	// between the batches of one run, never in the cursor.
	pruning *pruneRun
	// failed ends the run after the batch that saved the cursor: every user
	// was blocked, and the next run starts from the user list.
	failed error

	mu       sync.Mutex
	services map[string]*drive.Service

	// The crawled users and their permission ids (email to id), for the
	// ACL of a file whose permissions nobody can read.
	pidMu   sync.Mutex
	crawled []string
	permIDs map[string]string

	// The users last crawled, kept for Fetch so a live read does not list
	// the domain's users each time.
	subjectsMu sync.Mutex
	known      []string
	knownAt    time.Time
}

// subjectsTTL is how long Fetch trusts the user list it read last.
const subjectsTTL = 10 * time.Minute

type driveConfig struct {
	authConfig
	Users      []string `json:"users"`
	AllUsers   bool     `json:"all_users"`
	Admin      string   `json:"admin"`
	PruneHours *int     `json:"prune_hours"`
}

// DefaultDrivePruneHours is how often a Drive source prunes when neither it
// nor the server says (connectors.google_drive.prune_hours).
const DefaultDrivePruneHours = 24

// pruneFields is what a prune lists of each file: enough to know it is
// there and who may read it, nothing to read its content by.
const pruneFields = "incompleteSearch,nextPageToken,files(id,mimeType,trashed,driveId,permissionIds,owners(emailAddress)," + permFields + ")"

// permFields is what is read of a permission; the id matches a shared
// drive's permission to the files that inherit it.
const permFields = "permissions(id,type,emailAddress,domain,allowFileDiscovery)"

// pruneRun is what a prune has listed so far.
type pruneRun struct {
	id      string
	listing *connector.Listing
	// fromPerms are the files whose ACL came from their permissions; acled
	// those whose ACL was sent, from permissions or not.
	fromPerms map[string]bool
	acled     map[string]bool
	// blocked names the users whose files could not be listed.
	blocked []string
	// drives are the shared drives the users are members of, each with the
	// user to list it as; drivePerms each drive's permissions by id (nil
	// when they cannot be read).
	drives     map[string]driveLister
	drivePerms map[string]map[string]*drive.Permission
}

// driveLister is who a shared drive is listed as: a manager if a crawled
// user is one, as managers see every folder of the drive.
type driveLister struct {
	user    string
	manager bool
}

// pruneScope is one listing of a prune: a user's own files (My Drive and
// files shared with them), or, with Drive, a shared drive listed as User.
// Listing each scope with its own corpus, never allDrives, means Drive
// never answers with an incomplete search.
type pruneScope struct {
	User  string `json:"user"`
	Drive string `json:"drive,omitempty"`
}

func (s pruneScope) String() string {
	if s.Drive == "" {
		return s.User + "'s files"
	}
	return "shared drive " + s.Drive + " as " + s.User
}

const fileFields = "id,name,mimeType,modifiedTime,webViewLink,size,trashed,driveId,permissionIds,owners(emailAddress,displayName)," + permFields

// errIncomplete is a listing Drive says may have left files out.
var errIncomplete = errors.New("Drive reported an incomplete search, which may leave files out")

// scopeList is a files.list over one scope: a user's own files (driveID
// empty) or one shared drive.
func scopeList(srv *drive.Service, driveID string) *drive.FilesListCall {
	call := srv.Files.List().Q("trashed = false").SupportsAllDrives(true).IncludeItemsFromAllDrives(true)
	if driveID == "" {
		return call.Corpora("user")
	}
	return call.Corpora("drive").DriveId(driveID)
}

// memberDrives lists the shared drives a user is a member of.
func (d *Drive) memberDrives(ctx context.Context, subject string, srv *drive.Service) ([]*drive.Drive, error) {
	var out []*drive.Drive
	err := srv.Drives.List().PageSize(100).Fields("nextPageToken,drives(id,capabilities(canManageMembers))").
		Pages(ctx, func(p *drive.DriveList) error {
			out = append(out, p.Drives...)
			return nil
		})
	if err != nil {
		return nil, callAs(subject, "drives.list", err)
	}
	return out, nil
}

// NewDrive is the google_drive Factory.
func NewDrive(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg driveConfig
	if err := env.DecodeConfig(config, &cfg); err != nil {
		return nil, fmt.Errorf("google_drive source config: %w", err)
	}
	a, err := newAuth(cfg.authConfig, env, DriveScope)
	if err != nil {
		return nil, fmt.Errorf("google_drive source config: %w", err)
	}
	if cfg.AllUsers && strings.TrimSpace(cfg.Admin) == "" {
		return nil, errors.New("google_drive source config: all_users needs admin, the account to list users as")
	}
	if cfg.AllUsers && !a.impersonates() {
		return nil, errors.New("google_drive source config: all_users needs a service_account")
	}
	d := &Drive{auth: a, cfg: cfg, now: time.Now, services: map[string]*drive.Service{}, permIDs: map[string]string{}}
	if d.prune, err = env.PruneEvery(DriveKind, cfg.PruneHours, nil, DefaultDrivePruneHours); err != nil {
		return nil, fmt.Errorf("google_drive source config: %w", err)
	}
	for _, u := range cfg.Users {
		if u = acl.NormalizeEmail(u); u != "" {
			d.users = append(d.users, u)
		}
	}
	if a.impersonates() && len(d.users) == 0 && !cfg.AllUsers {
		return nil, errors.New("google_drive source config: list the users to crawl, or set all_users")
	}
	return d, nil
}

func (d *Drive) service(ctx context.Context, subject string) (*drive.Service, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if s, ok := d.services[subject]; ok {
		return s, nil
	}
	s, err := drive.NewService(ctx, d.auth.options("/drive/v3/", d.auth.client(subject, DriveScope))...)
	if err != nil {
		return nil, err
	}
	d.services[subject] = s
	return s, nil
}

// subjects lists who to crawl as, read now, and keeps the list for Fetch.
func (d *Drive) subjects(ctx context.Context) ([]string, error) {
	users, err := d.listSubjects(ctx)
	if err != nil {
		return nil, err
	}
	d.subjectsMu.Lock()
	d.known, d.knownAt = users, d.now()
	d.subjectsMu.Unlock()
	return users, nil
}

// knownSubjects is the list of who to crawl as, read within subjectsTTL.
// One read serves concurrent callers.
func (d *Drive) knownSubjects(ctx context.Context) ([]string, error) {
	d.subjectsMu.Lock()
	defer d.subjectsMu.Unlock()
	if d.known != nil && d.now().Sub(d.knownAt) < subjectsTTL {
		return d.known, nil
	}
	users, err := d.listSubjects(ctx)
	if err != nil {
		return nil, err
	}
	d.known, d.knownAt = users, d.now()
	return users, nil
}

// listSubjects reads who to crawl as. With an access token, its own user.
func (d *Drive) listSubjects(ctx context.Context) ([]string, error) {
	if !d.auth.impersonates() {
		srv, err := d.service(ctx, "")
		if err != nil {
			return nil, err
		}
		about, err := srv.About.Get().Fields("user(emailAddress)").Context(ctx).Do()
		if err != nil {
			return nil, fmt.Errorf("drive about: %w", err)
		}
		if about.User == nil || about.User.EmailAddress == "" {
			return nil, errors.New("drive about: the access token's user has no email address")
		}
		return []string{acl.NormalizeEmail(about.User.EmailAddress)}, nil
	}
	users := append([]string(nil), d.users...)
	if d.cfg.AllUsers {
		adminEmail := acl.NormalizeEmail(d.cfg.Admin)
		srv, err := admin.NewService(ctx, d.auth.options("/", d.auth.client(adminEmail, UsersScope))...)
		if err != nil {
			return nil, err
		}
		err = srv.Users.List().Customer("my_customer").MaxResults(500).Fields("nextPageToken,users(primaryEmail,suspended)").
			Pages(ctx, func(p *admin.Users) error {
				for _, u := range p.Users {
					if !u.Suspended && u.PrimaryEmail != "" {
						users = append(users, acl.NormalizeEmail(u.PrimaryEmail))
					}
				}
				return nil
			})
		if err != nil {
			return nil, fmt.Errorf("directory users.list: %w", err)
		}
	}
	sort.Strings(users)
	out := users[:0]
	for i, u := range users {
		if i == 0 || u != users[i-1] {
			out = append(out, u)
		}
	}
	return out, nil
}

// unreadable reports API errors that mean the caller may not read the item.
// A limit given up on is not one: the item may well be there.
func unreadable(err error) bool {
	var ge *googleapi.Error
	return errors.As(err, &ge) && (ge.Code == http.StatusForbidden || ge.Code == http.StatusNotFound) && !limitedError(err)
}

// noToken reports that a token could not be minted for a subject, such as
// an owner outside the domain the service account covers. A token endpoint
// that is failing or limiting is not one.
func noToken(err error) bool {
	var re *oauth2.RetrieveError
	if !errors.As(err, &re) {
		return false
	}
	status, _ := answered(nil, err)
	return status < 500 && status != http.StatusTooManyRequests
}

// blockedUser is an error that no retry clears for one crawled user: no
// token can be minted for them (suspended, deleted), or Google refuses them
// Drive's API. The run goes on without them.
type blockedUser struct{ error }

func (b blockedUser) Unwrap() error { return b.error }

// callAs is the error of a call that reads as the crawled user subject what
// is theirs to read (their files, changes or shared drives).
func callAs(subject, call string, err error) error {
	wrapped := fmt.Errorf("drive %s as %s: %w", call, subject, err)
	var ge *googleapi.Error
	if noToken(err) || (errors.As(err, &ge) && ge.Code == http.StatusForbidden && !limitedError(err)) {
		return blockedUser{wrapped}
	}
	return wrapped
}

func blocked(err error) bool { return errors.As(err, new(blockedUser)) }

func (d *Drive) listPermissions(ctx context.Context, srv *drive.Service, id string) ([]*drive.Permission, error) {
	var out []*drive.Permission
	err := srv.Permissions.List(id).SupportsAllDrives(true).PageSize(100).
		Fields("nextPageToken,"+permFields).
		Pages(ctx, func(p *drive.PermissionList) error {
			out = append(out, p.Permissions...)
			return nil
		})
	return out, err
}

// permissions returns a file's permissions: from the listing, else the
// permissions endpoint as the crawling user, else (with a service account)
// as the file's owner, who can always read them.
func (d *Drive) permissions(ctx context.Context, subject string, srv *drive.Service, f *drive.File) ([]*drive.Permission, error) {
	if len(f.Permissions) > 0 {
		return f.Permissions, nil
	}
	perms, err := d.listPermissions(ctx, srv, f.Id)
	switch {
	case err == nil && len(perms) > 0:
		return perms, nil
	case err != nil && !unreadable(err):
		return nil, fmt.Errorf("drive permissions.list %s: %w", f.Id, err)
	}
	if !d.auth.impersonates() || len(f.Owners) == 0 {
		return nil, nil
	}
	owner := acl.NormalizeEmail(f.Owners[0].EmailAddress)
	if owner == "" || owner == subject {
		return nil, nil
	}
	osrv, err := d.service(ctx, owner)
	if err != nil {
		return nil, err
	}
	perms, err = d.listPermissions(ctx, osrv, f.Id)
	switch {
	case err == nil:
		return perms, nil
	case unreadable(err) || noToken(err):
		return nil, nil
	}
	return nil, fmt.Errorf("drive permissions.list %s as its owner: %w", f.Id, err)
}

// aclFor maps Drive permissions to tokens. With none, the crawling user is
// the one person known to have access.
func aclFor(subject string, perms []*drive.Permission) []string {
	var out []string
	for _, p := range perms {
		switch p.Type {
		case "user":
			if p.EmailAddress != "" {
				out = append(out, acl.User(p.EmailAddress))
			}
		case "group":
			if p.EmailAddress != "" {
				out = append(out, acl.Group("google", acl.NormalizeEmail(p.EmailAddress)))
			}
		// A link-only share ("anyone with the link") lets people open a file
		// they were sent, not find it; only discoverable shares widen who
		// can search for it.
		case "domain":
			if p.Domain != "" && p.AllowFileDiscovery {
				out = append(out, acl.Domain(p.Domain))
			}
		case "anyone":
			if p.AllowFileDiscovery {
				out = append(out, acl.Public)
			}
		}
	}
	if len(out) == 0 && subject != "" {
		out = append(out, acl.User(subject))
	}
	return acl.Normalize(out)
}

// fileACL is a file's ACL: from its permissions when they could be read,
// else unreadableACL.
func (d *Drive) fileACL(ctx context.Context, subject string, f *drive.File, perms []*drive.Permission) ([]string, error) {
	if len(perms) > 0 {
		return aclFor(subject, perms), nil
	}
	return d.unreadableACL(ctx, subject, f)
}

// unreadableACL is the ACL of a file whose permissions neither the user
// reading it nor its owner can read (an owner outside the domain, say). It
// depends on the file alone, never on which crawled user read it, so a
// prune and the Changes feed agree: the crawled users the file lists among
// its permission ids, else its owner. With an access token, one user is
// crawled, and it is theirs.
func (d *Drive) unreadableACL(ctx context.Context, subject string, f *drive.File) ([]string, error) {
	if !d.auth.impersonates() {
		return aclFor(subject, nil), nil
	}
	byID, err := d.crawledPermIDs(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, id := range f.PermissionIds {
		if email, ok := byID[id]; ok {
			out = append(out, acl.User(email))
		}
	}
	if len(out) == 0 && len(f.Owners) > 0 && f.Owners[0].EmailAddress != "" {
		out = append(out, acl.User(f.Owners[0].EmailAddress))
	}
	if len(out) == 0 {
		// No owner (a shared drive item) and no crawled user named: the
		// user reading it is the one known to have access.
		out = append(out, acl.User(subject))
	}
	return acl.Normalize(out), nil
}

// setCrawled records the users being crawled, and the permission ids
// already known (from the cursor).
func (d *Drive) setCrawled(users []string, known map[string]string) {
	d.pidMu.Lock()
	defer d.pidMu.Unlock()
	d.crawled = append([]string(nil), users...)
	for email, id := range known {
		if _, ok := d.permIDs[email]; !ok {
			d.permIDs[email] = id
		}
	}
}

// knownPermIDs are the crawled users' permission ids read so far, for the
// cursor.
func (d *Drive) knownPermIDs() map[string]string {
	d.pidMu.Lock()
	defer d.pidMu.Unlock()
	out := map[string]string{}
	for _, u := range d.crawled {
		if id := d.permIDs[u]; id != "" { // one not read is asked for again next run
			out[u] = id
		}
	}
	return out
}

// crawledPermIDs maps the permission id of each crawled user to their
// email, reading (once, then kept in the cursor) the ids not known yet.
func (d *Drive) crawledPermIDs(ctx context.Context) (map[string]string, error) {
	d.pidMu.Lock()
	defer d.pidMu.Unlock()
	out := map[string]string{}
	for _, u := range d.crawled {
		id, ok := d.permIDs[u]
		if !ok {
			srv, err := d.service(ctx, u)
			if err != nil {
				return nil, err
			}
			about, err := srv.About.Get().Fields("user(permissionId)").Context(ctx).Do()
			switch {
			case err == nil && about.User != nil:
				id = about.User.PermissionId
			case err != nil && !unreadable(err) && !noToken(err):
				return nil, fmt.Errorf("drive about as %s: %w", u, err)
			}
			d.permIDs[u] = id
		}
		if id != "" {
			out[id] = u
		}
	}
	return out, nil
}

func readBody(resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, int64(parse.MaxFileBytes)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > parse.MaxFileBytes {
		return nil, parse.ErrTooLarge
	}
	return data, nil
}

// text reads a file's text: an export for Google Docs, Sheets and Slides,
// the parsed file for others Quarry reads, and nothing (title only) for the
// rest or what cannot be read.
func (d *Drive) text(ctx context.Context, srv *drive.Service, f *drive.File) (string, error) {
	switch f.MimeType {
	case "application/vnd.google-apps.document", "application/vnd.google-apps.presentation":
		text, _, err := d.read(ctx, srv, f, "text/plain", "export.txt")
		return text, err
	case "application/vnd.google-apps.spreadsheet":
		text, ok, err := d.read(ctx, srv, f, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "export.xlsx")
		if err == nil && !ok {
			// Too large as a workbook, perhaps: a CSV holds the first tab only.
			text, _, err = d.read(ctx, srv, f, "text/csv", "export.csv")
		}
		return text, err
	}
	if strings.HasPrefix(f.MimeType, "application/vnd.google-apps.") || f.Size > int64(parse.MaxFileBytes) || !parse.Supported(f.Name) {
		return "", nil
	}
	text, _, err := d.read(ctx, srv, f, "", f.Name)
	return text, err
}

// read downloads a file, exported as a type unless export is empty, and
// reads its text by name's extension. ok is false when Drive won't give the
// file, or it can't be read.
func (d *Drive) read(ctx context.Context, srv *drive.Service, f *drive.File, export, name string) (text string, ok bool, err error) {
	var resp *http.Response
	if export != "" {
		resp, err = srv.Files.Export(f.Id, export).Context(ctx).Download()
	} else {
		resp, err = srv.Files.Get(f.Id).SupportsAllDrives(true).Context(ctx).Download()
	}
	if err != nil {
		if unreadable(err) {
			// Such as a file over the export size limit.
			d.auth.log.Warn("could not download a Drive file; indexing it without this text", "file", f.Id, "as", export, "error", err)
			return "", false, nil
		}
		return "", false, fmt.Errorf("drive download %s: %w", f.Id, err)
	}
	data, err := readBody(resp)
	if err != nil && !errors.Is(err, parse.ErrTooLarge) {
		return "", false, fmt.Errorf("drive download %s: %w", f.Id, err)
	}
	if err == nil {
		if text, err = parse.Extract(name, data); err == nil {
			return text, true, nil
		}
	}
	d.auth.log.Warn("could not read a Drive file; indexing it without this text", "file", f.Id, "as", export, "error", err)
	return "", false, nil
}

// document builds a file's document, or nil for a folder or trashed file.
func (d *Drive) document(ctx context.Context, subject string, srv *drive.Service, f *drive.File) (*connector.Document, error) {
	if f.Trashed || f.MimeType == "application/vnd.google-apps.folder" {
		return nil, nil
	}
	perms, err := d.permissions(ctx, subject, srv, f)
	if err != nil {
		return nil, err
	}
	tokens, err := d.fileACL(ctx, subject, f, perms)
	if err != nil {
		return nil, err
	}
	text, err := d.text(ctx, srv, f)
	if err != nil {
		return nil, err
	}
	doc := &connector.Document{
		ExternalID: f.Id,
		Title:      f.Name,
		Text:       text,
		URL:        f.WebViewLink,
		ACL:        tokens,
	}
	if len(f.Owners) > 0 {
		doc.Author = f.Owners[0].DisplayName
		if doc.Author == "" {
			doc.Author = f.Owners[0].EmailAddress
		}
	}
	if t, err := time.Parse(time.RFC3339, f.ModifiedTime); err == nil {
		doc.UpdatedAt = t.Unix()
	}
	return doc, nil
}

// visibleToAnyone finds a crawled user who can still open a file. unasked
// are the users who could not be asked: no token could be minted for them, or
// their domain refuses them Drive's API.
func (d *Drive) visibleToAnyone(ctx context.Context, id string, subjects []string) (who string, srv *drive.Service, file *drive.File, unasked []string, err error) {
	for _, s := range subjects {
		srv, err := d.service(ctx, s)
		if err != nil {
			return "", nil, nil, nil, err
		}
		f, err := srv.Files.Get(id).Fields(fileFields).SupportsAllDrives(true).Context(ctx).Do()
		if err != nil {
			if noToken(err) || hasReason(err, "domainPolicy") {
				unasked = append(unasked, s)
				continue
			}
			if unreadable(err) {
				continue
			}
			return "", nil, nil, nil, fmt.Errorf("drive files.get %s as %s: %w", id, s, err)
		}
		if !f.Trashed {
			return s, srv, f, nil, nil
		}
	}
	return "", nil, nil, unasked, nil
}

type driveCursor struct {
	// Tokens is each user's Changes page token, once their first crawl ends.
	Tokens map[string]string `json:"tokens,omitempty"`
	// Subjects are the users of the current run; Pending those left, the
	// first being read now.
	Subjects []string `json:"subjects,omitempty"`
	Pending  []string `json:"pending,omitempty"`
	// Blocked counts the users this run passed over (blockedUser).
	Blocked int `json:"blocked,omitempty"`
	// Scopes are what is left of the current user's crawl, the first being
	// read: "" for their own files, else a shared drive's id.
	Scopes []string `json:"scopes,omitempty"`
	// Page is the next page of the current user's crawl or changes.
	Page string `json:"page,omitempty"`
	// Start is the Changes token taken before the current crawl began.
	Start string `json:"start,omitempty"`
	// PermIDs are the crawled users' permission ids, by email.
	PermIDs map[string]string `json:"perm_ids,omitempty"`

	// Prune is when the last prune ran and what stopped it.
	Prune connector.PruneState `json:"prune"`
	// PruneKept is how many files the last complete prune kept: a listing
	// of none after one that kept some is not taken at its word.
	PruneKept int `json:"prune_kept,omitempty"`
	// The prune in progress: its id (what it listed is in memory under
	// it), the scopes left to list, the first being listed, and the page.
	PruneID     string       `json:"prune_id,omitempty"`
	PruneScopes []pruneScope `json:"prune_scopes,omitempty"`
	PrunePage   string       `json:"prune_page,omitempty"`
}

// NextBatch reads one page of one user's crawl or changes.
func (d *Drive) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	if err := d.failed; err != nil {
		d.failed = nil
		return connector.Batch{}, err
	}
	var st driveCursor
	if cursor != "" {
		if err := json.Unmarshal([]byte(cursor), &st); err != nil {
			d.auth.log.Warn("ignoring an unreadable google_drive cursor; crawling again", "error", err)
			st = driveCursor{}
		}
	}
	if st.Tokens == nil {
		st.Tokens = map[string]string{}
	}
	d.setCrawled(st.Subjects, st.PermIDs)
	batch := func(events []connector.Event, more bool) (connector.Batch, error) {
		st.PermIDs = d.knownPermIDs()
		out, err := json.Marshal(st)
		if err != nil {
			return connector.Batch{}, err
		}
		return connector.Batch{Events: events, Cursor: string(out), More: more}, nil
	}
	if len(st.Pending) == 0 && st.PruneID != "" {
		events, err := d.pruneStep(ctx, &st)
		if err != nil {
			return connector.Batch{}, err
		}
		return batch(events, st.PruneID != "")
	}
	if len(st.Pending) == 0 {
		subjects, err := d.subjects(ctx)
		if err != nil {
			return connector.Batch{}, err
		}
		st.Subjects, st.Pending, st.Page, st.Start, st.Scopes = subjects, append([]string(nil), subjects...), "", "", nil
		st.Blocked = 0
		d.setCrawled(subjects, nil)
		keep := map[string]bool{}
		for _, s := range subjects {
			keep[s] = true
		}
		for s := range st.Tokens {
			if !keep[s] {
				delete(st.Tokens, s)
			}
		}
		if len(subjects) == 0 {
			// Nothing to crawl as; a prune with no user would list nothing,
			// so files are kept until there is one.
			return batch(nil, false)
		}
	}
	subject := st.Pending[0]
	srv, err := d.service(ctx, subject)
	if err != nil {
		return connector.Batch{}, err
	}
	var events []connector.Event
	done := false
	if from, ok := st.Tokens[subject]; ok {
		events, done, err = d.changes(ctx, &st, subject, srv, from)
	} else {
		events, done, err = d.crawl(ctx, &st, subject, srv)
	}
	if blocked(err) {
		// Their Changes token is kept: they go on from there once they can.
		d.auth.log.Warn("google_drive: passing over a user Drive can't be read as; what others can open still syncs", "user", subject, "error", err)
		if st.Blocked++; st.Blocked == len(st.Subjects) {
			d.failed = err // nothing was read as anyone
		}
		events, done, err = nil, true, nil
	}
	if err != nil {
		return connector.Batch{}, err
	}
	if done {
		st.Pending, st.Page, st.Start, st.Scopes = st.Pending[1:], "", "", nil
		if d.failed != nil {
			return batch(nil, true)
		}
		if len(st.Pending) == 0 && st.Prune.Due(d.now(), d.prune) {
			// Every user is crawled and their changes read: the prune
			// follows, in the batches after this one.
			d.startPrune(&st)
		}
	}
	return batch(events, len(st.Pending) > 0 || st.PruneID != "")
}

// startPrune begins a prune over the run's users: each one's own files
// first, then the shared drives they are members of, each listed once.
func (d *Drive) startPrune(st *driveCursor) {
	st.PruneID = rand.Text()
	st.PruneScopes, st.PrunePage = nil, ""
	for _, s := range st.Subjects {
		st.PruneScopes = append(st.PruneScopes, pruneScope{User: s})
	}
	d.pruning = &pruneRun{id: st.PruneID, listing: connector.NewListing("", ""), fromPerms: map[string]bool{}, acled: map[string]bool{},
		drives: map[string]driveLister{}, drivePerms: map[string]map[string]*drive.Permission{}}
}

// endPrune clears the prune in progress from the cursor.
func endPrune(st *driveCursor) {
	st.PruneID, st.PruneScopes, st.PrunePage = "", nil, ""
}

// pruneStep lists one page of one scope: ids and permissions. Each file's
// ACL is refreshed; once the last scope's last page is read, the files no
// scope listed are removed. A failure anywhere (a page, the shared drives
// of a user, an incomplete search) removes nothing: the prune is given up
// and tried again later.
func (d *Drive) pruneStep(ctx context.Context, st *driveCursor) ([]connector.Event, error) {
	run := d.pruning
	if run == nil || run.id != st.PruneID {
		// What this prune listed was in another process's memory (a
		// restart, or a run that failed): list everything again.
		d.auth.log.Info("google_drive: starting a prune over, as what it had listed was lost")
		d.startPrune(st)
		run = d.pruning
	}
	if len(st.PruneScopes) == 0 {
		endPrune(st)
		return nil, nil
	}
	scope := st.PruneScopes[0]
	events, next, err := d.prunePage(ctx, run, scope, st.PrunePage)
	if blocked(err) && scope.Drive == "" {
		// The others' permissions are still refreshed. Without this user's
		// files the listing is not whole, so it removes nothing.
		d.auth.log.Warn("google_drive: a prune is passing over a user Drive can't be read as; it will remove nothing", "user", scope.User, "error", err)
		run.listing.Fail(err)
		run.blocked = append(run.blocked, fmt.Sprintf("listing %s: %v", scope, err))
		events, next, err = nil, "", nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// No Retain: a file only this scope holds would be removed.
		d.auth.log.Warn("google_drive: a prune could not list everything; removing nothing, and trying again later",
			"scope", scope.String(), "error", err)
		run.listing.Fail(err)
		st.Prune.Abort(d.now(), fmt.Errorf("listing %s: %w", scope, err))
		endPrune(st)
		return nil, nil
	}
	if next != "" {
		st.PrunePage = next
		return events, nil
	}
	st.PruneScopes, st.PrunePage = st.PruneScopes[1:], ""
	if scope.Drive == "" && (len(st.PruneScopes) == 0 || st.PruneScopes[0].Drive != "") {
		// Every user's own files are listed: the shared drives follow.
		ids := make([]string, 0, len(run.drives))
		for id := range run.drives {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			st.PruneScopes = append(st.PruneScopes, pruneScope{User: run.drives[id].user, Drive: id})
		}
	}
	if len(st.PruneScopes) > 0 {
		return events, nil
	}
	// Every scope's listing ended.
	if len(run.blocked) > 0 {
		st.Prune.Finish(d.now(), run.blocked)
		endPrune(st)
		return events, nil
	}
	if run.listing.Len() == 0 && st.PruneKept > 0 {
		err := fmt.Errorf("no user listed any file, though the last prune kept %d; removing none (check the users' access)", st.PruneKept)
		d.auth.log.Warn("google_drive: " + err.Error())
		st.Prune.Abort(d.now(), err)
		endPrune(st)
		return events, nil
	}
	// Complete yields nothing for a listing it already completed: this
	// batch asked for again (its cursor was not saved), the Retain applied.
	if ev := run.listing.Complete(); ev != nil {
		events = append(events, ev)
	}
	st.PruneKept = run.listing.Len()
	st.Prune.Finish(d.now(), nil)
	endPrune(st)
	return events, nil
}

// prunePage lists one page of a scope, refreshing its files' ACLs. The
// first page of a user's own files also lists the shared drives they are
// members of; that of a shared drive reads the drive's permissions, which
// give the ACL of the files that only inherit them, so those cost no
// permissions call of their own.
func (d *Drive) prunePage(ctx context.Context, run *pruneRun, scope pruneScope, page string) ([]connector.Event, string, error) {
	srv, err := d.service(ctx, scope.User)
	if err != nil {
		return nil, "", err
	}
	if page == "" && scope.Drive == "" {
		drives, err := d.memberDrives(ctx, scope.User, srv)
		if err != nil {
			return nil, "", err
		}
		for _, dr := range drives {
			manager := dr.Capabilities != nil && dr.Capabilities.CanManageMembers
			if l, ok := run.drives[dr.Id]; dr.Id != "" && (!ok || (manager && !l.manager)) {
				run.drives[dr.Id] = driveLister{user: scope.User, manager: manager}
			}
		}
	}
	if _, ok := run.drivePerms[scope.Drive]; page == "" && scope.Drive != "" && !ok {
		perms, err := d.listPermissions(ctx, srv, scope.Drive)
		switch {
		case err == nil:
			byID := map[string]*drive.Permission{}
			for _, p := range perms {
				if p.Id != "" {
					byID[p.Id] = p
				}
			}
			run.drivePerms[scope.Drive] = byID
		case unreadable(err):
			run.drivePerms[scope.Drive] = nil
		default:
			return nil, "", fmt.Errorf("drive permissions.list of shared drive %s: %w", scope.Drive, err)
		}
	}
	call := scopeList(srv, scope.Drive).PageSize(1000).Fields(pruneFields).Context(ctx)
	if page != "" {
		call = call.PageToken(page)
	}
	list, err := call.Do()
	if err != nil {
		return nil, "", callAs(scope.User, "files.list", err)
	}
	if list.IncompleteSearch {
		return nil, "", errIncomplete
	}
	var events []connector.Event
	for _, f := range list.Files {
		if f.Trashed || f.MimeType == "application/vnd.google-apps.folder" || f.Id == "" {
			continue
		}
		run.listing.Add(f.Id)
		if run.fromPerms[f.Id] {
			continue // an earlier scope gave its permissions
		}
		if _, member := run.drives[f.DriveId]; scope.Drive == "" && f.DriveId != "" && member {
			continue // in a shared drive listed later, which gives its ACL
		}
		perms := f.Permissions
		if len(perms) == 0 {
			perms = run.inherited(f)
		}
		if len(perms) == 0 && run.acled[f.Id] {
			continue // its ACL without permissions depends on the file alone
		}
		if len(perms) == 0 {
			if perms, err = d.prunePermissions(ctx, scope.User, srv, f); err != nil {
				return nil, "", err
			}
		}
		tokens, err := d.fileACL(ctx, scope.User, f, perms)
		if err != nil {
			return nil, "", err
		}
		run.acled[f.Id] = true
		if len(perms) > 0 {
			run.fromPerms[f.Id] = true
		}
		events = append(events, connector.SetACL{ExternalID: f.Id, ACL: tokens})
	}
	return events, list.NextPageToken, nil
}

// inherited gives a shared drive item's permissions from its drive's, when
// every permission it lists is one of the drive's: it only inherits them
// (some or all, as in a folder with limited access). nil when it has one of
// its own, or the drive's are not known.
func (run *pruneRun) inherited(f *drive.File) []*drive.Permission {
	byID := run.drivePerms[f.DriveId]
	if f.DriveId == "" || byID == nil || len(f.PermissionIds) == 0 {
		return nil
	}
	out := make([]*drive.Permission, 0, len(f.PermissionIds))
	for _, id := range f.PermissionIds {
		p, ok := byID[id]
		if !ok {
			return nil
		}
		out = append(out, p)
	}
	return out
}

// prunePermissions reads the permissions of a file the listing showed none
// for. A file in someone's My Drive is read as its owner first: the user
// who listed it may not share it, which is why the listing had none, so
// asking as them would mostly be refused. nil when nobody can read them.
func (d *Drive) prunePermissions(ctx context.Context, subject string, srv *drive.Service, f *drive.File) ([]*drive.Permission, error) {
	if f.DriveId == "" && d.auth.impersonates() && len(f.Owners) > 0 {
		if owner := acl.NormalizeEmail(f.Owners[0].EmailAddress); owner != "" && owner != subject {
			osrv, err := d.service(ctx, owner)
			if err != nil {
				return nil, err
			}
			perms, err := d.listPermissions(ctx, osrv, f.Id)
			switch {
			case err == nil && len(perms) > 0:
				return perms, nil
			case err != nil && !unreadable(err) && !noToken(err):
				return nil, fmt.Errorf("drive permissions.list %s as its owner: %w", f.Id, err)
			}
		}
	}
	perms, err := d.listPermissions(ctx, srv, f.Id)
	switch {
	case err == nil:
		return perms, nil
	case unreadable(err):
		return nil, nil
	}
	return nil, fmt.Errorf("drive permissions.list %s: %w", f.Id, err)
}

// crawl reads one page of every file a user can open: their own files,
// then each shared drive they are a member of.
func (d *Drive) crawl(ctx context.Context, st *driveCursor, subject string, srv *drive.Service) ([]connector.Event, bool, error) {
	if st.Start == "" || st.Scopes == nil {
		// Take the Changes token first, so edits during the crawl replay.
		// (A crawl from an older cursor, with no scopes, starts over.)
		start, err := srv.Changes.GetStartPageToken().SupportsAllDrives(true).Context(ctx).Do()
		if err != nil {
			return nil, false, callAs(subject, "changes.getStartPageToken", err)
		}
		drives, err := d.memberDrives(ctx, subject, srv)
		if err != nil {
			return nil, false, err
		}
		st.Start, st.Page, st.Scopes = start.StartPageToken, "", []string{""}
		for _, dr := range drives {
			if dr.Id != "" {
				st.Scopes = append(st.Scopes, dr.Id)
			}
		}
	}
	call := scopeList(srv, st.Scopes[0]).PageSize(200).
		Fields(googleapi.Field("incompleteSearch,nextPageToken,files(" + fileFields + ")")).Context(ctx)
	if st.Page != "" {
		call = call.PageToken(st.Page)
	}
	list, err := call.Do()
	if err != nil && st.Scopes[0] != "" && unreadable(err) && !hasReason(err, "domainPolicy") {
		// Not a member any more, or the drive is gone. (A user refused Drive
		// altogether is not done with: they are crawled again later.)
		d.auth.log.Warn("google_drive: passing over a shared drive its member can no longer list", "drive", st.Scopes[0], "user", subject, "error", err)
		list, err = &drive.FileList{}, nil
	}
	if err != nil {
		return nil, false, callAs(subject, "files.list", err)
	}
	if list.IncompleteSearch {
		return nil, false, fmt.Errorf("drive files.list as %s: %w", subject, errIncomplete)
	}
	var events []connector.Event
	for _, f := range list.Files {
		doc, err := d.document(ctx, subject, srv, f)
		if err != nil {
			return nil, false, err
		}
		if doc != nil {
			events = append(events, connector.Upsert{Doc: *doc})
		}
	}
	if list.NextPageToken != "" {
		st.Page = list.NextPageToken
		return events, false, nil
	}
	st.Page, st.Scopes = "", st.Scopes[1:]
	if len(st.Scopes) > 0 {
		return events, false, nil
	}
	st.Tokens[subject] = st.Start
	return events, true, nil
}

// changes reads one page of a user's Changes feed.
func (d *Drive) changes(ctx context.Context, st *driveCursor, subject string, srv *drive.Service, from string) ([]connector.Event, bool, error) {
	page := from
	if st.Page != "" {
		page = st.Page
	}
	list, err := srv.Changes.List(page).PageSize(200).
		Fields(googleapi.Field("nextPageToken,newStartPageToken,changes(changeType,fileId,removed,file(" + fileFields + "))")).
		SupportsAllDrives(true).IncludeItemsFromAllDrives(true).Context(ctx).Do()
	if err != nil {
		return nil, false, callAs(subject, "changes.list", err)
	}
	var events []connector.Event
	for _, c := range list.Changes {
		if c.FileId == "" || (c.ChangeType != "" && c.ChangeType != "file") {
			// About a shared drive itself (renamed, or the user added or
			// removed), not a file: there is no file id to read or remove.
			// Drive may not list, one by one, the files a user lost with a
			// shared drive; the next prune notices those.
			continue
		}
		switch {
		case c.File != nil && !c.Removed && !c.File.Trashed:
			doc, err := d.document(ctx, subject, srv, c.File)
			if err != nil {
				return nil, false, err
			}
			if doc != nil {
				events = append(events, connector.Upsert{Doc: *doc})
			}
		case c.File != nil && c.File.Trashed:
			events = append(events, connector.Delete{ExternalID: c.FileId})
		default:
			// This user lost access; someone else may still have it.
			s, ssrv, f, unasked, err := d.visibleToAnyone(ctx, c.FileId, st.Subjects)
			if err != nil {
				return nil, false, err
			}
			if f == nil {
				// Someone who could not be asked may still have it, or may
				// never have had it, so it goes. They are crawled again from
				// the start once they can be read, which brings it back.
				for _, u := range unasked {
					delete(st.Tokens, u)
				}
				events = append(events, connector.Delete{ExternalID: c.FileId})
				continue
			}
			doc, err := d.document(ctx, s, ssrv, f)
			if err != nil {
				return nil, false, err
			}
			if doc != nil {
				events = append(events, connector.Upsert{Doc: *doc})
			}
		}
	}
	if list.NewStartPageToken != "" {
		st.Tokens[subject] = list.NewStartPageToken
		return events, true, nil
	}
	if list.NextPageToken == "" {
		return nil, false, errors.New("drive changes ended without a new start token")
	}
	st.Page = list.NextPageToken
	return events, false, nil
}

// Fetch reads one file live as the first crawled user who can open it.
func (d *Drive) Fetch(ctx context.Context, externalID string) (connector.Document, error) {
	if externalID == "" || strings.ContainsAny(externalID, "/?#") {
		return connector.Document{}, connector.ErrGone
	}
	subjects, err := d.knownSubjects(ctx)
	if err != nil {
		return connector.Document{}, err
	}
	d.setCrawled(subjects, nil)
	s, srv, f, unasked, err := d.visibleToAnyone(ctx, externalID, subjects)
	if err != nil {
		return connector.Document{}, err
	}
	if f == nil && len(unasked) > 0 {
		return connector.Document{}, fmt.Errorf("drive file %s: nobody asked can open it, and Drive can't be read as %s", externalID, strings.Join(unasked, ", "))
	}
	if f == nil {
		return connector.Document{}, connector.ErrGone
	}
	doc, err := d.document(ctx, s, srv, f)
	if err != nil {
		return connector.Document{}, err
	}
	if doc == nil {
		return connector.Document{}, connector.ErrGone
	}
	return *doc, nil
}

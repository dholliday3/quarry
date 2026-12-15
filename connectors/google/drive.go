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
// all_users), exporting Docs, Sheets and Slides as text and parsing PDFs
// and Office files up to parse.MaxFileBytes; other files are indexed by
// title. Each file's ACL comes from its Drive permissions: user:<email>,
// group:google:<group email>, domain:<domain>, and public for "anyone with
// the link". Only people who may share a file can read its permissions, so
// they are read as the crawling user and, failing that, as the file's
// owner. With no permissions readable, the file is open to the crawling
// user alone.
//
// Config, besides the shared keys:
//
//	{"users": ["ana@acme.com"], "all_users": false, "admin": "admin@acme.com",
//	 "prune_hours": 24}
//
// admin is the account the user list is read as, needed for all_users.
//
// A user's first crawl reads every file they can open, a page per batch;
// after it, their Changes feed drives incremental sync. A file is deleted
// when it is trashed, or when no crawled user can open it any more.
//
// The Changes feed does not report everything: files a user lost with a
// shared drive are not listed one by one, and files only a user no longer
// crawled could see are never mentioned again. So every prune_hours (24 by
// default; 0 means every run), after a run's crawls and changes, a prune
// lists every crawled user's files again, ids and permissions only, a page
// per batch: each file's ACL is refreshed (SetACL, no content is read), and
// once every user's listing has ended, files no crawled user listed are
// removed (Retain). A listing that fails for any user removes nothing; the
// prune is tried again within the hour.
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

	mu       sync.Mutex
	services map[string]*drive.Service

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
const pruneFields = "nextPageToken,files(id,mimeType,trashed,owners(emailAddress),permissions(type,emailAddress,domain,allowFileDiscovery))"

// pruneRun is what a prune has listed so far.
type pruneRun struct {
	id      string
	listing *connector.Listing
	// fromPerms are the files whose ACL came from their permissions; a
	// file without readable permissions gets the first lister's.
	fromPerms map[string]bool
	acled     map[string]bool
}

const fileFields = "id,name,mimeType,modifiedTime,webViewLink,size,trashed,owners(emailAddress,displayName),permissions(type,emailAddress,domain,allowFileDiscovery)"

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
	d := &Drive{auth: a, cfg: cfg, now: time.Now, services: map[string]*drive.Service{}}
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
func unreadable(err error) bool {
	var ge *googleapi.Error
	return errors.As(err, &ge) && (ge.Code == http.StatusForbidden || ge.Code == http.StatusNotFound)
}

// noToken reports that a token could not be minted for a subject, such as
// an owner outside the domain the service account covers.
func noToken(err error) bool {
	var re *oauth2.RetrieveError
	return errors.As(err, &re)
}

func (d *Drive) listPermissions(ctx context.Context, srv *drive.Service, id string) ([]*drive.Permission, error) {
	var out []*drive.Permission
	err := srv.Permissions.List(id).SupportsAllDrives(true).PageSize(100).
		Fields("nextPageToken,permissions(type,emailAddress,domain,allowFileDiscovery)").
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
	var export string
	switch f.MimeType {
	case "application/vnd.google-apps.document", "application/vnd.google-apps.presentation":
		export = "text/plain"
	case "application/vnd.google-apps.spreadsheet":
		export = "text/csv"
	default:
		if strings.HasPrefix(f.MimeType, "application/vnd.google-apps.") {
			return "", nil
		}
	}
	if export != "" {
		resp, err := srv.Files.Export(f.Id, export).Context(ctx).Download()
		if err != nil {
			if unreadable(err) {
				// Such as a file over the export size limit.
				d.auth.log.Warn("could not export a Drive file; indexing its title only", "file", f.Id, "error", err)
				return "", nil
			}
			return "", fmt.Errorf("drive export %s: %w", f.Id, err)
		}
		data, err := readBody(resp)
		if errors.Is(err, parse.ErrTooLarge) {
			return "", nil
		}
		return string(data), err
	}
	if f.Size > int64(parse.MaxFileBytes) || !parse.Supported(f.Name) {
		return "", nil
	}
	resp, err := srv.Files.Get(f.Id).SupportsAllDrives(true).Context(ctx).Download()
	if err != nil {
		if unreadable(err) {
			d.auth.log.Warn("could not download a Drive file; indexing its title only", "file", f.Id, "error", err)
			return "", nil
		}
		return "", fmt.Errorf("drive download %s: %w", f.Id, err)
	}
	data, err := readBody(resp)
	if err != nil && !errors.Is(err, parse.ErrTooLarge) {
		return "", fmt.Errorf("drive download %s: %w", f.Id, err)
	}
	if err == nil {
		var text string
		if text, err = parse.Extract(f.Name, data); err == nil {
			return text, nil
		}
	}
	d.auth.log.Warn("could not read a Drive file; indexing its title only", "file", f.Name, "error", err)
	return "", nil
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
	text, err := d.text(ctx, srv, f)
	if err != nil {
		return nil, err
	}
	doc := &connector.Document{
		ExternalID: f.Id,
		Title:      f.Name,
		Text:       text,
		URL:        f.WebViewLink,
		ACL:        aclFor(subject, perms),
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

// visibleToAnyone finds a crawled user who can still open a file.
func (d *Drive) visibleToAnyone(ctx context.Context, id string, subjects []string) (string, *drive.Service, *drive.File, error) {
	for _, s := range subjects {
		srv, err := d.service(ctx, s)
		if err != nil {
			return "", nil, nil, err
		}
		f, err := srv.Files.Get(id).Fields(fileFields).SupportsAllDrives(true).Context(ctx).Do()
		if err != nil {
			if unreadable(err) {
				continue
			}
			return "", nil, nil, fmt.Errorf("drive files.get %s as %s: %w", id, s, err)
		}
		if !f.Trashed {
			return s, srv, f, nil
		}
	}
	return "", nil, nil, nil
}

type driveCursor struct {
	// Tokens is each user's Changes page token, once their first crawl ends.
	Tokens map[string]string `json:"tokens,omitempty"`
	// Subjects are the users of the current run; Pending those left, the
	// first being read now.
	Subjects []string `json:"subjects,omitempty"`
	Pending  []string `json:"pending,omitempty"`
	// Page is the next page of the current user's crawl or changes.
	Page string `json:"page,omitempty"`
	// Start is the Changes token taken before the current crawl began.
	Start string `json:"start,omitempty"`

	// Prune is when the last prune ran and what stopped it.
	Prune connector.PruneState `json:"prune"`
	// PruneKept is how many files the last complete prune kept: a listing
	// of none after one that kept some is not taken at its word.
	PruneKept int `json:"prune_kept,omitempty"`
	// The prune in progress: its id (what it listed is in memory under
	// it), the users left to list, the first being listed, and the page.
	PruneID      string   `json:"prune_id,omitempty"`
	PrunePending []string `json:"prune_pending,omitempty"`
	PrunePage    string   `json:"prune_page,omitempty"`
}

// NextBatch reads one page of one user's crawl or changes.
func (d *Drive) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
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
	if len(st.Pending) == 0 && st.PruneID != "" {
		events, err := d.pruneStep(ctx, &st)
		if err != nil {
			return connector.Batch{}, err
		}
		out, err := json.Marshal(st)
		if err != nil {
			return connector.Batch{}, err
		}
		return connector.Batch{Events: events, Cursor: string(out), More: st.PruneID != ""}, nil
	}
	if len(st.Pending) == 0 {
		subjects, err := d.subjects(ctx)
		if err != nil {
			return connector.Batch{}, err
		}
		st.Subjects, st.Pending, st.Page, st.Start = subjects, append([]string(nil), subjects...), "", ""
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
			out, _ := json.Marshal(st)
			return connector.Batch{Cursor: string(out)}, nil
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
	if err != nil {
		return connector.Batch{}, err
	}
	if done {
		st.Pending, st.Page, st.Start = st.Pending[1:], "", ""
		if len(st.Pending) == 0 && st.Prune.Due(d.now(), d.prune) {
			// Every user is crawled and their changes read: the prune
			// follows, in the batches after this one.
			d.startPrune(&st)
		}
	}
	out, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(out), More: len(st.Pending) > 0 || st.PruneID != ""}, nil
}

// startPrune begins a prune over the run's users.
func (d *Drive) startPrune(st *driveCursor) {
	st.PruneID = rand.Text()
	st.PrunePending, st.PrunePage = append([]string(nil), st.Subjects...), ""
	d.pruning = &pruneRun{id: st.PruneID, listing: connector.NewListing("", ""), fromPerms: map[string]bool{}, acled: map[string]bool{}}
}

// endPrune clears the prune in progress from the cursor.
func endPrune(st *driveCursor) {
	st.PruneID, st.PrunePending, st.PrunePage = "", nil, ""
}

// pruneStep lists one page of one user's files: ids and permissions. Each
// file's ACL is refreshed; once the last user's last page is read, the
// files nobody listed are removed. A failure removes nothing: the prune is
// given up and tried again later.
func (d *Drive) pruneStep(ctx context.Context, st *driveCursor) ([]connector.Event, error) {
	run := d.pruning
	if run == nil || run.id != st.PruneID {
		// What this prune listed was in another process's memory (a
		// restart, or a run that failed): list everything again.
		d.auth.log.Info("google_drive: starting a prune over, as what it had listed was lost")
		d.startPrune(st)
		run = d.pruning
	}
	if len(st.PrunePending) == 0 {
		endPrune(st)
		return nil, nil
	}
	subject := st.PrunePending[0]
	events, next, err := d.prunePage(ctx, run, subject, st.PrunePage)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// No Retain: a file this user alone could open would be removed.
		d.auth.log.Warn("google_drive: a prune could not list a user's files; removing nothing, and trying again later",
			"user", subject, "error", err)
		run.listing.Fail(err)
		st.Prune.Abort(d.now(), fmt.Errorf("listing %s's files: %w", subject, err))
		endPrune(st)
		return nil, nil
	}
	if next != "" {
		st.PrunePage = next
		return events, nil
	}
	st.PrunePending, st.PrunePage = st.PrunePending[1:], ""
	if len(st.PrunePending) > 0 {
		return events, nil
	}
	// Every user's listing ended.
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

// prunePage lists one page of a user's files, refreshing their ACLs.
func (d *Drive) prunePage(ctx context.Context, run *pruneRun, subject, page string) ([]connector.Event, string, error) {
	srv, err := d.service(ctx, subject)
	if err != nil {
		return nil, "", err
	}
	call := srv.Files.List().Q("trashed = false").PageSize(1000).Fields(pruneFields).
		SupportsAllDrives(true).IncludeItemsFromAllDrives(true).Corpora("allDrives").Context(ctx)
	if page != "" {
		call = call.PageToken(page)
	}
	list, err := call.Do()
	if err != nil {
		return nil, "", fmt.Errorf("drive files.list as %s: %w", subject, err)
	}
	var events []connector.Event
	for _, f := range list.Files {
		if f.Trashed || f.MimeType == "application/vnd.google-apps.folder" || f.Id == "" {
			continue
		}
		run.listing.Add(f.Id)
		if run.fromPerms[f.Id] && len(f.Permissions) == 0 {
			continue // an earlier user's listing gave its permissions
		}
		perms, err := d.permissions(ctx, subject, srv, f)
		if err != nil {
			return nil, "", err
		}
		if len(perms) == 0 && run.acled[f.Id] {
			continue // no permissions to read: the first lister's ACL stands
		}
		run.acled[f.Id] = true
		if len(perms) > 0 {
			run.fromPerms[f.Id] = true
		}
		events = append(events, connector.SetACL{ExternalID: f.Id, ACL: aclFor(subject, perms)})
	}
	return events, list.NextPageToken, nil
}

// crawl reads one page of every file a user can open.
func (d *Drive) crawl(ctx context.Context, st *driveCursor, subject string, srv *drive.Service) ([]connector.Event, bool, error) {
	if st.Start == "" {
		// Take the Changes token first, so edits during the crawl replay.
		start, err := srv.Changes.GetStartPageToken().SupportsAllDrives(true).Context(ctx).Do()
		if err != nil {
			return nil, false, fmt.Errorf("drive changes.getStartPageToken as %s: %w", subject, err)
		}
		st.Start = start.StartPageToken
	}
	call := srv.Files.List().Q("trashed = false").PageSize(200).
		Fields(googleapi.Field("nextPageToken,files(" + fileFields + ")")).
		SupportsAllDrives(true).IncludeItemsFromAllDrives(true).Corpora("allDrives").Context(ctx)
	if st.Page != "" {
		call = call.PageToken(st.Page)
	}
	list, err := call.Do()
	if err != nil {
		return nil, false, fmt.Errorf("drive files.list as %s: %w", subject, err)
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
		return nil, false, fmt.Errorf("drive changes.list as %s: %w", subject, err)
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
			s, ssrv, f, err := d.visibleToAnyone(ctx, c.FileId, st.Subjects)
			if err != nil {
				return nil, false, err
			}
			if f == nil {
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
	s, srv, f, err := d.visibleToAnyone(ctx, externalID, subjects)
	if err != nil {
		return connector.Document{}, err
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

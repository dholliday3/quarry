package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/dholliday3/quarry/model"
)

// Backend is every record operation the engine and API use. *Store
// (Postgres) implements it, and so can other storage, such as the SQLite
// tier. Errors use this package's sentinels: ErrNotFound, ErrFenced,
// ErrConflict.
type Backend interface {
	// Documents and passages.
	DocStates(ctx context.Context, ids []string) (map[string]DocState, error)
	// PutDocuments writes documents, with their passages, in one
	// transaction.
	PutDocuments(ctx context.Context, f Fence, docs []DocumentWrite, embedModel string) error
	// SetACLs changes the ACLs of documents (by id) in one transaction and
	// returns how many it changed. Documents that no longer exist are
	// skipped.
	SetACLs(ctx context.Context, f Fence, tenantID string, acls map[string][]string) (int, error)
	DeleteDocuments(ctx context.Context, f Fence, tenantID, sourceID string, externalIDs []string) (int64, error)
	Retain(ctx context.Context, f Fence, tenantID, sourceID string, keep []string, from, to string) (int64, error)
	Documents(ctx context.Context, tenantID string, ids []string, withBody bool) (map[string]model.Document, error)
	PassageTexts(ctx context.Context, ids []int64) (map[int64]model.Passage, error)
	ExternalIDs(ctx context.Context, sourceID string) ([]string, error)
	// LookupURIs finds, for each uri, the tenant's documents whose url is
	// that uri, ordered by id, then the document whose id it is, without
	// their bodies. A uri that matches nothing is left out. It does not
	// check who may read them: the caller does.
	LookupURIs(ctx context.Context, tenantID string, uris []string) (map[string][]model.Document, error)

	// The change log, which triggers on documents write.
	//
	// Changes reads up to limit entries after the cursor, oldest first, of
	// the listed sources (all when sources is empty), each answered from
	// its document as it is now. A cursor it can no longer read on from
	// (see CheckCursor) gets ErrCursorExpired.
	Changes(ctx context.Context, tenantID string, after ChangeCursor, limit int, sources []string) (ChangePage, error)
	// PruneChanges deletes entries recorded before the time, recording
	// each tenant's highest entry deleted.
	PruneChanges(ctx context.Context, before time.Time) (int64, error)

	// Groups, people, partitions, secrets.
	SetGroup(ctx context.Context, f Fence, tenantID, sourceID, group string, emails []string) error
	GroupsOf(ctx context.Context, tenantID, email string) ([]string, error)
	// GroupsGrantedIn returns those of the groups that the ACL of at
	// least one of the tenant's documents in the listed sources holds,
	// sorted: the groups that matter to a reader limited to those sources,
	// whichever source set their members.
	GroupsGrantedIn(ctx context.Context, tenantID string, groups, sourceIDs []string) ([]string, error)
	SetPerson(ctx context.Context, tenantID, email, name string) error
	SetPartition(ctx context.Context, tenantID, partition, email string) error
	PartitionEmail(ctx context.Context, tenantID, partition string) (string, error)
	PutSecret(ctx context.Context, tenantID, name string, nonce, ciphertext []byte) error
	GetSecret(ctx context.Context, tenantID, name string) (nonce, ciphertext []byte, err error)
	DeleteSecret(ctx context.Context, tenantID, name string) error
	SecretNames(ctx context.Context, tenantID string) ([]string, error)

	// Tenants and tokens.
	EnsureTenant(ctx context.Context, id, name string) error
	CreateToken(ctx context.Context, t model.Token) (model.Token, string, error)
	ImportToken(ctx context.Context, t model.Token, secret string) (model.Token, error)
	LookupToken(ctx context.Context, secret string) (model.Token, error)
	ListTokens(ctx context.Context, tenantID string) ([]model.Token, error)
	RevokeToken(ctx context.Context, tenantID, id string) error

	// Sources and sync leases.
	CreateSource(ctx context.Context, src model.Source) (model.Source, error)
	GetSource(ctx context.Context, tenantID, id string) (model.Source, error)
	ListSources(ctx context.Context, tenantID string) ([]model.Source, error)
	DeleteSource(ctx context.Context, tenantID, id string) error
	// UpdateSource replaces a source's name and config. With resync it
	// also clears the cursor, takes the lease from any run under way (whose
	// writes are then refused, so it cannot save an old cursor over the
	// cleared one) and asks for a run: the next one reads everything again
	// under the new config. ErrConflict: the name is taken.
	UpdateSource(ctx context.Context, tenantID, id, name string, config json.RawMessage, resync bool) (model.Source, error)
	DocumentCounts(ctx context.Context, tenantID string) (map[string]int64, error)
	// ReadableSources returns the sources, among those listed (every
	// source in the tenant when among is nil), holding at least one
	// document whose ACL has one of tokens.
	ReadableSources(ctx context.Context, tenantID string, tokens, among []string) (map[string]bool, error)
	// RequestSync asks for a run. now runs a source whose last run failed
	// without waiting to retry it, and is for a person's request; one that
	// comes with every change at the source leaves the wait in place.
	RequestSync(ctx context.Context, tenantID, id string, now bool) error
	DueSources(ctx context.Context, interval time.Duration) ([]model.Source, error)
	// BeginSync takes the source's lease for ttl, if no other run holds it:
	// its last holder released it, or let it lapse by not renewing it. A
	// lapsed lease that nobody took is still its holder's, who may write
	// under it and renew it, so ttl can be short: it only says how long a
	// crashed server holds up the next run.
	BeginSync(ctx context.Context, sourceID, holder string, ttl time.Duration) (Fence, string, error)
	RenewSync(ctx context.Context, f Fence, ttl time.Duration) error
	SaveCursor(ctx context.Context, f Fence, cursor string) error
	EndSync(ctx context.Context, f Fence, runErr error) error
	// StopSync releases the lease of a run its server stopped, and asks for
	// the run again. The source has not failed, so its last result stands.
	StopSync(ctx context.Context, f Fence) error
	RecordPush(ctx context.Context, sourceID string) error
}

var _ Backend = (*Store)(nil)

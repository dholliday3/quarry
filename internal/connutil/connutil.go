// Package connutil holds what the connectors that page through a vendor's
// API (github, intercom) share: how they wait out rate limits, how far each
// read reaches back, and how long a run may go on.
package connutil

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

const (
	// MaxWait is the longest a rate limit is waited out; a longer wait
	// fails the run, which is retried later.
	MaxWait = 15 * time.Minute
	// Overlap is how far back each read reaches before the last one, so
	// updates in the same second, or seen late, are not missed.
	Overlap = 2 * time.Minute
	// MaxRunAge restarts a run that has gone on this long, so memberships
	// and visibility are read again.
	MaxRunAge = 48 * time.Hour
	// maxAttempts caps the tries of one request.
	maxAttempts = 6
)

// Sleep waits d, or until ctx is done.
func Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Retry waits between the attempts of one request.
type Retry struct {
	// Name starts log lines and errors, such as "github".
	Name  string
	Log   *slog.Logger
	Sleep func(context.Context, time.Duration) error
}

// Wait waits d before the attempt after attempt. A wait past MaxWait, or
// one more attempt past the cap, returns the error that ends the run
// instead, wrapping cause. attrs are logged with the wait.
func (r Retry) Wait(ctx context.Context, attempt int, d time.Duration, cause error, attrs ...any) error {
	if d > MaxWait || attempt >= maxAttempts {
		return fmt.Errorf("%s: rate limited for %s; the run will be retried: %w", r.Name, d.Round(time.Second), cause)
	}
	r.Log.Info(r.Name+": waiting before retrying", append([]any{"wait", d.Round(time.Second)}, attrs...)...)
	return r.Sleep(ctx, max(d, 0))
}

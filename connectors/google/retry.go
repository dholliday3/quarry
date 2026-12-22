package google

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/googleapi"

	"github.com/dholliday3/quarry/internal/connutil"
)

// The first wait after a rate limit and after a server error; each further
// wait doubles. Google's quotas are per minute, so the waits for one add up
// to two minutes before the run fails.
const (
	rateLimitWait   = 4 * time.Second
	serverErrorWait = time.Second
)

// retrying sends every API request of one user (all of them reads), waiting out rate limits
// (up to connutil.MaxWait) and retrying server errors a few times. client
// applies its timeout to each try, so waits do not count against it.
type retrying struct {
	client *http.Client
	log    *slog.Logger
	sleep  func(context.Context, time.Duration) error
}

func (t *retrying) RoundTrip(req *http.Request) (*http.Response, error) {
	for attempt := 1; ; attempt++ {
		resp, err := t.client.Do(req.Clone(req.Context()))
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // the caller's client names the URL again
		}
		status, header := answered(resp, err)
		limited := status == http.StatusTooManyRequests
		if err == nil && status == http.StatusForbidden {
			limited = usageLimit(peekError(resp), "rateLimitExceeded", "userRateLimitExceeded")
		}
		var wait time.Duration
		switch {
		case limited:
			wait = rateLimitWait << (attempt - 1)
			if s, err := strconv.Atoi(header.Get("Retry-After")); err == nil {
				wait = time.Duration(s) * time.Second
			}
		case status >= 500 && attempt < 4:
			wait = serverErrorWait << (attempt - 1)
		default:
			return resp, err
		}
		cause := err
		if err == nil {
			cause = googleapi.CheckResponse(resp)
			resp.Body.Close()
		}
		r := connutil.Retry{Name: "google", Log: t.log, Sleep: t.sleep}
		if err := r.Wait(req.Context(), attempt, wait, cause, "status", status, "path", req.URL.Path); err != nil {
			return nil, err
		}
	}
}

// answered is the status and header Google answered with, from the API or,
// when no token could be minted, the token endpoint; 0 for no answer.
func answered(resp *http.Response, err error) (int, http.Header) {
	var re *oauth2.RetrieveError
	if errors.As(err, &re) && re.Response != nil {
		resp = re.Response
	}
	if resp == nil {
		return 0, nil
	}
	return resp.StatusCode, resp.Header
}

// peekError reads the API error a response carries, leaving its body to be
// read again.
func peekError(resp *http.Response) error {
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if err != nil {
		data = nil
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	apiErr := googleapi.CheckResponse(resp)
	resp.Body = io.NopCloser(bytes.NewReader(data))
	return apiErr
}

// usageLimit says whether an API error gives one of these reasons.
func usageLimit(err error, reasons ...string) bool {
	var ge *googleapi.Error
	if !errors.As(err, &ge) {
		return false
	}
	return slices.ContainsFunc(ge.Errors, func(e googleapi.ErrorItem) bool { return slices.Contains(reasons, e.Reason) })
}

// limitedError reports a 403 that is about how much was asked, not about
// who may read what: Google answers most of its limits that way
// (https://developers.google.com/workspace/drive/api/guides/handle-errors).
func limitedError(err error) bool {
	return usageLimit(err, "rateLimitExceeded", "userRateLimitExceeded", "dailyLimitExceeded", "quotaExceeded")
}

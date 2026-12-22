package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dholliday3/quarry/store"
)

// Slack's Events API. Point the Slack app's Request URL at
// /v1/webhooks/slack/{source_id} and put the app's signing secret in the
// source config as signing_secret, normally a reference such as
// "secret:slack_signing". Requests are authenticated by Slack's v0
// signature, not a bearer token; anything unsigned, wrongly signed or more
// than five minutes old is refused. An unknown source, one that is not
// Slack's and one with no usable signing secret get the same 401 as a bad
// signature, so the route does not tell a caller which source ids exist;
// the reason is logged. A change notice records a sync request
// for the source, which the sync runner picks up within seconds.
//
// Webhook routes carry no token, so the source is looked up in the API's
// default tenant (Deps.Tenant).

// slackMaxSkew is how old a signed request may be.
const slackMaxSkew = 5 * time.Minute

// verifySlack checks Slack's v0 signature over "v0:{timestamp}:{body}".
func verifySlack(secret, timestamp string, body []byte, signature string, now time.Time) bool {
	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return false
	}
	if d := now.Sub(time.Unix(ts, 0)); d > slackMaxSkew || d < -slackMaxSkew {
		return false
	}
	hexSig, ok := strings.CutPrefix(signature, "v0=")
	if !ok {
		return false
	}
	got, err := hex.DecodeString(hexSig)
	if err != nil {
		return false
	}
	return hmac.Equal(got, slackMAC(secret, timestamp, body))
}

func slackMAC(secret, timestamp string, body []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte("v0:" + timestamp + ":"))
	m.Write(body)
	return m.Sum(nil)
}

// signSlack signs a body as Slack does; for tests and tools.
func signSlack(secret, timestamp string, body []byte) string {
	return "v0=" + hex.EncodeToString(slackMAC(secret, timestamp, body))
}

// slackSyncEvents are the event types that change what a sync would read:
// messages, and channels or memberships (a channel made private must be
// read again so its threads get the new ACL).
func slackChangeEvent(eventType string) bool {
	for _, p := range []string{"message", "channel_", "group_", "member_"} {
		if strings.HasPrefix(eventType, p) {
			return true
		}
	}
	return false
}

func (s *server) slackWebhook(w http.ResponseWriter, r *http.Request) {
	refuse := func(status int, code, msg string) {
		writeJSON(w, status, errorBody(code, msg))
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	ctx := r.Context()
	unauthorized := func() {
		refuse(http.StatusUnauthorized, "webhook_refused", "bad or stale signature")
	}
	src, err := s.Engine.Store.GetSource(ctx, s.Tenant, r.PathValue("source_id"))
	if errors.Is(err, store.ErrNotFound) || (err == nil && src.Kind != "slack") {
		s.Log.Debug("Slack webhook for no Slack source", "source", r.PathValue("source_id"))
		unauthorized()
		return
	}
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	var cfg struct {
		SigningSecret string `json:"signing_secret"`
	}
	_ = json.Unmarshal(src.Config, &cfg)
	if strings.TrimSpace(cfg.SigningSecret) == "" {
		s.Log.Warn("Slack webhook refused: the source has no signing_secret configured", "source", src.ID)
		unauthorized()
		return
	}
	secret, err := s.resolveRef(ctx, src.TenantID, cfg.SigningSecret)
	if err != nil || secret == "" {
		s.Log.Warn("Slack webhook refused: cannot resolve the source's signing_secret", "source", src.ID, "error", err)
		unauthorized()
		return
	}
	if !verifySlack(secret, r.Header.Get("X-Slack-Request-Timestamp"), body, r.Header.Get("X-Slack-Signature"), time.Now()) {
		unauthorized()
		return
	}
	var ev struct {
		Type      string `json:"type"`
		Challenge string `json:"challenge"`
		Event     struct {
			Type string `json:"type"`
		} `json:"event"`
	}
	if err := json.Unmarshal(body, &ev); err != nil {
		refuse(http.StatusBadRequest, "bad_request", "the body is not JSON")
		return
	}
	switch ev.Type {
	case "url_verification":
		writeJSON(w, http.StatusOK, map[string]string{"challenge": ev.Challenge})
		return
	case "event_callback":
		if slackChangeEvent(ev.Event.Type) {
			if err := s.Engine.Store.RequestSync(ctx, src.TenantID, src.ID, false); err != nil {
				// Slack retries a delivery that does not get a 2xx.
				s.Log.Warn("could not record a Slack change notice", "source", src.ID, "error", err)
				refuse(http.StatusServiceUnavailable, "unavailable", http.StatusText(http.StatusServiceUnavailable))
				return
			}
		}
	}
	w.WriteHeader(http.StatusOK)
}

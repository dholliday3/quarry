package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
)

func TestSlackSignature(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	body := []byte(`{"a":1}`)
	sig := signSlack("shh", "1700000000", body)
	if !verifySlack("shh", "1700000000", body, sig, now) {
		t.Error("good signature refused")
	}
	for name, ok := range map[string]bool{
		"body changed": verifySlack("shh", "1700000000", []byte(`{"a":2}`), sig, now),
		"wrong secret": verifySlack("other", "1700000000", body, sig, now),
		"replayed":     verifySlack("shh", "1700000000", body, sig, now.Add(301*time.Second)),
		"future":       verifySlack("shh", "1700000000", body, sig, now.Add(-301*time.Second)),
		"bad stamp":    verifySlack("shh", "nope", body, sig, now),
		"no prefix":    verifySlack("shh", "1700000000", body, sig[3:], now),
		"not hex":      verifySlack("shh", "1700000000", body, "v0=zz", now),
	} {
		if ok {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSlackWebhook(t *testing.T) {
	en := newEnv(t)
	ctx := context.Background()
	en.must(en.do("PUT", "/v1/secrets/slack_signing", en.admin, nil, map[string]any{"value": "signing-secret"}), 204, nil)
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "slack", "name": "slack",
		"config": map[string]any{"token": "env:QUARRY_SOURCE_TEST_SLACK", "signing_secret": "secret:slack_signing"}}), 201, &src)
	// Clear the request made at creation, as a finished run would.
	f, _, err := en.e.Store.BeginSync(ctx, src.ID, "test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	en.e.Store.EndSync(ctx, f, nil)

	send := func(secret, path string, stamp time.Time, body string) response {
		ts := strconv.FormatInt(stamp.Unix(), 10)
		return en.do("POST", path, "", map[string]string{
			"X-Slack-Request-Timestamp": ts,
			"X-Slack-Signature":         signSlack(secret, ts, []byte(body)),
		}, body)
	}
	path := "/v1/webhooks/slack/" + src.ID

	r := send("signing-secret", path, time.Now(), `{"type":"url_verification","challenge":"abc123"}`)
	if r.status != 200 || r.json(t)["challenge"] != "abc123" {
		t.Errorf("url_verification: %d %s", r.status, r.body)
	}
	if r := send("wrong", path, time.Now(), `{"type":"url_verification","challenge":"x"}`); r.status != 401 {
		t.Errorf("bad signature: %d", r.status)
	}
	if r := send("signing-secret", path, time.Now().Add(-10*time.Minute), `{"type":"url_verification","challenge":"x"}`); r.status != 401 {
		t.Errorf("stale signature: %d", r.status)
	}
	if r := en.do("POST", path, "", nil, `{"type":"url_verification","challenge":"x"}`); r.status != 401 {
		t.Errorf("unsigned: %d", r.status)
	}

	requested := func() bool {
		s, err := en.e.Store.GetSource(ctx, testenv.Tenant, src.ID)
		if err != nil {
			t.Fatal(err)
		}
		return s.SyncRequested
	}
	// Refused and unrelated deliveries request nothing.
	send("wrong", path, time.Now(), `{"type":"event_callback","event":{"type":"message"}}`)
	send("signing-secret", path, time.Now(), `{"type":"event_callback","event":{"type":"reaction_added"}}`)
	if requested() {
		t.Fatal("a sync was requested without a change")
	}
	r = send("signing-secret", path, time.Now(), `{"type":"event_callback","event":{"type":"message","channel":"C1"}}`)
	if r.status != 200 || !requested() {
		t.Errorf("message event: %d, requested %v", r.status, requested())
	}

	// Sources that are not Slack's, or not there, or without a secret, are
	// refused exactly as a bad signature is, so the route does not say
	// which source ids exist.
	refused := send("wrong", path, time.Now(), `{}`)
	var bare struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "slack", "name": "bare", "config": map[string]any{"token": "env:QUARRY_SOURCE_TEST_SLACK"}}), 201, &bare)
	for name, p := range map[string]string{
		"push source":       "/v1/webhooks/slack/" + en.wiki,
		"missing source":    "/v1/webhooks/slack/src_nope",
		"no signing secret": "/v1/webhooks/slack/" + bare.ID,
	} {
		if r := send("signing-secret", p, time.Now(), `{}`); r.status != refused.status || string(r.body) != string(refused.body) {
			t.Errorf("%s: %d %s, want %d %s", name, r.status, r.body, refused.status, refused.body)
		}
	}
	if refused.status != http.StatusUnauthorized {
		t.Errorf("bad signature: %d", refused.status)
	}
	// A literal signing secret stored by an older build works too.
	literal, err := en.e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "slack", Name: "literal",
		Config: json.RawMessage(`{"token": "xoxb-1", "signing_secret": "plain"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if r := send("plain", "/v1/webhooks/slack/"+literal.ID, time.Now(), `{"type":"url_verification","challenge":"c"}`); r.status != 200 {
		t.Errorf("literal secret: %d %s", r.status, r.body)
	}
}

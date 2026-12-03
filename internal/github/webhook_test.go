package github_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltbo/runnerd/internal/fleet"
	"github.com/saltbo/runnerd/internal/fleet/fleettest"
	"github.com/saltbo/runnerd/internal/github"
)

const queuedEvent = `{
  "action": "queued",
  "workflow_job": {"id": 99, "run_id": 1, "status": "queued", "labels": ["self-hosted"],
    "created_at": "2026-12-03T00:00:00Z"},
  "repository": {"name": "keel", "private": true, "owner": {"login": "saltbo"}}
}`

func post(t *testing.T, h http.Handler, body, secret string) *httptest.ResponseRecorder {
	t.Helper()
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(body))
	r := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-GitHub-Event", "workflow_job")
	r.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func newHook() (*github.Webhook, *fleet.Demand) {
	d := fleet.NewDemand([]string{"self-hosted"}, fleettest.NewClock(time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)))
	return &github.Webhook{Secret: []byte("s3cret"), OnJob: d.Observe, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}, d
}

func TestWebhook_W1_WrongSignatureRefused(t *testing.T) {
	h, d := newHook()
	w := post(t, h, queuedEvent, "not-the-secret")
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("want 401, got %d", w.Code)
	}
	if n := d.Snapshot().Queued[fleet.Repo{Owner: "saltbo", Name: "keel"}]; n != 0 {
		t.Fatalf("a refused event changed the demand: %d queued", n)
	}
}

func TestWebhook_W2_QueuedEventBecomesDemand(t *testing.T) {
	h, d := newHook()
	w := post(t, h, queuedEvent, "s3cret")
	if w.Code != http.StatusNoContent {
		t.Fatalf("want 204, got %d: %s", w.Code, w.Body)
	}
	if n := d.Snapshot().Queued[fleet.Repo{Owner: "saltbo", Name: "keel"}]; n != 1 {
		t.Fatalf("want 1 queued job for saltbo/keel, got %d", n)
	}
}

func TestWebhook_W3_PublicRepositoryLeftToHostedRunners(t *testing.T) {
	h, d := newHook()
	public := strings.Replace(queuedEvent, `"private": true`, `"private": false`, 1)
	if w := post(t, h, public, "s3cret"); w.Code != http.StatusNoContent {
		t.Fatalf("want 204, got %d", w.Code)
	}
	if n := d.Snapshot().Queued[fleet.Repo{Owner: "saltbo", Name: "keel"}]; n != 0 {
		t.Fatalf("a public repository's job became demand: %d queued", n)
	}
}

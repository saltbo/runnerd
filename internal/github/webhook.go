package github

import (
	"log/slog"
	"net/http"

	gh "github.com/google/go-github/v93/github"

	"github.com/saltbo/runnerd/internal/fleet"
)

// Webhook receives the App's workflow_job events. Every event is checked
// against the webhook secret; others are acknowledged and dropped.
type Webhook struct {
	Secret []byte
	// ServePublic admits jobs of public repositories, whose pull requests can
	// come from anyone. Without it only private repositories are served.
	ServePublic bool
	// OnJob is called with each workflow job event's job.
	OnJob func(fleet.Job)
	Log   *slog.Logger
}

func (h *Webhook) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	payload, err := gh.ValidatePayload(r, h.Secret)
	if err != nil {
		h.Log.Warn("webhook rejected", "error", err)
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	event, err := gh.ParseWebHook(gh.WebHookType(r), payload)
	if err != nil {
		http.Error(w, "unreadable event", http.StatusBadRequest)
		return
	}
	e, ok := event.(*gh.WorkflowJobEvent)
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if !e.GetRepo().GetPrivate() && !h.ServePublic {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	repo := fleet.Repo{Owner: e.GetRepo().GetOwner().GetLogin(), Name: e.GetRepo().GetName()}
	if job, ok := toJob(repo, e.GetWorkflowJob()); ok {
		h.OnJob(job)
	}
	w.WriteHeader(http.StatusNoContent)
}

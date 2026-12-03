// Package github is the fleet's adapter to GitHub: a GitHub App that registers
// just-in-time runners and reads workflow jobs in every repository it is
// installed on.
package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
	gh "github.com/google/go-github/v93/github"

	"github.com/saltbo/runnerd/internal/fleet"
)

// defaultRunnerGroup is the group every repository has.
const defaultRunnerGroup = 1

// App acts as a GitHub App across its installations.
type App struct {
	appTransport *ghinstallation.AppsTransport
	app          *gh.Client

	mu      sync.Mutex
	clients map[int64]*gh.Client // by installation id
	owners  map[string]int64     // installation id by account login
}

// NewApp authenticates as the App with its private key in PEM form.
func NewApp(appID int64, privateKeyPEM []byte) (*App, error) {
	tr, err := ghinstallation.NewAppsTransport(http.DefaultTransport, appID, privateKeyPEM)
	if err != nil {
		return nil, fmt.Errorf("reading the app's private key: %w", err)
	}
	app, err := newClient(tr)
	if err != nil {
		return nil, err
	}
	return &App{appTransport: tr, app: app, clients: map[int64]*gh.Client{}, owners: map[string]int64{}}, nil
}

// Installation is an account the App is installed on.
type Installation struct {
	ID    int64
	Owner string
}

// Installations lists the accounts the App is installed on, and remembers
// which installation serves which owner.
func (a *App) Installations(ctx context.Context) ([]Installation, error) {
	var out []Installation
	for inst, err := range a.app.Apps.ListInstallationsIter(ctx, &gh.ListOptions{PerPage: 100}) {
		if err != nil {
			return nil, fmt.Errorf("listing installations: %w", err)
		}
		if inst.GetSuspendedAt().IsZero() {
			out = append(out, Installation{ID: inst.GetID(), Owner: inst.GetAccount().GetLogin()})
		}
	}
	a.mu.Lock()
	for _, i := range out {
		a.owners[i.Owner] = i.ID
	}
	a.mu.Unlock()
	return out, nil
}

func newClient(tr http.RoundTripper) (*gh.Client, error) {
	return gh.NewClient(gh.WithHTTPClient(&http.Client{Transport: tr, Timeout: 30 * time.Second}))
}

func (a *App) client(installationID int64) (*gh.Client, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if c, ok := a.clients[installationID]; ok {
		return c, nil
	}
	c, err := newClient(ghinstallation.NewFromAppsTransport(a.appTransport, installationID))
	if err != nil {
		return nil, err
	}
	a.clients[installationID] = c
	return c, nil
}

func (a *App) clientFor(ctx context.Context, owner string) (*gh.Client, error) {
	a.mu.Lock()
	id, ok := a.owners[owner]
	a.mu.Unlock()
	if !ok {
		if _, err := a.Installations(ctx); err != nil {
			return nil, err
		}
		a.mu.Lock()
		id, ok = a.owners[owner]
		a.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("the app is not installed on %s", owner)
		}
	}
	return a.client(id)
}

// NewRunner registers a just-in-time runner for one repository.
func (a *App) NewRunner(ctx context.Context, repo fleet.Repo, name string, labels []string) (int64, string, error) {
	c, err := a.clientFor(ctx, repo.Owner)
	if err != nil {
		return 0, "", err
	}
	cfg, _, err := c.Actions.CreateRepoJITConfig(ctx, repo.Owner, repo.Name, gh.CreateJITConfigRequest{
		Name: name, RunnerGroupID: defaultRunnerGroup, Labels: labels,
	})
	if err != nil {
		return 0, "", err
	}
	return cfg.GetRunner().GetID(), cfg.GetEncodedJITConfig(), nil
}

// DeleteRunner removes a runner. One already gone is not an error.
func (a *App) DeleteRunner(ctx context.Context, repo fleet.Repo, id int64) error {
	c, err := a.clientFor(ctx, repo.Owner)
	if err != nil {
		return err
	}
	_, err = c.Actions.RemoveRunner(ctx, repo.Owner, repo.Name, id)
	var e *gh.ErrorResponse
	if errors.As(err, &e) && e.Response != nil && e.Response.StatusCode == http.StatusNotFound {
		return nil
	}
	return err
}

// RunnerBusy says whether a runner is running a job; a runner that is gone is
// not.
func (a *App) RunnerBusy(ctx context.Context, repo fleet.Repo, id int64) (bool, error) {
	c, err := a.clientFor(ctx, repo.Owner)
	if err != nil {
		return false, err
	}
	r, _, err := c.Actions.GetRunner(ctx, repo.Owner, repo.Name, id)
	var e *gh.ErrorResponse
	if errors.As(err, &e) && e.Response != nil && e.Response.StatusCode == http.StatusNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return r.GetBusy(), nil
}

// RepoInfo is a repository the App can see.
type RepoInfo struct {
	Repo     fleet.Repo
	Private  bool
	PushedAt time.Time
}

// Repos lists every repository of one installation.
func (a *App) Repos(ctx context.Context, inst Installation) ([]RepoInfo, error) {
	c, err := a.client(inst.ID)
	if err != nil {
		return nil, err
	}
	var out []RepoInfo
	for r, err := range c.Apps.ListReposIter(ctx, &gh.ListOptions{PerPage: 100}) {
		if err != nil {
			return nil, fmt.Errorf("listing repositories of %s: %w", inst.Owner, err)
		}
		if r.GetArchived() {
			continue
		}
		out = append(out, RepoInfo{
			Repo:     fleet.Repo{Owner: r.GetOwner().GetLogin(), Name: r.GetName()},
			Private:  r.GetPrivate(),
			PushedAt: r.GetPushedAt().Time,
		})
	}
	return out, nil
}

// UnfinishedJobs lists the jobs of a repository's queued and running workflow
// runs.
func (a *App) UnfinishedJobs(ctx context.Context, repo fleet.Repo) ([]fleet.Job, error) {
	c, err := a.clientFor(ctx, repo.Owner)
	if err != nil {
		return nil, err
	}
	var out []fleet.Job
	for _, status := range []string{"queued", "in_progress"} {
		for run, err := range c.Actions.ListRepositoryWorkflowRunsIter(ctx, repo.Owner, repo.Name,
			&gh.ListWorkflowRunsOptions{Status: status, ListOptions: gh.ListOptions{PerPage: 100}}) {
			if err != nil {
				return nil, fmt.Errorf("listing %s runs of %s: %w", status, repo, err)
			}
			for j, err := range c.Actions.ListWorkflowJobsIter(ctx, repo.Owner, repo.Name, run.GetID(),
				&gh.ListWorkflowJobsOptions{Filter: "latest", ListOptions: gh.ListOptions{PerPage: 100}}) {
				if err != nil {
					return nil, fmt.Errorf("listing jobs of run %d in %s: %w", run.GetID(), repo, err)
				}
				if job, ok := toJob(repo, j); ok && job.Status != fleet.JobCompleted {
					out = append(out, job)
				}
			}
		}
	}
	return out, nil
}

// toJob maps a workflow job. Jobs that wait for something other than a runner,
// such as an environment's approval, are left out.
func toJob(repo fleet.Repo, j *gh.WorkflowJob) (fleet.Job, bool) {
	var st fleet.JobStatus
	switch j.GetStatus() {
	case "queued":
		st = fleet.JobQueued
	case "in_progress":
		st = fleet.JobInProgress
	case "completed":
		st = fleet.JobCompleted
	default:
		return fleet.Job{}, false
	}
	return fleet.Job{
		ID:         j.GetID(),
		Repo:       repo,
		Labels:     j.Labels,
		Status:     st,
		RunnerName: j.GetRunnerName(),
		CreatedAt:  j.GetCreatedAt().Time,
		StartedAt:  j.GetStartedAt().Time,
	}, true
}

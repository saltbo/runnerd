package github

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/saltbo/runnerd/internal/fleet"
)

const (
	// hotEvery is how often repositories with recent activity are polled.
	hotEvery = 10 * time.Second
	// sweepEvery is how often every repository is polled.
	sweepEvery = 10 * time.Minute
	// hotFor is how long a push or an event keeps a repository hot.
	hotFor = time.Hour
)

// Poller keeps Demand true when webhook events are lost or late. Events only
// make the fleet faster; the poll is what makes it correct.
type Poller struct {
	App    *App
	Demand *fleet.Demand
	Clock  fleet.Clock
	Log    *slog.Logger
	// Polled is called after each poll, so the controller can act on it.
	Polled func()
	// ServePublic polls public repositories too; see Webhook.ServePublic.
	ServePublic bool

	mu  sync.Mutex
	hot map[fleet.Repo]time.Time // until when a repository is hot
}

// Touch makes a repository hot, as an event about it arrives.
func (p *Poller) Touch(repo fleet.Repo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hot == nil {
		p.hot = map[fleet.Repo]time.Time{}
	}
	p.hot[repo] = p.Clock.Now().Add(hotFor)
}

// Run polls until ctx ends. A full sweep runs at once and then every
// sweepEvery; hot repositories in between.
func (p *Poller) Run(ctx context.Context) {
	p.sweep(ctx)
	hot := time.NewTicker(hotEvery)
	sweep := time.NewTicker(sweepEvery)
	defer hot.Stop()
	defer sweep.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
			p.sweep(ctx)
		case <-hot.C:
			p.pollRepos(ctx, p.hotRepos())
		}
	}
}

func (p *Poller) sweep(ctx context.Context) {
	insts, err := p.App.Installations(ctx)
	if err != nil {
		p.Log.Error("poll sweep", "error", err)
		return
	}
	var all []fleet.Repo
	now := p.Clock.Now()
	for _, inst := range insts {
		repos, err := p.App.Repos(ctx, inst)
		if err != nil {
			p.Log.Error("poll sweep", "error", err)
			continue
		}
		for _, r := range repos {
			if !r.Private && !p.ServePublic {
				continue
			}
			all = append(all, r.Repo)
			if now.Sub(r.PushedAt) < hotFor {
				p.mu.Lock()
				if p.hot == nil {
					p.hot = map[fleet.Repo]time.Time{}
				}
				if until := r.PushedAt.Add(hotFor); until.After(p.hot[r.Repo]) {
					p.hot[r.Repo] = until
				}
				p.mu.Unlock()
			}
		}
	}
	p.pollRepos(ctx, all)
}

func (p *Poller) hotRepos() []fleet.Repo {
	now := p.Clock.Now()
	p.mu.Lock()
	var out []fleet.Repo
	for r, until := range p.hot {
		if now.After(until) {
			delete(p.hot, r)
			continue
		}
		out = append(out, r)
	}
	p.mu.Unlock()
	for _, r := range p.Demand.Repos() {
		if !slices.Contains(out, r) {
			out = append(out, r)
		}
	}
	return out
}

func (p *Poller) pollRepos(ctx context.Context, repos []fleet.Repo) {
	for _, r := range repos {
		asOf := p.Clock.Now()
		jobs, err := p.App.UnfinishedJobs(ctx, r)
		if err != nil {
			p.Log.Error("poll", "repo", r.String(), "error", err)
			continue
		}
		p.Demand.Replace(r, jobs, asOf)
	}
	if len(repos) > 0 && p.Polled != nil {
		p.Polled()
	}
}

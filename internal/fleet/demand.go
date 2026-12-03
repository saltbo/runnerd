package fleet

import (
	"slices"
	"strings"
	"sync"
	"time"
)

// tombstoneTTL is how long a finished job is remembered, so an event that
// arrives late cannot bring it back.
const tombstoneTTL = 30 * time.Minute

// Demand is the set of jobs the fleet serves that are queued or running. It is
// fed by webhook events and by polls of GitHub, either of which may arrive late,
// twice or not at all; a job's status only moves forward.
type Demand struct {
	labels []string
	clock  Clock

	mu   sync.Mutex
	jobs map[int64]Job
	// seen is when each job's state was last reported.
	seen map[int64]time.Time
	// done holds finished jobs until their tombstone expires.
	done map[int64]time.Time
	// active is when each repository last had a served job.
	active map[Repo]time.Time
}

// NewDemand serves jobs whose labels are all among labels.
func NewDemand(labels []string, clock Clock) *Demand {
	lower := make([]string, len(labels))
	for i, l := range labels {
		lower[i] = strings.ToLower(l)
	}
	return &Demand{labels: lower, clock: clock, jobs: map[int64]Job{}, seen: map[int64]time.Time{}, done: map[int64]time.Time{}, active: map[Repo]time.Time{}}
}

// Serves reports whether a runner of this fleet can take a job with these
// labels.
func (d *Demand) Serves(labels []string) bool {
	if len(labels) == 0 {
		return false
	}
	for _, l := range labels {
		if !slices.Contains(d.labels, strings.ToLower(l)) {
			return false
		}
	}
	return true
}

// Observe records one job's latest known state.
func (d *Demand) Observe(j Job) {
	if !d.Serves(j.Labels) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.observeLocked(j)
}

func (d *Demand) observeLocked(j Job) {
	now := d.clock.Now()
	d.active[j.Repo] = now
	if _, finished := d.done[j.ID]; finished {
		return
	}
	if j.Status == JobCompleted {
		delete(d.jobs, j.ID)
		delete(d.seen, j.ID)
		d.done[j.ID] = now
		return
	}
	d.seen[j.ID] = now
	if old, ok := d.jobs[j.ID]; ok && rank(old.Status) > rank(j.Status) {
		return
	}
	d.jobs[j.ID] = j
}

// Replace takes a poll of one repository's unfinished jobs, started at asOf, as
// the truth for that repository: a job it does not list and that nothing has
// reported since asOf no longer needs a runner. It is forgotten, not marked
// finished, since it may only be waiting, for an approval for instance.
func (d *Demand) Replace(repo Repo, unfinished []Job, asOf time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	listed := map[int64]bool{}
	for _, j := range unfinished {
		if !d.Serves(j.Labels) {
			continue
		}
		listed[j.ID] = true
		d.observeLocked(j)
	}
	for id, j := range d.jobs {
		if j.Repo == repo && !listed[id] && d.seen[id].Before(asOf) {
			delete(d.jobs, id)
			delete(d.seen, id)
		}
	}
	d.expireLocked(d.clock.Now())
}

// Repos lists the repositories that have unfinished jobs.
func (d *Demand) Repos() []Repo {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []Repo
	for _, j := range d.jobs {
		if !slices.Contains(out, j.Repo) {
			out = append(out, j.Repo)
		}
	}
	return out
}

// Snapshot is the demand at one moment.
type Snapshot struct {
	// Queued counts the jobs waiting for a runner, by repository.
	Queued map[Repo]int
	// Running holds the names of runners that have taken a job.
	Running map[string]bool
	// Active is when each repository last had a served job.
	Active map[Repo]time.Time
}

// Snapshot returns the current demand.
func (d *Demand) Snapshot() Snapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.expireLocked(d.clock.Now())
	s := Snapshot{Queued: map[Repo]int{}, Running: map[string]bool{}, Active: map[Repo]time.Time{}}
	for r, at := range d.active {
		s.Active[r] = at
	}
	for _, j := range d.jobs {
		switch j.Status {
		case JobQueued:
			s.Queued[j.Repo]++
		case JobInProgress:
			if j.RunnerName != "" {
				s.Running[j.RunnerName] = true
			}
		}
	}
	return s
}

// activeTTL bounds how long a repository's last activity is remembered.
const activeTTL = 24 * time.Hour

func (d *Demand) expireLocked(now time.Time) {
	for id, at := range d.done {
		if now.Sub(at) > tombstoneTTL {
			delete(d.done, id)
		}
	}
	for r, at := range d.active {
		if now.Sub(at) > activeTTL {
			delete(d.active, r)
		}
	}
}

func rank(s JobStatus) int {
	switch s {
	case JobQueued:
		return 1
	case JobInProgress:
		return 2
	case JobCompleted:
		return 3
	}
	return 0
}

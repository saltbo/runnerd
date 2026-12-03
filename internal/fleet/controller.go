package fleet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Policy is how many slots the fleet keeps and how long it waits for them.
type Policy struct {
	// Labels are the runner labels every runner gets; a job is served when all
	// its labels are among them.
	Labels []string
	// Warm is how many unassigned slots are kept ready.
	Warm int
	// Max bounds the number of slots, warm and assigned together.
	Max int
	// Grace is how long an assigned runner may stay without a job before the
	// fleet takes it back when nothing in its repository waits any more.
	Grace time.Duration
	// Stuck is how long a running, assigned runner may stay without a job
	// while its repository still has queued jobs, before it is replaced.
	Stuck time.Duration
	// Hot is how long after its last job a repository keeps one runner
	// registered and waiting for it, so its next job starts at once.
	Hot time.Duration
}

// Recorder receives what the controller did, for metrics.
type Recorder interface {
	Assigned(repo Repo)
	Launched()
	Retired(reason string)
	Slots(warmRunning, warmPending, assigned, busy int)
}

// Controller converges the slots on the demand. It keeps no state of its own:
// every pass reads the slots from the platform and the jobs from Demand, so a
// restart loses nothing.
type Controller struct {
	policy   Policy
	demand   *Demand
	platform Platform
	registry Registry
	clock    Clock
	names    func() string
	rec      Recorder
}

// NewController wires a controller. names returns a fresh runner name suffix.
func NewController(p Policy, d *Demand, pf Platform, rg Registry, c Clock, names func() string, rec Recorder) *Controller {
	return &Controller{policy: p, demand: d, platform: pf, registry: rg, clock: c, names: names, rec: rec}
}

// RunnerPrefix starts the name of every runner the fleet registers.
const RunnerPrefix = "runnerd-"

// Reconcile makes one pass. It returns every error it met; a failure on one
// slot does not stop the rest of the pass.
func (c *Controller) Reconcile(ctx context.Context) error {
	slots, err := c.platform.Slots(ctx)
	if err != nil {
		return fmt.Errorf("listing slots: %w", err)
	}
	now := c.clock.Now()
	snap := c.demand.Snapshot()

	var errs []error
	var warmRunning, warmPending []Slot
	idle := map[Repo][]Slot{} // assigned, without a job yet
	busy := 0
	var live []Slot
	for _, s := range slots {
		if s.Ended {
			// A slot can end without the fleet: it ran its job, failed, or was
			// stopped on the platform. Its runner never takes another job.
			errs = append(errs, c.retire(ctx, s, "ended"))
			continue
		}
		live = append(live, s)
	}
	for _, s := range live {
		switch {
		case s.State == SlotAssigned && snap.Running[s.RunnerName]:
			busy++
		case s.State == SlotAssigned:
			idle[s.Repo] = append(idle[s.Repo], s)
		case s.Running:
			warmRunning = append(warmRunning, s)
		default:
			warmPending = append(warmPending, s)
		}
	}
	total := len(live)

	hot := c.hotRepos(snap, now)
	primed := func(r Repo) int {
		if slices.Contains(hot, r) {
			return 1
		}
		return 0
	}

	// Take back assigned runners nobody needs, and replace stuck ones.
	for repo, list := range idle {
		// Oldest first: they had the longest chance to take a job.
		slices.SortFunc(list, func(a, b Slot) int { return a.AssignedAt.Compare(b.AssignedAt) })
		surplus := len(list) - snap.Queued[repo] - primed(repo)
		var keep []Slot
		for _, s := range list {
			age := now.Sub(s.AssignedAt)
			var reason string
			switch {
			case surplus > 0 && age > c.policy.Grace:
				reason = "unneeded"
			case s.Running && age > c.policy.Stuck && snap.Queued[repo] > 0:
				reason = "stuck"
			}
			if reason != "" {
				retired, err := c.retireIdle(ctx, s, reason)
				errs = append(errs, err)
				if retired {
					if reason == "unneeded" {
						surplus--
					}
					total--
					continue
				}
			}
			keep = append(keep, s)
		}
		idle[repo] = keep
	}

	// Give each repository a running slot for every queued job it has no
	// runner for. A slot is handed out only once its waiter runs, because its
	// assignment is sealed to a key the waiter makes; slots still starting
	// cover the rest and are handed out on a later pass.
	starting := len(warmPending)
	var unmet []Repo
	for _, repo := range sortedRepos(snap.Queued) {
		for need := snap.Queued[repo] - len(idle[repo]); need > 0; need-- {
			switch {
			case len(warmRunning) > 0:
				var s Slot
				s, warmRunning = warmRunning[0], warmRunning[1:]
				if err := c.assign(ctx, s, repo); err != nil {
					errs = append(errs, err)
					continue
				}
				idle[repo] = append(idle[repo], s)
			case starting > 0:
				starting--
			default:
				unmet = append(unmet, repo)
			}
		}
	}

	// Prime each hot repository that has no runner waiting beyond its queue,
	// from running warm slots only: priming never makes anyone wait.
	for _, repo := range hot {
		if len(warmRunning) == 0 {
			break
		}
		if len(idle[repo]) > snap.Queued[repo] {
			continue
		}
		var s Slot
		s, warmRunning = warmRunning[0], warmRunning[1:]
		if err := c.assign(ctx, s, repo); err != nil {
			errs = append(errs, err)
			continue
		}
		idle[repo] = append(idle[repo], s)
	}

	// A full fleet makes room for queued jobs by taking back runners beyond
	// their repository's queue, primed ones among them: a job waiting now
	// comes before one that may come.
	for _, repo := range sortedKeys(idle) {
		var keep []Slot
		for c.policy.Max-total < len(unmet) && len(idle[repo]) > snap.Queued[repo] {
			last := len(idle[repo]) - 1
			s := idle[repo][last]
			idle[repo] = idle[repo][:last]
			retired, err := c.retireIdle(ctx, s, "yielded")
			errs = append(errs, err)
			if retired {
				total--
			} else {
				keep = append(keep, s)
			}
		}
		idle[repo] = append(idle[repo], keep...)
	}

	// Launch slots for what the others cannot cover.
	for range unmet {
		if total >= c.policy.Max {
			break
		}
		if _, err := c.platform.Launch(ctx); err != nil {
			errs = append(errs, fmt.Errorf("launching a slot: %w", err))
			break
		}
		total++
		c.rec.Launched()
	}

	// Keep the warm pool at its size: running slots nobody took, and starting
	// ones no queued job waits for.
	warm := len(warmRunning) + starting
	for ; warm < c.policy.Warm && total < c.policy.Max; warm++ {
		if _, err := c.platform.Launch(ctx); err != nil {
			errs = append(errs, fmt.Errorf("launching a warm slot: %w", err))
			break
		}
		total++
		c.rec.Launched()
	}
	// Shrink it when it is larger, starting slots first: they hold no
	// capacity yet, and a running one is the faster to hand out.
	for excess := warm - c.policy.Warm; excess > 0; excess-- {
		var s Slot
		switch {
		case starting > 0:
			s, warmPending = warmPending[len(warmPending)-1], warmPending[:len(warmPending)-1]
			starting--
		case len(warmRunning) > 0:
			s, warmRunning = warmRunning[0], warmRunning[1:]
		default:
			excess = 0
			continue
		}
		errs = append(errs, c.retire(ctx, s, "surplus"))
	}

	assigned := 0
	for _, l := range idle {
		assigned += len(l)
	}
	c.rec.Slots(len(warmRunning), len(warmPending), assigned, busy)
	return errors.Join(errs...)
}

func (c *Controller) assign(ctx context.Context, s Slot, repo Repo) error {
	name := RunnerPrefix + c.names()
	id, jit, err := c.registry.NewRunner(ctx, repo, name, c.policy.Labels)
	if err != nil {
		return fmt.Errorf("registering a runner for %s: %w", repo, err)
	}
	a := Assignment{Repo: repo, RunnerName: name, RunnerID: id, JITConfig: jit, AssignedAt: c.clock.Now()}
	if err := c.platform.Assign(ctx, s.ID, a); err != nil {
		// The registration is useless without a slot to run it.
		return errors.Join(fmt.Errorf("assigning slot %s to %s: %w", s.ID, repo, err),
			c.registry.DeleteRunner(ctx, repo, id))
	}
	c.rec.Assigned(repo)
	return nil
}

// retireIdle retires an assigned slot the fleet believes idle, unless GitHub
// says its runner is running a job: the fleet's view of running jobs is
// rebuilt after a restart and can lag behind, and stopping a busy runner kills
// its job.
func (c *Controller) retireIdle(ctx context.Context, s Slot, reason string) (bool, error) {
	busy, err := c.registry.RunnerBusy(ctx, s.Repo, s.RunnerID)
	if err != nil {
		return false, fmt.Errorf("checking runner %s of %s before retiring it: %w", s.RunnerName, s.Repo, err)
	}
	if busy {
		return false, nil
	}
	return true, c.retire(ctx, s, reason)
}

func (c *Controller) retire(ctx context.Context, s Slot, reason string) error {
	var errs []error
	if err := c.platform.Retire(ctx, s.ID); err != nil {
		errs = append(errs, fmt.Errorf("retiring slot %s: %w", s.ID, err))
	}
	if s.State == SlotAssigned && s.RunnerID != 0 {
		if err := c.registry.DeleteRunner(ctx, s.Repo, s.RunnerID); err != nil {
			errs = append(errs, fmt.Errorf("removing runner %s from %s: %w", s.RunnerName, s.Repo, err))
		}
	}
	c.rec.Retired(reason)
	return errors.Join(errs...)
}

// hotRepos lists the repositories with a job within the hot period, most
// recent first.
func (c *Controller) hotRepos(snap Snapshot, now time.Time) []Repo {
	var out []Repo
	for r, at := range snap.Active {
		if now.Sub(at) < c.policy.Hot {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b Repo) int { return snap.Active[b].Compare(snap.Active[a]) })
	return out
}

func sortedRepos(m map[Repo]int) []Repo { return sortedKeys(m) }

func sortedKeys[V any](m map[Repo]V) []Repo {
	out := make([]Repo, 0, len(m))
	for r := range m {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Repo) int { return strings.Compare(a.String(), b.String()) })
	return out
}

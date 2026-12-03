// Package fleettest holds in-memory stand-ins for the fleet's ports.
package fleettest

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/saltbo/runnerd/internal/fleet"
)

// Clock is a clock that moves only when told.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

func NewClock(t time.Time) *Clock { return &Clock{now: t} }

func (c *Clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

func (c *Clock) Advance(d time.Duration) { c.mu.Lock(); c.now = c.now.Add(d); c.mu.Unlock() }

// Platform keeps slots in memory. A launched slot is pending until Place.
type Platform struct {
	mu    sync.Mutex
	clock fleet.Clock
	seq   int
	slots map[string]*fleet.Slot
	// Retired lists the ids of retired slots, in order.
	Retired []string
}

func NewPlatform(c fleet.Clock) *Platform {
	return &Platform{clock: c, slots: map[string]*fleet.Slot{}}
}

func (p *Platform) Slots(context.Context) ([]fleet.Slot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]fleet.Slot, 0, len(p.slots))
	for _, s := range p.slots {
		out = append(out, *s)
	}
	return out, nil
}

func (p *Platform) Launch(context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	id := fmt.Sprintf("slot-%d", p.seq)
	p.slots[id] = &fleet.Slot{ID: id, State: fleet.SlotWarm, CreatedAt: p.clock.Now()}
	return id, nil
}

func (p *Platform) Assign(_ context.Context, id string, a fleet.Assignment) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.slots[id]
	if !ok {
		return fmt.Errorf("no slot %s", id)
	}
	if s.State != fleet.SlotWarm {
		return fmt.Errorf("slot %s is already assigned", id)
	}
	s.State, s.Repo, s.RunnerName, s.RunnerID, s.AssignedAt = fleet.SlotAssigned, a.Repo, a.RunnerName, a.RunnerID, a.AssignedAt
	return nil
}

func (p *Platform) Retire(_ context.Context, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.slots, id)
	p.Retired = append(p.Retired, id)
	return nil
}

// PlaceAll marks every slot as placed and running.
func (p *Platform) PlaceAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.slots {
		s.Running = true
	}
}

// End stops a slot's workload the way a platform would on its own, keeping
// its assignment.
func (p *Platform) End(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s, ok := p.slots[id]; ok {
		s.Ended, s.Running = true, false
	}
}

// Finish removes a slot whose runner ran its job and exited.
func (p *Platform) Finish(id string) { p.mu.Lock(); delete(p.slots, id); p.mu.Unlock() }

// Get returns one slot.
func (p *Platform) Get(id string) (fleet.Slot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.slots[id]
	if !ok {
		return fleet.Slot{}, false
	}
	return *s, true
}

// Registry records registrations in memory.
type Registry struct {
	mu      sync.Mutex
	seq     int64
	Runners map[int64]fleet.Repo
	Labels  []string
	Deleted []int64
	// Busy marks runners that run a job.
	Busy map[int64]bool
}

func NewRegistry() *Registry {
	return &Registry{Runners: map[int64]fleet.Repo{}, Busy: map[int64]bool{}}
}

func (r *Registry) RunnerBusy(_ context.Context, _ fleet.Repo, id int64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Busy[id], nil
}

func (r *Registry) NewRunner(_ context.Context, repo fleet.Repo, name string, labels []string) (int64, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	r.Runners[r.seq] = repo
	r.Labels = labels
	return r.seq, "jit-" + name, nil
}

func (r *Registry) DeleteRunner(_ context.Context, _ fleet.Repo, id int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.Runners, id)
	r.Deleted = append(r.Deleted, id)
	return nil
}

// Recorder discards everything.
type Recorder struct{}

func (Recorder) Assigned(fleet.Repo, bool) {}
func (Recorder) Launched()                 {}
func (Recorder) Retired(string)            {}
func (Recorder) Slots(int, int, int, int)  {}

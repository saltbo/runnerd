package fleet_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/saltbo/runnerd/internal/fleet"
	"github.com/saltbo/runnerd/internal/fleet/fleettest"
)

var keel = fleet.Repo{Owner: "saltbo", Name: "keel"}

type world struct {
	t        *testing.T
	clock    *fleettest.Clock
	demand   *fleet.Demand
	platform *fleettest.Platform
	registry *fleettest.Registry
	ctrl     *fleet.Controller
	jobSeq   int64
}

func newWorld(t *testing.T) *world {
	t.Helper()
	clock := fleettest.NewClock(time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC))
	policy := fleet.Policy{
		Labels: []string{"self-hosted", "linux"},
		Warm:   2,
		Max:    4,
		Grace:  30 * time.Second,
		Stuck:  5 * time.Minute,
	}
	w := &world{t: t, clock: clock, demand: fleet.NewDemand(policy.Labels, clock),
		platform: fleettest.NewPlatform(clock), registry: fleettest.NewRegistry()}
	n := 0
	names := func() string { n++; return fmt.Sprintf("r%d", n) }
	w.ctrl = fleet.NewController(policy, w.demand, w.platform, w.registry, clock, names, fleettest.Recorder{})
	return w
}

func (w *world) reconcile() {
	w.t.Helper()
	if err := w.ctrl.Reconcile(context.Background()); err != nil {
		w.t.Fatalf("reconcile: %v", err)
	}
}

func (w *world) queue(repo fleet.Repo, labels ...string) fleet.Job {
	w.jobSeq++
	j := fleet.Job{ID: w.jobSeq, Repo: repo, Labels: labels, Status: fleet.JobQueued, CreatedAt: w.clock.Now()}
	w.demand.Observe(j)
	return j
}

func (w *world) start(j fleet.Job, runner string) {
	j.Status, j.RunnerName = fleet.JobInProgress, runner
	w.demand.Observe(j)
}

func (w *world) slots() (warm, assigned []fleet.Slot) {
	all, _ := w.platform.Slots(context.Background())
	for _, s := range all {
		if s.State == fleet.SlotWarm {
			warm = append(warm, s)
		} else {
			assigned = append(assigned, s)
		}
	}
	return warm, assigned
}

// readyWarmPool fills the warm pool and places it.
func (w *world) readyWarmPool() {
	w.reconcile()
	w.platform.PlaceAll()
}

func TestSupply_S1_QueuedJobGetsWarmRunner(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	warmBefore, _ := w.slots()

	w.queue(keel, "self-hosted")
	w.reconcile()

	_, assigned := w.slots()
	if len(assigned) != 1 || assigned[0].Repo != keel {
		t.Fatalf("want one runner for %s, got %+v", keel, assigned)
	}
	if !containsID(warmBefore, assigned[0].ID) {
		t.Fatalf("runner %s was not one of the warm ones", assigned[0].ID)
	}
	if !assigned[0].Running {
		t.Fatal("the assigned runner should already be running")
	}
}

func TestSupply_S2_NoWarmRunnerStartsNewOne(t *testing.T) {
	w := newWorld(t)
	w.ctrl = fleet.NewController(fleet.Policy{Labels: []string{"self-hosted"}, Warm: 0, Max: 4, Grace: time.Minute, Stuck: time.Minute},
		w.demand, w.platform, w.registry, w.clock, func() string { return "x" }, fleettest.Recorder{})

	w.queue(keel, "self-hosted")
	w.reconcile()

	warm, assigned := w.slots()
	if len(warm) != 1 || len(assigned) != 0 || len(w.registry.Runners) != 0 {
		t.Fatalf("want one new slot, not yet handed out nor registered, got warm=%v assigned=%v", warm, assigned)
	}

	w.platform.PlaceAll()
	w.reconcile()
	warm, assigned = w.slots()
	if len(assigned) != 1 || assigned[0].Repo != keel || len(warm) != 0 {
		t.Fatalf("once it runs, want it to be keel's runner, got warm=%v assigned=%v", warm, assigned)
	}
}

func TestSupply_S3_WarmPoolRefilled(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	w.queue(keel, "self-hosted")
	w.reconcile()

	warm, assigned := w.slots()
	if len(assigned) != 1 || len(warm) != 2 {
		t.Fatalf("want 1 assigned and 2 warm, got %d and %d", len(assigned), len(warm))
	}
}

func TestSupply_S4_StaysWithinMaximum(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	for range 6 {
		w.queue(keel, "self-hosted")
	}
	w.reconcile()
	w.reconcile()

	all, _ := w.platform.Slots(context.Background())
	if len(all) != 4 {
		t.Fatalf("want 4 runners at most, got %d", len(all))
	}

	// One finishes: its job is done and its slot gone; a new one may start.
	_, assigned := w.slots()
	j := fleet.Job{ID: 1, Repo: keel, Labels: []string{"self-hosted"}, Status: fleet.JobCompleted}
	w.demand.Observe(j)
	w.platform.Finish(assigned[0].ID)
	w.reconcile()
	all, _ = w.platform.Slots(context.Background())
	if len(all) != 4 {
		t.Fatalf("want the freed place refilled up to 4, got %d", len(all))
	}
}

func TestSupply_S5_UnservedLabelsIgnored(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	w.queue(keel, "self-hosted", "gpu")
	w.reconcile()

	if _, assigned := w.slots(); len(assigned) != 0 {
		t.Fatalf("want no runner for a gpu job, got %+v", assigned)
	}
}

func TestSupply_S6_UnneededRunnerTakenBack(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	j := w.queue(keel, "self-hosted")
	w.reconcile()
	_, assigned := w.slots()
	mine := assigned[0]

	w.start(j, "someone-else")
	w.reconcile()
	if _, ok := w.platform.Get(mine.ID); !ok {
		t.Fatal("the runner was taken back before the grace period")
	}

	w.clock.Advance(31 * time.Second)
	w.reconcile()
	if _, ok := w.platform.Get(mine.ID); ok {
		t.Fatal("the unused runner is still there after the grace period")
	}
	if !containsInt(w.registry.Deleted, mine.RunnerID) {
		t.Fatal("the unused runner was not unregistered")
	}
}

func TestSupply_S7_StuckRunnerReplaced(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	w.queue(keel, "self-hosted")
	w.reconcile()
	_, assigned := w.slots()
	stuck := assigned[0]

	w.clock.Advance(6 * time.Minute)
	w.reconcile()

	if _, ok := w.platform.Get(stuck.ID); ok {
		t.Fatal("the stuck runner was not stopped")
	}
	_, assigned = w.slots()
	if len(assigned) != 1 || assigned[0].Repo != keel || assigned[0].ID == stuck.ID {
		t.Fatalf("want a new runner for the job, got %+v", assigned)
	}
}

func TestSupply_S8_LateEventDoesNotReviveJob(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	j := fleet.Job{ID: 42, Repo: keel, Labels: []string{"self-hosted"}, Status: fleet.JobCompleted}
	w.demand.Observe(j)
	j.Status = fleet.JobQueued
	w.demand.Observe(j)
	w.reconcile()

	if _, assigned := w.slots(); len(assigned) != 0 {
		t.Fatalf("a finished job got a runner: %+v", assigned)
	}
}

func TestSupply_S9_PollCatchesMissedEvent(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	missed := fleet.Job{ID: 7, Repo: keel, Labels: []string{"self-hosted"}, Status: fleet.JobQueued}
	w.demand.Replace(keel, []fleet.Job{missed}, w.clock.Now())
	w.reconcile()

	if _, assigned := w.slots(); len(assigned) != 1 {
		t.Fatalf("want a runner for the polled job, got %+v", assigned)
	}

	// The next poll no longer lists it: it finished, so its runner may go.
	w.clock.Advance(time.Second)
	w.demand.Replace(keel, nil, w.clock.Now())
	if got := w.demand.Snapshot().Queued[keel]; got != 0 {
		t.Fatalf("want no queued job after the poll, got %d", got)
	}
}

func containsID(list []fleet.Slot, id string) bool {
	for _, s := range list {
		if s.ID == id {
			return true
		}
	}
	return false
}

func containsInt(list []int64, v int64) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func TestSupply_S9_PollDoesNotDropAnEventThatArrivedDuringIt(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	pollStarted := w.clock.Now()
	w.clock.Advance(time.Second)
	w.queue(keel, "self-hosted") // arrives while the poll is in flight
	w.demand.Replace(keel, nil, pollStarted)

	if got := w.demand.Snapshot().Queued[keel]; got != 1 {
		t.Fatalf("the poll dropped a job reported after it started: queued=%d", got)
	}
}

func hotWorld(t *testing.T) *world {
	w := newWorld(t)
	n := 0
	w.ctrl = fleet.NewController(fleet.Policy{Labels: []string{"self-hosted", "linux"}, Warm: 1, Max: 4,
		Grace: 30 * time.Second, Stuck: 5 * time.Minute, Hot: 15 * time.Minute},
		w.demand, w.platform, w.registry, w.clock, func() string { n++; return fmt.Sprintf("h%d", n) }, fleettest.Recorder{})
	return w
}

func TestSupply_S10_HotRepositoryKeepsARunnerWaiting(t *testing.T) {
	w := hotWorld(t)
	j := w.queue(keel, "self-hosted")
	j.Status = fleet.JobCompleted
	w.demand.Observe(j)

	w.readyWarmPool() // launches the warm slot and places it
	w.reconcile()     // primes it for keel

	warm, assigned := w.slots()
	if len(assigned) != 1 || assigned[0].Repo != keel || !assigned[0].Running {
		t.Fatalf("want one running runner waiting for keel, got %+v", assigned)
	}
	if len(warm) != 1 {
		t.Fatalf("want the warm pool refilled to 1, got %d", len(warm))
	}

	primed := assigned[0]
	next := w.queue(keel, "self-hosted")
	w.reconcile()
	if _, assigned = w.slots(); len(assigned) != 1 || assigned[0].ID != primed.ID {
		t.Fatalf("the primed runner should cover the next job without another assignment, got %+v", assigned)
	}
	w.start(next, primed.RunnerName)
	w.platform.PlaceAll() // the refilled warm slot is running by now
	w.reconcile()
	if _, assigned = w.slots(); len(assigned) != 2 {
		t.Fatalf("once it is busy keel gets a new waiting runner, got %d assigned", len(assigned))
	}
}

func TestSupply_S11_QuietRepositoryGivesItsRunnerBack(t *testing.T) {
	w := hotWorld(t)
	j := w.queue(keel, "self-hosted")
	j.Status = fleet.JobCompleted
	w.demand.Observe(j)
	w.readyWarmPool()
	w.reconcile()
	_, assigned := w.slots()
	primed := assigned[0]

	w.clock.Advance(16 * time.Minute)
	w.reconcile()
	if _, ok := w.platform.Get(primed.ID); ok {
		t.Fatal("the waiting runner of a quiet repository is still there")
	}
	if !containsInt(w.registry.Deleted, primed.RunnerID) {
		t.Fatal("the waiting runner was not unregistered")
	}
}

func TestSupply_S12_EndedSlotUnregistersItsRunner(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	w.queue(keel, "self-hosted")
	w.reconcile()
	_, assigned := w.slots()
	if len(assigned) != 1 {
		t.Fatalf("want one runner for keel, got %d", len(assigned))
	}
	gone := assigned[0]

	w.platform.End(gone.ID)
	w.reconcile()
	if _, ok := w.platform.Get(gone.ID); ok {
		t.Fatal("the ended slot was not retired")
	}
	if !containsInt(w.registry.Deleted, gone.RunnerID) {
		t.Fatal("the ended slot's runner is still registered")
	}
	if _, assigned = w.slots(); len(assigned) != 1 || assigned[0].ID == gone.ID {
		t.Fatalf("keel's queued job should get another runner, got %+v", assigned)
	}
}

func TestSupply_S13_WaitingRunnerYieldsToQueuedJobWhenFull(t *testing.T) {
	w := hotWorld(t)
	wordkith := fleet.Repo{Owner: "saltbo", Name: "wordkith"}
	j := w.queue(wordkith, "self-hosted")
	j.Status = fleet.JobCompleted
	w.demand.Observe(j)
	w.readyWarmPool()
	w.reconcile()
	_, assigned := w.slots()
	if len(assigned) != 1 || assigned[0].Repo != wordkith {
		t.Fatalf("want one runner primed for wordkith, got %+v", assigned)
	}
	primed := assigned[0]

	for range 4 {
		w.queue(keel, "self-hosted")
	}
	w.reconcile()
	w.platform.PlaceAll()
	w.reconcile()
	if _, ok := w.platform.Get(primed.ID); ok {
		t.Fatal("the runner primed for wordkith still holds a slot while keel's jobs wait")
	}
	if !containsInt(w.registry.Deleted, primed.RunnerID) {
		t.Fatal("the yielded runner was not unregistered")
	}
	all, _ := w.platform.Slots(context.Background())
	keelSlots := 0
	for _, s := range all {
		if s.Repo == keel {
			keelSlots++
		}
	}
	if len(all) > 4 || keelSlots != 4 {
		t.Fatalf("want all 4 slots for keel within the maximum, got %d of %d", keelSlots, len(all))
	}
}

func TestSupply_S14_BusyRunnerIsNeverStopped(t *testing.T) {
	w := newWorld(t)
	w.readyWarmPool()
	w.queue(keel, "self-hosted")
	w.reconcile()
	_, assigned := w.slots()
	busy := assigned[0]
	w.registry.Busy[busy.RunnerID] = true

	// A restarted fleet knows nothing of the running job yet.
	w.demand = fleet.NewDemand([]string{"self-hosted", "linux"}, w.clock)
	n := 100
	w.ctrl = fleet.NewController(fleet.Policy{Labels: []string{"self-hosted", "linux"}, Warm: 2, Max: 4,
		Grace: 30 * time.Second, Stuck: 5 * time.Minute},
		w.demand, w.platform, w.registry, w.clock, func() string { n++; return fmt.Sprintf("r%d", n) }, fleettest.Recorder{})
	w.queue(keel, "self-hosted") // another job, which makes the old runner look stuck too
	w.clock.Advance(10 * time.Minute)
	w.platform.PlaceAll()
	w.reconcile()
	if _, ok := w.platform.Get(busy.ID); !ok {
		t.Fatal("a runner running a job was stopped")
	}
	if containsInt(w.registry.Deleted, busy.RunnerID) {
		t.Fatal("a runner running a job was unregistered")
	}
}

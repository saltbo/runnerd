// Package fleet decides how many runners exist and which repository each one
// serves. It knows GitHub and Nomad only through the ports below.
//
// A slot is one runner on the platform: a placed workload that waits for a
// runner configuration. A warm slot has none yet; an assigned slot has a
// just-in-time configuration for one repository. A runner takes one job and
// exits, and its slot goes with it.
package fleet

import (
	"context"
	"strings"
	"time"
)

// Repo names a repository as owner/name.
type Repo struct {
	Owner string
	Name  string
}

func (r Repo) String() string { return r.Owner + "/" + r.Name }

// ParseRepo reads owner/name. It reports false for anything else.
func ParseRepo(s string) (Repo, bool) {
	owner, name, ok := strings.Cut(s, "/")
	if !ok || owner == "" || name == "" || strings.Contains(name, "/") {
		return Repo{}, false
	}
	return Repo{Owner: owner, Name: name}, true
}

// JobStatus is a workflow job's state as GitHub reports it.
type JobStatus string

const (
	JobQueued     JobStatus = "queued"
	JobInProgress JobStatus = "in_progress"
	JobCompleted  JobStatus = "completed"
)

// Job is a workflow job that asked for runners by its labels.
type Job struct {
	ID         int64
	Repo       Repo
	Labels     []string
	Status     JobStatus
	RunnerName string
	CreatedAt  time.Time
	StartedAt  time.Time
}

// SlotState says whether a slot waits for a repository or has one.
type SlotState string

const (
	SlotWarm     SlotState = "warm"
	SlotAssigned SlotState = "assigned"
)

// Slot is a runner workload on the platform.
type Slot struct {
	ID         string
	State      SlotState
	Repo       Repo
	RunnerName string
	RunnerID   int64
	CreatedAt  time.Time
	AssignedAt time.Time
	// Running is true once the platform has placed the slot and its waiter
	// runs, so an assignment reaches a runner within seconds.
	Running bool
	// Ended is true when the slot's workload stopped, for whatever reason, and
	// the platform still holds its assignment. Its runner may still be
	// registered and is unregistered when the slot is retired.
	Ended bool
}

// Assignment is what a slot needs to become a runner for one repository.
type Assignment struct {
	Repo       Repo
	RunnerName string
	RunnerID   int64
	JITConfig  string
	AssignedAt time.Time
}

// Platform runs slots. The Nomad adapter implements it.
type Platform interface {
	// Slots lists every slot that has not finished, and every ended slot whose
	// assignment has not been retired.
	Slots(ctx context.Context) ([]Slot, error)
	// Launch starts a new warm slot and returns its id.
	Launch(ctx context.Context) (string, error)
	// Assign hands a slot its runner configuration.
	Assign(ctx context.Context, slotID string, a Assignment) error
	// Retire stops a slot and forgets it.
	Retire(ctx context.Context, slotID string) error
}

// Runner is a registered runner as GitHub reports it.
type Runner struct {
	ID     int64
	Name   string
	Busy   bool
	Online bool
}

// Registry registers runners with GitHub. The GitHub adapter implements it.
type Registry interface {
	// NewRunner registers a single-use runner for repo and returns its id and
	// just-in-time configuration.
	NewRunner(ctx context.Context, repo Repo, name string, labels []string) (id int64, jitConfig string, err error)
	// DeleteRunner removes a runner that never took a job.
	DeleteRunner(ctx context.Context, repo Repo, id int64) error
	// RunnerBusy says whether a runner is running a job. A runner GitHub no
	// longer knows is not busy.
	RunnerBusy(ctx context.Context, repo Repo, id int64) (bool, error)
}

// Clock is the time source, injected so tests control it.
type Clock interface{ Now() time.Time }

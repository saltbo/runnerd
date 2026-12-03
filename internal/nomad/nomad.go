// Package nomad runs the fleet's slots as dispatched instances of a
// parameterized Nomad job. A slot's assignment lives in a Nomad Variable that
// the slot's waiter task watches, so a slot needs no route to runnerd.
package nomad

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/nomad/api"

	"github.com/saltbo/runnerd/internal/fleet"
)

// RunnerJob is the parameterized job every slot is dispatched from.
const RunnerJob = "gh-runner"

const (
	dispatchPrefix = RunnerJob + "/dispatch-"
	slotsPath      = "nomad/jobs/" + RunnerJob + "/slots/"

	itemRepo       = "repo"
	itemRunnerName = "runner_name"
	itemRunnerID   = "runner_id"
	itemAssignedAt = "assigned_at"
	// ItemJITConfig holds the runner's just-in-time configuration.
	ItemJITConfig = "jitconfig"
)

// SlotPath is the variable that holds a slot's assignment.
func SlotPath(slotID string) string {
	return slotsPath + strings.TrimPrefix(slotID, RunnerJob+"/")
}

// Platform implements fleet.Platform on Nomad.
type Platform struct {
	Client *api.Client
	// OnFailed is told once about each slot allocation that failed, with the
	// task that failed and why.
	OnFailed func(slotID, task, reason string)

	reported sync.Map // allocation id -> struct{}
}

// Slots lists the dispatched slots that have not finished, and as ended the
// slots that stopped, or were purged, while their assignment remains.
func (p *Platform) Slots(ctx context.Context) ([]fleet.Slot, error) {
	q := (&api.QueryOptions{Prefix: dispatchPrefix}).WithContext(ctx)
	jobs, _, err := p.Client.Jobs().List(q)
	if err != nil {
		return nil, fmt.Errorf("listing slots: %w", err)
	}
	allocs, _, err := p.Client.Allocations().List((&api.QueryOptions{
		Filter: fmt.Sprintf(`JobID matches "^%s"`, dispatchPrefix),
	}).WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("listing slot allocations: %w", err)
	}
	running := map[string]bool{}
	for _, a := range allocs {
		switch a.ClientStatus {
		case api.AllocClientStatusRunning:
			running[a.JobID] = true
		case api.AllocClientStatusFailed:
			if _, seen := p.reported.LoadOrStore(a.ID, struct{}{}); !seen && p.OnFailed != nil {
				task, reason := failure(a.TaskStates)
				p.OnFailed(a.JobID, task, reason)
			}
		}
	}
	vars, _, err := p.Client.Variables().PrefixList(slotsPath, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("listing slot assignments: %w", err)
	}
	assigned := map[string]bool{}
	for _, v := range vars {
		assigned[v.Path] = true
	}

	var out []fleet.Slot
	seen := map[string]bool{}
	add := func(id string, s fleet.Slot) error {
		path := SlotPath(id)
		seen[path] = true
		if !assigned[path] {
			if !s.Ended {
				out = append(out, s)
			}
			return nil
		}
		items, _, err := p.Client.Variables().GetVariableItems(path, (&api.QueryOptions{}).WithContext(ctx))
		if err != nil {
			return fmt.Errorf("reading the assignment of %s: %w", id, err)
		}
		if err := fillAssignment(&s, items); err != nil && !s.Ended {
			return fmt.Errorf("slot %s: %w", id, err)
		}
		out = append(out, s)
		return nil
	}

	var errs []error
	for _, j := range jobs {
		s := fleet.Slot{ID: j.ID, State: fleet.SlotWarm, Running: running[j.ID],
			CreatedAt: time.Unix(0, j.SubmitTime), Ended: j.Status == "dead"}
		errs = append(errs, add(j.ID, s))
	}
	// An assignment whose job is gone altogether, purged or collected.
	for path := range assigned {
		if !seen[path] {
			id := RunnerJob + "/" + strings.TrimPrefix(path, slotsPath)
			errs = append(errs, add(id, fleet.Slot{ID: id, State: fleet.SlotWarm, Ended: true}))
		}
	}
	return out, errors.Join(errs...)
}

// failure names the failed task of an allocation and its last event.
func failure(states map[string]*api.TaskState) (string, string) {
	for name, st := range states {
		if st.Failed {
			if n := len(st.Events); n > 0 {
				return name, st.Events[n-1].DisplayMessage
			}
			return name, "failed"
		}
	}
	return "", "failed"
}

func fillAssignment(s *fleet.Slot, items api.VariableItems) error {
	repo, ok := fleet.ParseRepo(items[itemRepo])
	if !ok {
		return fmt.Errorf("assignment names no repository: %q", items[itemRepo])
	}
	id, err := strconv.ParseInt(items[itemRunnerID], 10, 64)
	if err != nil {
		return fmt.Errorf("assignment has no runner id: %w", err)
	}
	at, err := time.Parse(time.RFC3339Nano, items[itemAssignedAt])
	if err != nil {
		return fmt.Errorf("assignment has no time: %w", err)
	}
	s.State, s.Repo, s.RunnerName, s.RunnerID, s.AssignedAt = fleet.SlotAssigned, repo, items[itemRunnerName], id, at
	return nil
}

// Launch dispatches a new slot.
func (p *Platform) Launch(ctx context.Context) (string, error) {
	resp, _, err := p.Client.Jobs().DispatchOpts(&api.DispatchOptions{JobID: RunnerJob},
		(&api.WriteOptions{}).WithContext(ctx))
	if err != nil {
		return "", err
	}
	return resp.DispatchedJobID, nil
}

// Assign writes a slot's assignment once; a slot is never assigned twice.
func (p *Platform) Assign(ctx context.Context, slotID string, a fleet.Assignment) error {
	v := &api.Variable{
		Path: SlotPath(slotID),
		Items: api.VariableItems{
			itemRepo:       a.Repo.String(),
			itemRunnerName: a.RunnerName,
			itemRunnerID:   strconv.FormatInt(a.RunnerID, 10),
			itemAssignedAt: a.AssignedAt.UTC().Format(time.RFC3339Nano),
			ItemJITConfig:  a.JITConfig,
		},
	}
	_, _, err := p.Client.Variables().CheckedCreate(v, (&api.WriteOptions{}).WithContext(ctx))
	return err
}

// Retire stops a slot, if it still runs, and removes its assignment.
func (p *Platform) Retire(ctx context.Context, slotID string) error {
	_, _, err := p.Client.Jobs().Deregister(slotID, true, (&api.WriteOptions{}).WithContext(ctx))
	if err != nil && !notFound(err) {
		return fmt.Errorf("stopping %s: %w", slotID, err)
	}
	if _, err := p.Client.Variables().Delete(SlotPath(slotID), (&api.WriteOptions{}).WithContext(ctx)); err != nil {
		return fmt.Errorf("forgetting %s: %w", slotID, err)
	}
	return nil
}

func notFound(err error) bool {
	var ue api.UnexpectedResponseError
	return errors.As(err, &ue) && ue.StatusCode() == http.StatusNotFound
}

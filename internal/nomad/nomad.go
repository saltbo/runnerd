// Package nomad runs the fleet's slots as dispatched instances of a
// parameterized Nomad job. A slot's assignment lives in a Nomad Variable that
// the slot's waiter task watches, so a slot needs no route to runnerd.
//
// Every slot runs as the same workload identity, the parameterized job's, so
// every slot can read every assignment. The runner configuration in it is
// therefore sealed to a key the slot's waiter makes and keeps in memory; the
// waiter leaves the public half in its own task directory, where runnerd reads
// it through the allocation file API. Only that allocation and its node can
// write there.
package nomad

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/nomad/api"
	"golang.org/x/crypto/nacl/box"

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
	// ItemSealedJITConfig holds the runner's just-in-time configuration,
	// sealed to the slot's key.
	ItemSealedJITConfig = "sealed_jitconfig"

	// WaiterTask is the slot's task that runs `runnerd slot`.
	WaiterTask = "wait"
	// KeyFile is the file in the waiter's task directory that holds the
	// slot's public key.
	KeyFile = "slot.pub"
	// keyWait bounds how long an assignment waits for a running waiter to
	// leave its key.
	keyWait = 5 * time.Second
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
			// A slot can be handed out once its waiter has started.
			if w := a.TaskStates[WaiterTask]; w != nil && w.State != "pending" {
				running[a.JobID] = true
			}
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

// Assign writes a slot's assignment once, with the runner configuration
// sealed to the slot's key; a slot is never assigned twice.
func (p *Platform) Assign(ctx context.Context, slotID string, a fleet.Assignment) error {
	key, err := p.slotKey(ctx, slotID)
	if err != nil {
		return err
	}
	sealed, err := seal(a.JITConfig, key)
	if err != nil {
		return fmt.Errorf("sealing the runner configuration for %s: %w", slotID, err)
	}
	v := &api.Variable{
		Path: SlotPath(slotID),
		Items: api.VariableItems{
			itemRepo:            a.Repo.String(),
			itemRunnerName:      a.RunnerName,
			itemRunnerID:        strconv.FormatInt(a.RunnerID, 10),
			itemAssignedAt:      a.AssignedAt.UTC().Format(time.RFC3339Nano),
			ItemSealedJITConfig: sealed,
		},
	}
	_, _, err = p.Client.Variables().CheckedCreate(v, (&api.WriteOptions{}).WithContext(ctx))
	return err
}

// slotKey reads the public key the waiter of a running slot left in its task
// directory. The waiter writes it as it starts, so a just-started slot may need
// a moment.
func (p *Platform) slotKey(ctx context.Context, slotID string) (*[32]byte, error) {
	stubs, _, err := p.Client.Jobs().Allocations(slotID, false, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("finding the allocation of %s: %w", slotID, err)
	}
	var allocID string
	for _, s := range stubs {
		if s.ClientStatus == api.AllocClientStatusRunning {
			allocID = s.ID
		}
	}
	if allocID == "" {
		return nil, fmt.Errorf("slot %s has no running allocation", slotID)
	}
	alloc, _, err := p.Client.Allocations().Info(allocID, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("reading allocation %s: %w", allocID, err)
	}
	deadline := time.Now().Add(keyWait)
	for {
		key, err := p.readKey(ctx, alloc)
		if err == nil || time.Now().After(deadline) {
			return key, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (p *Platform) readKey(ctx context.Context, alloc *api.Allocation) (*[32]byte, error) {
	r, err := p.Client.AllocFS().Cat(alloc, WaiterTask+"/local/"+KeyFile, (&api.QueryOptions{}).WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("reading the key of slot %s: %w", alloc.JobID, err)
	}
	defer func() { _ = r.Close() }()
	raw, err := io.ReadAll(io.LimitReader(r, 1024))
	if err != nil {
		return nil, fmt.Errorf("reading the key of slot %s: %w", alloc.JobID, err)
	}
	return DecodeKey(string(raw))
}

// seal encrypts a runner configuration so that only the holder of the slot's
// private key can read it.
func seal(jit string, key *[32]byte) (string, error) {
	b, err := box.SealAnonymous(nil, []byte(jit), key, rand.Reader)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

// unseal reads what seal wrote, with the slot's key pair.
func unseal(sealed string, pub, priv *[32]byte) (string, error) {
	b, err := base64.StdEncoding.DecodeString(sealed)
	if err != nil {
		return "", fmt.Errorf("reading the assignment: %w", err)
	}
	jit, ok := box.OpenAnonymous(nil, b, pub, priv)
	if !ok {
		return "", errors.New("the assignment is not sealed to this slot's key")
	}
	return string(jit), nil
}

// EncodeKey and DecodeKey write and read a slot's public key.
func EncodeKey(k *[32]byte) string { return base64.StdEncoding.EncodeToString(k[:]) }

func DecodeKey(s string) (*[32]byte, error) {
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(s))
	if err != nil || len(b) != 32 {
		return nil, fmt.Errorf("not a slot key: %q", s)
	}
	var k [32]byte
	copy(k[:], b)
	return &k, nil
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

package nomad

import (
	"context"
	"fmt"
	"time"

	"github.com/hashicorp/nomad/api"
)

// waitFor bounds one blocking query; the loop then asks again.
const waitFor = 5 * time.Minute

// WaitForAssignment blocks until the slot's assignment exists and returns its
// runner configuration. It runs inside the slot, as the slot's own workload
// identity.
func WaitForAssignment(ctx context.Context, c *api.Client, slotID string) (string, error) {
	path := SlotPath(slotID)
	var index uint64
	for {
		q := (&api.QueryOptions{WaitIndex: index, WaitTime: waitFor}).WithContext(ctx)
		v, meta, err := c.Variables().Peek(path, q)
		if err != nil {
			return "", fmt.Errorf("watching %s: %w", path, err)
		}
		if v != nil && v.Items[ItemJITConfig] != "" {
			return v.Items[ItemJITConfig], nil
		}
		if meta.LastIndex <= index {
			// The server answered without anything newer: guard against a
			// tight loop if it ever stops blocking.
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(time.Second):
			}
		}
		index = meta.LastIndex
	}
}

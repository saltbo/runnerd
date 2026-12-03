package nomad

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/nomad/api"
	"golang.org/x/crypto/nacl/box"
)

// waitFor bounds one blocking query; the loop then asks again.
const waitFor = 5 * time.Minute

// WaitForAssignment makes the slot's key, leaves its public half in keyDir,
// the waiter's task directory, and blocks until the slot's assignment exists.
// It returns the runner configuration, unsealed. It runs inside the slot, as
// the slot's workload identity.
func WaitForAssignment(ctx context.Context, c *api.Client, slotID, keyDir string) (string, error) {
	pub, priv, err := box.GenerateKey(rand.Reader)
	if err != nil {
		return "", fmt.Errorf("making the slot key: %w", err)
	}
	tmp := filepath.Join(keyDir, KeyFile+".tmp")
	if err := os.WriteFile(tmp, []byte(EncodeKey(pub)), 0o644); err != nil {
		return "", fmt.Errorf("leaving the slot key: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(keyDir, KeyFile)); err != nil {
		return "", fmt.Errorf("leaving the slot key: %w", err)
	}

	path := SlotPath(slotID)
	var index uint64
	for {
		q := (&api.QueryOptions{WaitIndex: index, WaitTime: waitFor}).WithContext(ctx)
		v, meta, err := c.Variables().Peek(path, q)
		if err != nil {
			return "", fmt.Errorf("watching %s: %w", path, err)
		}
		if v != nil && v.Items[ItemSealedJITConfig] != "" {
			return unseal(v.Items[ItemSealedJITConfig], pub, priv)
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

package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	maxAcksPerBatch = 200
	maxAckFileBytes = 256 * 1024
)

type ackFileEnvelope struct {
	DeliveryID string `json:"delivery_id"`
}

func (i *Inbox) runAckLoop(ctx context.Context) {
	ticker := time.NewTicker(i.ackInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := i.FlushAcksOnce(ctx); err != nil && ctx.Err() == nil {
				var nf EndpointNotFoundError
				if errors.As(err, &nf) {
					i.log.Info("mesh: ack endpoint not found", "url", nf.URL)
				} else {
					i.log.Warn("mesh: ack batch failed", "err", err)
				}
			}
		}
	}
}

// FlushAcksOnce scans <StateDir>/acked/*.json, posts one batched ack request to
// Neura, and removes the acked files only after the server accepts the batch.
// Corrupt or incomplete regular JSON files are logged and removed immediately.
// Symlinks and subdirectories are never followed or deleted.
func (i *Inbox) FlushAcksOnce(ctx context.Context) error {
	if i.stateDir == "" {
		return nil
	}
	stateInfo, err := os.Lstat(i.stateDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if stateInfo.Mode()&os.ModeSymlink != 0 || !stateInfo.IsDir() {
		i.log.Warn("mesh: skipping ack scan on unsafe state dir", "path", i.stateDir)
		return nil
	}

	ackedDir := filepath.Join(i.stateDir, "acked")
	ackedInfo, err := os.Lstat(ackedDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if ackedInfo.Mode()&os.ModeSymlink != 0 || !ackedInfo.IsDir() {
		i.log.Warn("mesh: skipping ack scan on unsafe acked dir", "path", ackedDir)
		return nil
	}

	entries, err := os.ReadDir(ackedDir)
	if err != nil {
		return err
	}

	acks := make([]AckItem, 0, min(len(entries), maxAcksPerBatch))
	seen := make(map[string]bool, min(len(entries), maxAcksPerBatch))
	paths := make([]string, 0, min(len(entries), maxAcksPerBatch))

	for _, ent := range entries {
		if len(paths) >= maxAcksPerBatch {
			break
		}
		if !strings.HasSuffix(ent.Name(), ".json") {
			continue
		}
		p := filepath.Join(ackedDir, ent.Name())
		data, oversized, regular := readAckRegularFile(p, maxAckFileBytes)
		if !regular {
			// Symlink, directory, or vanished file: never follow or delete.
			continue
		}
		if oversized {
			i.log.Warn("mesh: removing oversized ack file", "path", p)
			_ = os.Remove(p)
			continue
		}

		var env ackFileEnvelope
		if err := json.Unmarshal(data, &env); err != nil || strings.TrimSpace(env.DeliveryID) == "" {
			i.log.Warn("mesh: removing corrupt ack file", "path", p, "err", err)
			_ = os.Remove(p)
			continue
		}

		if !seen[env.DeliveryID] {
			seen[env.DeliveryID] = true
			acks = append(acks, AckItem{
				DeliveryID: env.DeliveryID,
				Status:     "delivered",
				Via:        "hook",
				Detail:     nil,
			})
		}
		paths = append(paths, p)
	}

	if len(acks) == 0 {
		return nil
	}
	if err := i.client.AckMeshDeliveries(ctx, acks); err != nil {
		return err
	}

	for _, p := range paths {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			i.log.Warn("mesh: failed to delete acked file", "path", p, "err", err)
		}
	}
	return nil
}

// readAckRegularFile reads a regular non-symlink file up to maxBytes.
// Returns (data, oversized, isRegular).
func readAckRegularFile(path string, maxBytes int64) ([]byte, bool, bool) {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, false, false
	}
	if info.Size() > maxBytes {
		return nil, true, true
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || !os.SameFile(info, fi) {
		return nil, false, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, false, false
	}
	if int64(len(data)) > maxBytes {
		return nil, true, true
	}
	return data, false, true
}

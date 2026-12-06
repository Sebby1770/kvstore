package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// writeFileAtomic replaces path with data so that a crash at any point
// leaves either the old file or the new one, never a torn mix: write a
// temporary file beside it, flush it to disk, rename it over the target,
// then flush the directory so the rename itself survives a power cut.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp) // no-op once renamed
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Chmod(perm); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		d.Sync() // best effort: not every platform syncs directories
		d.Close()
	}
	return nil
}

// ---- replica state on disk ----

// replicaFile holds a node's replicated objects between runs: a snapshot of
// its replica (objects + the delivery vector they reflect + the stability
// floor), written atomically whenever it changes and once more on a clean
// shutdown. A restarted node installs it, then merges its peers' snapshots
// as any new replica does: the disk brings back what this node knew, peers
// bring back what happened while it was away -- and after a full-cluster
// restart, every node's disk contributes.
const replicaFile = "replica.json"

// replicaFileVersion is bumped on incompatible format changes.
const replicaFileVersion = 1

type replicaOnDisk struct {
	Version int       `json:"version"`
	SavedAt time.Time `json:"saved_at"`
	snapshot
}

// PersistStatus describes the replica's on-disk copy.
type PersistStatus struct {
	Path            string    `json:"path"`
	Saves           uint64    `json:"saves"`
	Bytes           int       `json:"bytes"`
	SavedAt         time.Time `json:"saved_at,omitzero"`
	Restored        bool      `json:"restored"`
	RestoredFrom    string    `json:"restored_from,omitempty"` // the previous life's replica id
	RestoredObjects int       `json:"restored_objects"`
	Error           string    `json:"error,omitempty"`
}

type persister struct {
	mu      sync.Mutex // one save at a time: an older snapshot must never rename over a newer one
	path    string
	status  PersistStatus
	saved   uint64 // the generation last written
	lastTry time.Time
}

// restoreReplica installs the replica file, if there is one. A file that
// cannot be read is set aside (kept for inspection, never silently reused)
// and the node starts empty: peers' snapshots restore what they hold.
func (a *autonomy) restoreReplica() {
	p := a.persist
	b, err := os.ReadFile(p.path)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	var f replicaOnDisk
	if err == nil {
		err = json.Unmarshal(b, &f)
	}
	if err == nil && f.Version != replicaFileVersion {
		err = fmt.Errorf("format version %d, this build reads %d", f.Version, replicaFileVersion)
	}
	if err != nil {
		aside := p.path + ".unreadable"
		os.Rename(p.path, aside)
		p.status.Error = fmt.Sprintf("%s set aside as %s: %v", p.path, filepath.Base(aside), err)
		a.n.events.add("replica.disk", p.status.Error)
		return
	}
	a.cmu.Lock()
	a.installLocked(f.snapshot, "disk")
	a.cmu.Unlock()
	p.status.Restored, p.status.RestoredFrom, p.status.RestoredObjects = true, f.Replica, len(f.Deltas)
	p.status.Bytes, p.status.SavedAt = len(b), f.SavedAt
	a.n.events.add("replica.disk", fmt.Sprintf("restored %d object(s) saved %s by %s", len(f.Deltas), f.SavedAt.Format(time.RFC3339), f.Replica))
}

// saveReplica writes the replica file if the replica changed since the last
// write. force skips the rate limit (shutdown).
func (a *autonomy) saveReplica(force bool) {
	p := a.persist
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	a.cmu.Lock()
	if a.gen == p.saved || (!force && time.Since(p.lastTry) < time.Second) {
		a.cmu.Unlock()
		return
	}
	gen := a.gen
	f := replicaOnDisk{Version: replicaFileVersion, SavedAt: time.Now().UTC(), snapshot: a.snapshotLocked()}
	a.cmu.Unlock()
	p.lastTry = time.Now()
	b, err := json.Marshal(f)
	if err == nil {
		err = writeFileAtomic(p.path, b, 0o600)
	}
	a.cmu.Lock()
	defer a.cmu.Unlock()
	if err != nil {
		if p.status.Error == "" {
			a.n.events.add("replica.disk", fmt.Sprintf("saving %s: %v", p.path, err))
		}
		p.status.Error = err.Error()
		return
	}
	p.saved = gen
	p.status.Error = ""
	p.status.Saves++
	p.status.Bytes, p.status.SavedAt = len(b), f.SavedAt
}

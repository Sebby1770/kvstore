package node

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Sebby1770/kvstore/kvgw/internal/kv"
	"github.com/Sebby1770/kvstore/kvgw/netstack/simnet"
)

// counterEverywhere waits for every node to see want, failing with each
// node's view if they do not converge.
func (m *mesh) counterEverywhere(name string, want float64, nodes ...string) {
	m.t.Helper()
	var last string
	for i := 0; i < 50; i++ {
		ok := true
		last = ""
		for _, n := range nodes {
			code, body := m.do(n, "GET", "/replica/"+name, "")
			var v any
			if code == 200 {
				v = decode(m.t, body)["value"]
			}
			last += fmt.Sprintf(" %s=%v", n, v)
			if v != want {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, n := range nodes {
		_, all := m.do(n, "GET", "/replica", "")
		m.t.Logf("%s: %s", n, all)
	}
	m.t.Fatalf("counter %s did not converge to %v:%s", name, want, last)
}

// A node that restarts (same name, same address, state lost) keeps
// replicating: its new updates are not mistaken for ones peers already
// have, and its counter contributions are not swallowed by its old ones --
// whether it left gracefully or crashed and came straight back (peers then
// still hold its previous life's metadata).
func TestReplicaRestartKeepsReplicating(t *testing.T) {
	for _, how := range []string{"leave", "crash"} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMesh(t, 3)
				defer m.closeAll()
				m.leader()
				time.Sleep(3 * time.Second)
				all := []string{"n1", "n2", "n3"}
				for _, n := range all {
					if code, body := m.do(n, "POST", "/replica/counter/hits", `{"action":"add","amount":1}`); code != 200 {
						t.Fatalf("add on %s: %d %s", n, code, body)
					}
				}
				m.counterEverywhere("hits", 3, all...)

				if how == "leave" {
					m.nodes["n3"].Close()
					time.Sleep(time.Second)
				} else {
					m.nodes["n3"].Crash()
				}
				m.start("n3", m.boot, nil)
				time.Sleep(3 * time.Second) // rejoin, sync

				for _, n := range []string{"n3", "n1"} {
					if code, body := m.do(n, "POST", "/replica/counter/hits", `{"action":"add","amount":1}`); code != 200 {
						t.Fatalf("add on %s: %d %s", n, code, body)
					}
				}
				m.do("n3", "POST", "/replica/set/tags", `{"action":"add","value":"reborn"}`)
				m.counterEverywhere("hits", 5, all...)
				for _, n := range all {
					_, body := m.do(n, "GET", "/replica/tags", "")
					if v, _ := decode(t, body)["value"].([]any); len(v) != 1 {
						t.Fatalf("%s sees set %s, want [reborn]", n, body)
					}
				}
			})
		})
	}
}

// replicaStatus reads a node's /replica status block.
func (m *mesh) replicaStatus(node string) map[string]any {
	m.t.Helper()
	_, body := m.do(node, "GET", "/replica", "")
	st, _ := decode(m.t, body)["replica"].(map[string]any)
	return st
}

// writeEverywhere makes one update of every kind on every node.
func (m *mesh) writeEverywhere(round string, nodes ...string) {
	m.t.Helper()
	for _, n := range nodes {
		for _, op := range []struct{ path, body string }{
			{"/replica/counter/hits", `{"action":"add","amount":1}`},
			{"/replica/set/seen", `{"action":"add","value":"` + n + "-" + round + `"}`},
			{"/replica/mvregister/note", `{"action":"set","value":"` + n + "-" + round + `"}`},
		} {
			if code, body := m.do(n, "POST", op.path, op.body); code != 200 {
				m.t.Fatalf("%s %s: %d %s", n, op.path, code, body)
			}
		}
	}
}

// sameObjects fails unless every node reports identical objects.
func (m *mesh) sameObjects(nodes ...string) string {
	m.t.Helper()
	var first string
	for i := 0; i < 50; i++ {
		first = ""
		same := true
		for _, n := range nodes {
			_, body := m.do(n, "GET", "/replica", "")
			objs := fmt.Sprint(decode(m.t, body)["objects"])
			if first == "" {
				first = objs
			} else if objs != first {
				same = false
			}
		}
		if same {
			return first
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, n := range nodes {
		_, body := m.do(n, "GET", "/replica", "")
		m.t.Logf("%s: %s", n, body)
	}
	m.t.Fatal("replicas did not converge")
	return ""
}

// Replicated objects survive a full-cluster restart: every node shuts down
// cleanly, writing its replica to disk, and comes back as a new replica that
// restores it -- nothing to bootstrap from but the disks.
func TestReplicasSurviveFullClusterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newDurableMesh(t, 3)
		all := []string{"n1", "n2", "n3"}
		m.leader()
		time.Sleep(3 * time.Second)
		m.writeEverywhere("before", all...)
		m.counterEverywhere("hits", 3, all...)
		before := m.sameObjects(all...)
		lives := map[string]string{}
		for _, n := range all {
			lives[n] = m.replicaStatus(n)["replica"].(string)
		}

		for _, n := range all {
			m.nodes[n].Close()
		}
		time.Sleep(time.Second)
		for _, n := range all {
			m.start(n, m.boot, nil)
		}
		defer m.closeAll()
		m.leader()
		time.Sleep(3 * time.Second)

		if after := m.sameObjects(all...); after != before {
			t.Fatalf("objects changed across the restart:\nbefore %s\nafter  %s", before, after)
		}
		for _, n := range all {
			st := m.replicaStatus(n)
			p, _ := st["persist"].(map[string]any)
			if p == nil || p["restored"] != true || p["restored_from"] != lives[n] || st["replica"] == lives[n] {
				t.Fatalf("%s: replica %v, persist %v (previous life %s)", n, st["replica"], p, lives[n])
			}
		}
		// And the restored replicas keep replicating.
		m.writeEverywhere("after", all...)
		m.counterEverywhere("hits", 6, all...)
		m.sameObjects(all...)
	})
}

// A crash loses only what changed since the last periodic save: a node that
// comes back alone has its objects from disk, and its peers converge with it
// when they return.
func TestReplicaSurvivesCrashFromPeriodicSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newDurableMesh(t, 3)
		all := []string{"n1", "n2", "n3"}
		m.leader()
		time.Sleep(3 * time.Second)
		m.writeEverywhere("before", all...)
		m.counterEverywhere("hits", 3, all...)
		time.Sleep(2 * time.Second) // a save round
		for _, n := range all {
			if p, _ := m.replicaStatus(n)["persist"].(map[string]any); p == nil || p["saves"].(float64) == 0 {
				t.Fatalf("%s never saved: %v", n, p)
			}
			m.nodes[n].Crash()
		}
		time.Sleep(time.Second)

		m.start("n1", m.boot, nil) // alone: no peer to sync from
		time.Sleep(2 * time.Second)
		m.counterEverywhere("hits", 3, "n1")
		m.start("n2", m.boot, nil)
		m.start("n3", m.boot, nil)
		defer m.closeAll()
		time.Sleep(3 * time.Second)
		m.do("n2", "POST", "/replica/counter/hits", `{"action":"add","amount":10}`)
		m.counterEverywhere("hits", 13, all...)
		m.sameObjects(all...)
	})
}

// A replica file that cannot be read is set aside, not reused or deleted,
// and the node starts with an empty replica.
func TestUnreadableReplicaFileIsSetAside(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &mesh{t: t, net: simnet.New(1), kv: map[string]*memKV{"kv1": {addr: "kv1", data: map[string]kv.ReadResult{}},
			"kv2": {addr: "kv2", data: map[string]kv.ReadResult{}}, "kv3": {addr: "kv3", data: map[string]kv.ReadResult{}}},
			nodes: map[string]*Node{}, dirs: map[string]string{"n1": t.TempDir()}, boot: []string{"n1=n1:7000"}}
		path := filepath.Join(m.dirs["n1"], replicaFile)
		if err := os.WriteFile(path, []byte(`{"version":1,"deltas":[{"name":`), 0o600); err != nil {
			t.Fatal(err)
		}
		m.start("n1", m.boot, nil)
		defer m.closeAll()
		p, _ := m.replicaStatus("n1")["persist"].(map[string]any)
		if p == nil || p["restored"] != false || p["error"] == nil {
			t.Fatalf("persist status after an unreadable file: %v", p)
		}
		if _, err := os.Stat(path + ".unreadable"); err != nil {
			t.Fatalf("the unreadable file was not kept: %v", err)
		}
		if code, body := m.do("n1", "POST", "/replica/counter/fresh", `{"action":"add","amount":2}`); code != 200 {
			t.Fatalf("write after setting the file aside: %d %s", code, body)
		}
	})
}

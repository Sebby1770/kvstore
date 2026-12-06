package node

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"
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

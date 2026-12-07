package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/Sebby1770/kvstore/kvgw/netstack/wire"
	"github.com/Sebby1770/kvstore/kvgw/runtime/causal"
	"github.com/Sebby1770/kvstore/kvgw/runtime/crdt"
)

// replicaCounters reads a node's delivery-layer and replica counters.
func (m *mesh) replicaCounters(n string) (delivery, replica map[string]any) {
	m.t.Helper()
	_, body := m.do(n, "GET", "/replica", "")
	all := decode(m.t, body)
	delivery, _ = all["delivery"].(map[string]any)
	replica, _ = all["replica"].(map[string]any)
	return delivery, replica
}

// No member can write into another's replica. A datagram forged under a
// peer's replica id lacks that replica's signature and is refused -- and the
// peer's genuine message with the same sequence number still arrives (had
// the forgery been taken, it would have been discarded as a duplicate). An
// update a member signs itself but that credits another replica's counter
// is refused by every replica alike, so they stay in step.
func TestReplicationRefusesForgeries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMesh(t, 3)
		defer m.closeAll()
		m.leader()
		time.Sleep(3 * time.Second)
		all := []string{"n1", "n2", "n3"}
		if code, body := m.do("n1", "POST", "/replica/counter/hits", `{"action":"add","amount":1}`); code != 200 {
			t.Fatalf("add: %d %s", code, body)
		}
		m.counterEverywhere("hits", 1, all...)

		n1, n2, n3 := m.nodes["n1"], m.nodes["n2"], m.nodes["n3"]
		victim := n1.auto.replica
		n1.auto.cmu.Lock()
		next := n1.auto.causal.Delivered()[victim] + 1
		n1.auto.cmu.Unlock()

		// n2 forges n1's next message, raising n1's own total to 1001: the
		// content is n1's to make, so only the signature stops it.
		credit := func(who string, total int64) []byte {
			b, err := crdt.EncodeDelta(crdt.Delta{Name: "hits", Obj: &crdt.Object{Kind: crdt.KindCounter,
				C: &crdt.Counter{P: map[string]int64{who: total}}}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		payload := credit(victim, 1001)
		forged := []byte{causal.Tag, 1} // unsigned DATA
		forged = wire.AppendVarint(forged, uint64(len(victim)))
		forged = append(forged, victim...)
		forged = wire.AppendVarint(forged, next)
		forged = wire.AppendVarint(forged, 0) // no dependencies
		forged = wire.AppendVarint(forged, uint64(len(payload)))
		forged = append(forged, payload...)
		if err := n2.ep.SendRaw(n3.cfg.Advertise, forged); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if d, _ := m.replicaCounters("n3"); d["forged"] != float64(1) {
			t.Fatalf("n3 delivery counters after the forgery: %v", d)
		}
		if code, body := m.do("n1", "POST", "/replica/counter/hits", `{"action":"add","amount":1}`); code != 200 {
			t.Fatalf("add: %d %s", code, body)
		}
		m.counterEverywhere("hits", 2, all...)

		// n2 signs, under its own name, an update crediting n1 with 5000.
		n2.auto.cmu.Lock()
		_, err := n2.auto.causal.Broadcast(credit(victim, 5000))
		n2.auto.flushCausalLocked()
		n2.auto.cmu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		for _, n := range []string{"n1", "n3"} {
			if _, r := m.replicaCounters(n); r["foreign"] != float64(1) {
				t.Fatalf("%s replica counters after the foreign credit: %v", n, r)
			}
		}
		// n2's own stream carries on: its next, honest update is applied.
		if code, body := m.do("n2", "POST", "/replica/counter/hits", `{"action":"add","amount":1}`); code != 200 {
			t.Fatalf("add: %d %s", code, body)
		}
		m.counterEverywhere("hits", 3, all...)
		if d, _ := m.replicaCounters("n1"); d["signed"] != true {
			t.Fatalf("n1 does not sign: %v", d)
		}
	})
}

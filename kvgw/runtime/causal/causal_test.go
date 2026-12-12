package causal

import (
	"container/heap"
	"crypto/ed25519"
	"fmt"
	"math/rand/v2"
	"testing"
)

// net is a deterministic lossy, duplicating, reordering network.
type packet struct {
	at       int
	seq      int
	from, to string
	b        []byte
}
type pq []packet

func (q pq) Len() int { return len(q) }
func (q pq) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q pq) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *pq) Push(x any)   { *q = append(*q, x.(packet)) }
func (q *pq) Pop() any {
	o := *q
	p := o[len(o)-1]
	*q = o[:len(o)-1]
	return p
}

type cluster struct {
	t     *testing.T
	rng   *rand.Rand
	nodes map[string]*Node
	names []string
	q     pq
	now   int
	seq   int
	loss  float64
	dup   float64
	cut   map[string]bool // partitioned-off nodes (both directions)
	// per-node record of deliveries, to check order
	seen map[string]VC
	got  map[string]map[string]bool
	// each message's full causal past (what its sender had delivered): the
	// wire names only part of it, delivery must respect all of it
	past map[string]VC
}

func newCluster(t *testing.T, seed uint64, n int) *cluster {
	return newClusterOf(t, seed, n, false)
}

// newClusterOf builds n members; signed ones seal every datagram under a
// self-certifying name.
func newClusterOf(t *testing.T, seed uint64, n int, signed bool) *cluster {
	c := &cluster{t: t, rng: rand.New(rand.NewPCG(seed, 3)), nodes: map[string]*Node{}, cut: map[string]bool{},
		seen: map[string]VC{}, got: map[string]map[string]bool{}, past: map[string]VC{}}
	for i := 0; i < n; i++ {
		cfg := Config{Self: fmt.Sprintf("n%d", i), Rand: rand.New(rand.NewPCG(seed, uint64(i)))}
		if signed {
			cfg.Key = testKey(seed*100 + uint64(i))
			cfg.Self = OriginOf(cfg.Self, cfg.Key.Public().(ed25519.PublicKey))
		}
		name := cfg.Self
		c.names = append(c.names, name)
		c.nodes[name] = New(cfg)
		c.seen[name] = VC{}
		c.got[name] = map[string]bool{}
	}
	for _, nd := range c.nodes {
		nd.SetPeers(c.names)
	}
	return c
}

func (c *cluster) record(at string, d Delivery) {
	prev := c.seen[at]
	if d.Seq != prev[d.Origin]+1 {
		c.t.Fatalf("%s delivered %s#%d after %s#%d (gap or repeat)", at, d.Origin, d.Seq, d.Origin, prev[d.Origin])
	}
	id := fmt.Sprintf("%s#%d", d.Origin, d.Seq)
	for o, s := range d.Deps {
		if s > prev[o] {
			c.t.Fatalf("%s delivered %s#%d before its dependency %s#%d", at, d.Origin, d.Seq, o, s)
		}
	}
	for o, s := range c.past[id] {
		if s > prev[o] {
			c.t.Fatalf("%s delivered %s before %s#%d, which its sender had delivered", at, id, o, s)
		}
	}
	prev[d.Origin] = d.Seq
	if c.got[at][id] {
		c.t.Fatalf("%s delivered %s twice", at, id)
	}
	c.got[at][id] = true
}

func (c *cluster) flush(name string) {
	nd := c.nodes[name]
	for _, d := range nd.Deliveries() {
		c.record(name, d)
	}
	for _, o := range nd.Outbox() {
		if c.cut[name] || c.cut[o.To] || c.rng.Float64() < c.loss {
			continue
		}
		copies := 1
		if c.rng.Float64() < c.dup {
			copies = 2
		}
		for i := 0; i < copies; i++ {
			c.seq++
			heap.Push(&c.q, packet{at: c.now + 1 + c.rng.IntN(20), seq: c.seq, from: name, to: o.To, b: o.Payload})
		}
	}
}

func (c *cluster) broadcast(name string) {
	past := VC{}
	for o, s := range c.seen[name] {
		if o != name {
			past[o] = s
		}
	}
	d, err := c.nodes[name].Broadcast([]byte(fmt.Sprintf("%s says %d", name, c.seq)))
	if err != nil {
		c.t.Fatal(err)
	}
	c.past[fmt.Sprintf("%s#%d", d.Origin, d.Seq)] = past
	c.record(name, d)
	c.flush(name)
}

// step advances one time unit: deliver due packets, maybe tick.
func (c *cluster) step(tickEvery int) {
	c.now++
	for len(c.q) > 0 && c.q[0].at <= c.now {
		p := heap.Pop(&c.q).(packet)
		if err := c.nodes[p.to].Handle(p.from, p.b); err != nil {
			c.t.Fatal(err)
		}
		c.flush(p.to)
	}
	if tickEvery > 0 && c.now%tickEvery == 0 {
		for _, name := range c.names {
			c.nodes[name].Tick()
			c.flush(name)
		}
	}
}

func (c *cluster) converged(total int) bool {
	for _, name := range c.names {
		if len(c.got[name]) != total {
			return false
		}
	}
	return true
}

func TestCausalDeliveryUnderChaos(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		c := newCluster(t, seed, 5)
		c.loss, c.dup = 0.2, 0.1
		total := 0
		for i := 0; i < 400; i++ {
			if c.rng.IntN(3) == 0 {
				c.broadcast(c.names[c.rng.IntN(5)])
				total++
			}
			c.step(25)
		}
		// Heal: no more loss; anti-entropy finishes the job.
		c.loss, c.dup = 0, 0
		for i := 0; i < 2000 && !(c.converged(total) && len(c.q) == 0); i++ {
			c.step(10)
		}
		if !c.converged(total) {
			for _, n := range c.names {
				t.Logf("%s: %d of %d, %+v", n, len(c.got[n]), total, c.nodes[n].Stats())
			}
			t.Fatalf("seed %d: not converged", seed)
		}
		// Once everything is stable, the retransmission logs empty.
		for i := 0; i < 50; i++ {
			c.step(5)
		}
		for _, n := range c.names {
			st := c.nodes[n].Stats()
			if st.Logged != 0 || st.Buffered != 0 {
				t.Fatalf("seed %d: %s still holds %d logged, %d buffered", seed, n, st.Logged, st.Buffered)
			}
		}
	}
}

// A partitioned node keeps its own messages, buffers nothing it cannot
// place, and catches up -- in causal order -- when the partition heals.
func TestPartitionHeals(t *testing.T) {
	c := newCluster(t, 7, 4)
	c.cut["n3"] = true
	total := 0
	for i := 0; i < 200; i++ {
		if i%4 == 0 {
			c.broadcast(c.names[i%4])
			total++
		}
		if i%9 == 0 {
			c.broadcast("n3")
			total++
		}
		c.step(10)
	}
	if len(c.got["n3"]) == total {
		t.Fatal("the partition was not a partition")
	}
	delete(c.cut, "n3")
	for i := 0; i < 3000 && !c.converged(total); i++ {
		c.step(5)
	}
	if !c.converged(total) {
		t.Fatalf("not converged after healing: n3 has %d of %d", len(c.got["n3"]), total)
	}
}

func TestFastForward(t *testing.T) {
	a := New(Config{Self: "a"})
	a.SetPeers([]string{"a", "b"})
	b := New(Config{Self: "b"})
	b.SetPeers([]string{"a", "b"})
	var msgs [][]byte
	for i := 0; i < 3; i++ {
		a.Broadcast([]byte{byte(i)})
		for _, o := range a.Outbox() {
			msgs = append(msgs, o.Payload)
		}
	}
	// b receives only the third message, then a snapshot covering 1..2.
	b.Handle("a", msgs[2])
	if len(b.Deliveries()) != 0 {
		t.Fatal("delivered past a gap")
	}
	b.FastForward(VC{"a": 2})
	ds := b.Deliveries()
	if len(ds) != 1 || ds[0].Seq != 3 {
		t.Fatalf("after fast-forward: %+v", ds)
	}
}

func FuzzHandle(f *testing.F) {
	f.Add(encodeData(Delivery{Origin: "x", Seq: 1, Deps: VC{"y": 2}, Payload: []byte("p")}))
	f.Add(encodeDigest("x", VC{"x": 3}))
	s := signer("x", 1)
	f.Add(s.seal(encodeData(Delivery{Origin: s.cfg.Self, Seq: 1, Deps: VC{"y": 2}, Payload: []byte("p")})))
	f.Add(s.seal(encodeDigest(s.cfg.Self, VC{s.cfg.Self: 3})))
	f.Fuzz(func(t *testing.T, b []byte) {
		n := New(Config{Self: "me"})
		n.SetPeers([]string{"x", "y"})
		n.Handle("x", b)
		n.Tick()
	})
}

// ---- regressions from the hostile-input audit ----

// Messages are datagrams from cluster-key holders: a flood of invented
// origins, messages far ahead of anything delivered, or oversized ones must
// not grow state without bound.
func TestHostileTrafficBounded(t *testing.T) {
	n := New(Config{Self: "me"})
	n.SetPeers([]string{"me", "peer"})
	for i := 0; i < maxOrigins+1000; i++ {
		n.Handle("peer", encodeData(Delivery{Origin: fmt.Sprintf("ghost%d", i), Seq: 1, Payload: []byte("x")}))
	}
	if got := len(n.Delivered()); got > maxOrigins {
		t.Fatalf("tracking %d origins", got)
	}
	m := New(Config{Self: "me"})
	m.SetPeers([]string{"me", "peer"})
	for i := 0; i < 100; i++ {
		m.Handle("peer", encodeData(Delivery{Origin: "peer", Seq: uint64(1_000_000 + i), Payload: []byte("x")}))
	}
	if st := m.Stats(); st.Buffered != 0 {
		t.Fatalf("buffered %d messages far beyond the delivery window", st.Buffered)
	}
	big := encodeData(Delivery{Origin: "peer", Seq: 1, Payload: make([]byte, 4000)})
	if err := m.Handle("peer", big); err == nil || len(m.Deliveries()) != 0 {
		t.Fatal("an oversized message was accepted")
	}
	deps := VC{}
	for i := 0; i < 1000; i++ {
		deps[fmt.Sprint("d", i)] = 1
	}
	if err := m.Handle("peer", encodeData(Delivery{Origin: "peer", Seq: 1, Deps: deps})); err == nil {
		t.Fatal("a message naming 1000 dependencies was accepted")
	}
}

// ---- many origins: every member restart adds one ----

// incarnations fast-forwards nodes past k departed origins, as a cluster
// that has seen k member restarts would be.
func incarnations(k int, nodes ...*Node) {
	vc := VC{}
	for i := 0; i < k; i++ {
		vc[fmt.Sprintf("10.0.0.%d:7000#%08x", i%250, i*2654435761)] = uint64(1 + i%40)
	}
	for _, n := range nodes {
		n.FastForward(vc)
		n.AssumeStable(vc) // what the snapshot's source reported
		n.Deliveries()
	}
}

// Without the snapshot source's stability view a freshly bootstrapped
// replica would name every dependency it skipped; with it, none.
func TestAssumeStableKeepsFirstMessagesSmall(t *testing.T) {
	vc := VC{}
	for i := 0; i < 300; i++ {
		vc[fmt.Sprintf("old-%03d#cafe%04x", i, i)] = 7
	}
	cold := New(Config{Self: "new#1"})
	cold.SetPeers([]string{"peer#1"})
	cold.FastForward(vc)
	if _, err := cold.Broadcast([]byte("x")); err != ErrTooLarge {
		t.Fatalf("expected the unbounded dependency list to be refused, got %v", err)
	}
	warm := New(Config{Self: "new#1"})
	warm.SetPeers([]string{"peer#1"})
	warm.FastForward(vc)
	src := New(Config{Self: "peer#1"}) // the snapshot's source, alone: all stable
	src.FastForward(vc)
	warm.AssumeStable(src.Stable())
	d, err := warm.Broadcast([]byte("x"))
	if err != nil || len(d.Deps) != 0 {
		t.Fatalf("first message after bootstrap: %d deps, %v", len(d.Deps), err)
	}
	// The floor is never above what the node itself has delivered.
	warm.AssumeStable(VC{"old-000#cafe0000": 99, "never-seen": 5})
	if st := warm.Stable(); st["old-000#cafe0000"] != 7 || st["never-seen"] != 0 {
		t.Fatalf("floor exceeded delivery: %v", st)
	}
}

// However many origins a node has seen, every datagram it sends fits the
// transport, and the digests cover every origin within a rotation.
func TestDatagramsStayBoundedAsOriginsAccumulate(t *testing.T) {
	a := New(Config{Self: "a#1"})
	b := New(Config{Self: "b#1"})
	a.SetPeers([]string{"b#1"})
	b.SetPeers([]string{"a#1"})
	incarnations(600, a, b)

	// Both have everything: digests settle that, and messages then name
	// almost nothing.
	covered := map[string]bool{}
	for i := 0; i < 40; i++ {
		a.Tick()
		for _, o := range a.Outbox() {
			if len(o.Payload) > a.cfg.MaxDatagram {
				t.Fatalf("digest of %d bytes", len(o.Payload))
			}
			_, vc, err := decodeDigest(o.Payload)
			if err != nil {
				t.Fatal(err)
			}
			for k := range vc {
				covered[k] = true
			}
			b.Handle("a#1", o.Payload)
		}
		for _, o := range b.Outbox() {
			a.Handle("b#1", o.Payload)
		}
		b.Tick()
		for _, o := range b.Outbox() {
			a.Handle("b#1", o.Payload)
		}
		a.Outbox()
	}
	if len(covered) != 600 {
		t.Fatalf("40 digests covered %d of 600 origins", len(covered))
	}
	d, err := a.Broadcast(make([]byte, a.cfg.MaxPayload))
	if err != nil {
		t.Fatalf("a full-size message no longer fits: %v", err)
	}
	if len(d.Deps) != 0 {
		t.Fatalf("a message names %d dependencies every member already has", len(d.Deps))
	}
	for _, o := range a.Outbox() {
		if len(o.Payload) > a.cfg.MaxDatagram {
			t.Fatalf("data datagram of %d bytes", len(o.Payload))
		}
	}
}

// A gap in an origin that rotation reaches only later is still repaired --
// and an origin a node waits on goes first.
func TestRotationRepairsEveryOrigin(t *testing.T) {
	a := New(Config{Self: "a#1"})
	b := New(Config{Self: "b#1"})
	z := New(Config{Self: "zz#1"})
	a.SetPeers([]string{"b#1", "zz#1"})
	b.SetPeers([]string{"a#1", "zz#1"})
	z.SetPeers([]string{"a#1", "b#1"})
	incarnations(400, a, b, z)
	var toA, toB [][]byte
	for i := 0; i < 5; i++ {
		z.Broadcast([]byte{byte(i)})
		for _, o := range z.Outbox() {
			if o.To == "a#1" {
				toA = append(toA, o.Payload)
			} else {
				toB = append(toB, o.Payload)
			}
		}
	}
	for _, p := range toA {
		a.Handle("zz#1", p) // a has them all
	}
	b.Handle("zz#1", toB[4]) // b only the last: it waits on zz
	a.Deliveries()
	b.Deliveries()
	if vc := b.digest(); vc["zz#1"] != 0 {
		t.Fatal("b's digest leaves out the origin it is waiting on")
	} else if _, ok := vc["zz#1"]; !ok {
		t.Fatal("b's digest leaves out the origin it is waiting on")
	}
	for i := 0; i < 60 && b.Delivered()["zz#1"] < 5; i++ {
		b.Tick()
		for _, o := range b.Outbox() {
			if o.To == "a#1" {
				a.Handle("b#1", o.Payload)
			}
		}
		for _, o := range a.Outbox() {
			if o.To == "b#1" {
				b.Handle("a#1", o.Payload)
			}
		}
		for _, o := range b.Outbox() {
			if o.To == "a#1" {
				a.Handle("b#1", o.Payload)
			}
		}
		for _, o := range a.Outbox() {
			if o.To == "b#1" {
				b.Handle("a#1", o.Payload)
			}
		}
	}
	if got := b.Delivered()["zz#1"]; got != 5 {
		t.Fatalf("b has %d of zz's 5 messages", got)
	}
}

// A member that restarts under a new name is a new origin: its messages are
// delivered, while the same name would have them all discarded as old.
func TestRestartNeedsANewName(t *testing.T) {
	run := func(reborn string) uint64 {
		a := New(Config{Self: "a"})
		b := New(Config{Self: "b#1"})
		a.SetPeers([]string{"b#1"})
		b.SetPeers([]string{"a"})
		for i := 0; i < 3; i++ {
			b.Broadcast([]byte("before"))
		}
		for _, o := range b.Outbox() {
			a.Handle("b#1", o.Payload)
		}
		a.Deliveries()
		// b loses its state and comes back; it bootstraps from a's snapshot.
		b2 := New(Config{Self: reborn})
		a.SetPeers([]string{reborn})
		b2.SetPeers([]string{"a"})
		b2.FastForward(a.Delivered())
		b2.Broadcast([]byte("after"))
		for _, o := range b2.Outbox() {
			a.Handle(reborn, o.Payload)
		}
		var got uint64
		for _, d := range a.Deliveries() {
			if string(d.Payload) == "after" {
				got++
			}
		}
		return got
	}
	if got := run("b#1"); got != 0 {
		t.Fatalf("the hazard this guards against is gone? delivered %d", got)
	}
	if got := run("b#2"); got != 1 {
		t.Fatalf("a restarted member's message under a new name: delivered %d, want 1", got)
	}
}

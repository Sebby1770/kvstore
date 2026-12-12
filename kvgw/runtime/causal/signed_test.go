package causal

import (
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// testKey is a deterministic signing key.
func testKey(seed uint64) ed25519.PrivateKey {
	var b [ed25519.SeedSize]byte
	binary.LittleEndian.PutUint64(b[:], seed+1)
	return ed25519.NewKeyFromSeed(b[:])
}

// signer is a node that seals what it sends, named prefix#<key digest>.
func signer(prefix string, seed uint64) *Node {
	k := testKey(seed)
	return New(Config{Self: OriginOf(prefix, k.Public().(ed25519.PublicKey)), Key: k})
}

func TestOriginOfCertifiesItsKey(t *testing.T) {
	k := testKey(1)
	name := OriginOf("10.0.0.1:7000", k.Public().(ed25519.PublicKey))
	if !strings.HasPrefix(name, "10.0.0.1:7000#") || len(name) != len("10.0.0.1:7000#")+certHexLen {
		t.Fatalf("name %q", name)
	}
	if certified(name) == nil {
		t.Fatal("OriginOf's name does not certify itself")
	}
	for _, legacy := range []string{"n1", "10.0.0.1:7000", "10.0.0.1:7000#0123456789ab", strings.ToUpper(name)} {
		if certified(legacy) != nil {
			t.Fatalf("%q treated as self-certifying", legacy)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("a key that its name does not certify was accepted")
		}
	}()
	New(Config{Self: OriginOf("x", testKey(2).Public().(ed25519.PublicKey)), Key: k})
}

// Signed members deliver exactly as unsigned ones do through loss,
// duplication, reordering and anti-entropy repair -- and nothing honest is
// ever refused.
func TestSignedDeliveryUnderChaos(t *testing.T) {
	for seed := uint64(1); seed <= 4; seed++ {
		c := newClusterOf(t, seed, 4, true)
		c.loss, c.dup = 0.2, 0.1
		total := 0
		for i := 0; i < 300; i++ {
			if c.rng.IntN(3) == 0 {
				c.broadcast(c.names[c.rng.IntN(4)])
				total++
			}
			c.step(25)
		}
		c.loss, c.dup = 0, 0
		for i := 0; i < 2000 && !(c.converged(total) && len(c.q) == 0); i++ {
			c.step(10)
		}
		if !c.converged(total) {
			t.Fatalf("seed %d: not converged", seed)
		}
		for _, n := range c.names {
			st := c.nodes[n].Stats()
			if st.Forged != 0 || st.Unsigned != 0 || !st.Signed {
				t.Fatalf("seed %d: %s %+v", seed, n, st)
			}
		}
	}
}

// A message that reaches a member only through a third party's
// anti-entropy push still carries, and passes, its origin's signature.
func TestRelayedMessagesKeepTheirSignature(t *testing.T) {
	a, b, c := signer("a", 1), signer("b", 2), signer("c", 3)
	all := []*Node{a, b, c}
	for _, n := range all {
		n.SetPeers([]string{a.cfg.Self, b.cfg.Self, c.cfg.Self})
	}
	for i := 0; i < 3; i++ {
		a.Broadcast([]byte{byte(i)})
	}
	for _, o := range a.Outbox() {
		if o.To == b.cfg.Self { // c never hears from a directly
			b.Handle(a.cfg.Self, o.Payload)
		}
	}
	b.Deliveries()
	// a is gone; b and c gossip (c learns of a's origin from b's digests).
	for i := 0; i < 40 && c.Delivered()[a.cfg.Self] < 3; i++ {
		b.Tick()
		c.Tick()
		for moved := true; moved; {
			moved = false
			for _, o := range c.Outbox() {
				if o.To == b.cfg.Self {
					b.Handle(c.cfg.Self, o.Payload)
					moved = true
				}
			}
			for _, o := range b.Outbox() {
				if o.To == c.cfg.Self {
					if err := c.Handle(b.cfg.Self, o.Payload); err != nil {
						t.Fatalf("relayed datagram refused: %v", err)
					}
					moved = true
				}
			}
		}
	}
	if got := c.Delivered()[a.cfg.Self]; got != 3 {
		t.Fatalf("c has %d of a's 3 messages", got)
	}
	if st := c.Stats(); st.Forged != 0 {
		t.Fatalf("c refused relayed messages: %+v", st)
	}
}

// What a member cannot do to another's origin: write under it unsigned, sign
// for it with its own key, alter a genuine message, or speak for it in a
// digest. And the forged sequence number it tried first does not cost the
// victim its genuine message.
func TestForgeriesRefused(t *testing.T) {
	a, b, mallory := signer("a", 1), signer("b", 2), signer("m", 3)
	for _, n := range []*Node{a, b, mallory} {
		n.SetPeers([]string{a.cfg.Self, b.cfg.Self, mallory.cfg.Self})
	}
	victim := a.cfg.Self
	bogus := Delivery{Origin: victim, Seq: 1, Payload: []byte("forged")}

	// Mallory's key under a's name: the key does not match the digest.
	wrongKey := mallory.seal(encodeData(bogus))
	// Unsigned under a self-certifying name: a downgrade.
	unsigned := encodeData(bogus)
	// A genuine message, altered in flight.
	a.Broadcast([]byte("genuine"))
	genuine := a.Outbox()[0].Payload
	altered := append([]byte(nil), genuine...)
	i := strings.Index(string(altered), "genuine")
	altered[i] = 'G'
	// A digest claiming a has delivered everything (it would let b collect
	// messages others still need).
	fakeDigest := mallory.seal(encodeDigest(victim, VC{mallory.cfg.Self: 1 << 40}))
	// A signature bound to no key: a sealed datagram under a legacy name.
	legacy := mallory.seal(encodeData(Delivery{Origin: "legacy", Seq: 1, Payload: []byte("x")}))

	for name, dg := range map[string][]byte{"wrong key": wrongKey, "unsigned": unsigned, "altered": altered,
		"digest": fakeDigest, "legacy name": legacy} {
		if err := b.Handle(mallory.cfg.Self, dg); !errors.Is(err, ErrForged) {
			t.Errorf("%s: %v, want ErrForged", name, err)
		}
	}
	if len(b.Deliveries()) != 0 {
		t.Fatal("a forgery was delivered")
	}
	if st := b.Stats(); st.Forged != 5 {
		t.Fatalf("forged %d, want 5", st.Forged)
	}
	if err := b.Handle(victim, genuine); err != nil {
		t.Fatal(err)
	}
	ds := b.Deliveries()
	if len(ds) != 1 || string(ds[0].Payload) != "genuine" {
		t.Fatalf("the genuine message after the forgeries: %+v", ds)
	}
	if err := b.Handle(victim, genuine[:10]); err == nil {
		t.Fatal("a truncated sealed datagram was accepted")
	}
}

// By default a signed member still hears members that predate signatures;
// RequireSigned refuses them.
func TestRequireSigned(t *testing.T) {
	old := New(Config{Self: "old"})
	old.SetPeers([]string{"new"})
	old.Broadcast([]byte("x"))
	dg := old.Outbox()[0].Payload
	lenient, strict := signer("new", 1), New(Config{Self: "s", RequireSigned: true})
	if err := lenient.Handle("old", dg); err != nil {
		t.Fatal(err)
	}
	if st := lenient.Stats(); st.Unsigned != 1 || st.Delivered != 1 {
		t.Fatalf("lenient: %+v", st)
	}
	if err := strict.Handle("old", dg); !errors.Is(err, ErrForged) {
		t.Fatalf("strict: %v", err)
	}
	s := signer("ok", 9)
	s.SetPeers([]string{"s"})
	s.Broadcast([]byte("y"))
	if err := strict.Handle(s.cfg.Self, s.Outbox()[0].Payload); err != nil || strict.Stats().Delivered != 1 {
		t.Fatalf("strict refused a signed message: %v", err)
	}
}

// With signatures and full-length self-certifying names, every datagram
// still fits, a full-size payload included, however many origins pile up.
func TestSignedDatagramsStayBounded(t *testing.T) {
	a, b := signer("10.0.0.1:7000", 1), signer("10.0.0.2:7000", 2)
	a.SetPeers([]string{b.cfg.Self})
	b.SetPeers([]string{a.cfg.Self})
	vc := VC{}
	for i := 0; i < 600; i++ {
		vc[OriginOf(fmt.Sprintf("10.0.%d.%d:7000", i/250, i%250), testKey(uint64(1000+i)).Public().(ed25519.PublicKey))] = 3
	}
	for _, n := range []*Node{a, b} {
		n.FastForward(vc)
		n.AssumeStable(vc)
	}
	covered := map[string]bool{}
	for i := 0; i < 80; i++ {
		a.Tick()
		for _, o := range a.Outbox() {
			if len(o.Payload) > a.cfg.MaxDatagram {
				t.Fatalf("digest of %d bytes", len(o.Payload))
			}
			body, _ := unseal(o.Payload)
			_, got, err := decodeDigest(body)
			if err != nil {
				t.Fatal(err)
			}
			for k := range got {
				covered[k] = true
			}
			if err := b.Handle(a.cfg.Self, o.Payload); err != nil {
				t.Fatal(err)
			}
		}
		b.Outbox()
	}
	if len(covered) != 600 {
		t.Fatalf("80 digests covered %d of 600 origins", len(covered))
	}
	// One unstable dependency, as after a concurrent write elsewhere.
	other := signer("10.0.0.3:7000", 3)
	other.Broadcast([]byte("w"))
	a.SetPeers([]string{b.cfg.Self, other.cfg.Self})
	other.SetPeers([]string{a.cfg.Self})
	other.Broadcast([]byte("w"))
	for _, o := range other.Outbox() {
		a.Handle(other.cfg.Self, o.Payload)
	}
	d, err := a.Broadcast(make([]byte, a.cfg.MaxPayload))
	if err != nil {
		t.Fatalf("a full-size signed message no longer fits: %v", err)
	}
	for _, o := range a.Outbox() {
		if len(o.Payload) > a.cfg.MaxDatagram {
			t.Fatalf("data datagram of %d bytes (%d deps)", len(o.Payload), len(d.Deps))
		}
	}
}

// ---- regressions from the 2.3 review ----

// A member cannot mint an origin whose name crowds every other origin out
// of digests: names past maxName are refused on the wire.
func TestLongOriginNamesRefused(t *testing.T) {
	k := testKey(77)
	long := OriginOf(strings.Repeat("0", 1100), k.Public().(ed25519.PublicKey))
	m := &Node{cfg: Config{Self: long, Key: k}, pub: k.Public().(ed25519.PublicKey)} // New refuses the name
	dg := m.seal(encodeData(Delivery{Origin: long, Seq: 1, Payload: []byte("x")}))
	b := signer("b", 2)
	if err := b.Handle(long, dg); err == nil || b.Stats().Malformed != 1 {
		t.Fatalf("a %d-byte origin name was accepted: %v", len(long), err)
	}
	dep := encodeData(Delivery{Origin: "legacy", Seq: 1, Deps: VC{strings.Repeat("d", maxName+1): 1}})
	if err := b.Handle("legacy", dep); err == nil {
		t.Fatal("an over-long dependency name was accepted")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("New accepted a name peers would refuse")
		}
	}()
	New(Config{Self: long, Key: k})
}

// Messages that can never be delivered (a member parks seq 2 under many
// fresh origins of its own) fill every node's buffer with origins it waits
// on forever. They must not crowd honest origins out of digests: a message
// lost on the way to one member is still repaired.
func TestParkedMessagesDoNotStallRepair(t *testing.T) {
	a, b, c := signer("10.0.0.1:7000", 1), signer("10.0.0.2:7000", 2), signer("10.0.0.3:7000", 3)
	all := []*Node{a, b, c}
	byName := map[string]*Node{}
	var names []string
	for _, n := range all {
		names = append(names, n.cfg.Self)
		byName[n.cfg.Self] = n
	}
	for _, n := range all {
		n.SetPeers(names)
	}
	for i := 0; i < 300; i++ {
		k := testKey(uint64(5000 + i))
		name := OriginOf(fmt.Sprintf("10.9.%d.%d:7000", i/250, i%250), k.Public().(ed25519.PublicKey))
		m := &Node{cfg: Config{Self: name, Key: k}, pub: k.Public().(ed25519.PublicKey)}
		dg := m.seal(encodeData(Delivery{Origin: name, Seq: 2, Payload: []byte("parked")}))
		for _, n := range all {
			if err := n.Handle(name, dg); err != nil {
				t.Fatal(err)
			}
		}
	}
	a.Broadcast([]byte("tail"))
	for _, o := range a.Outbox() {
		if o.To == b.cfg.Self { // c loses it
			b.Handle(a.cfg.Self, o.Payload)
		}
	}
	for i := 0; i < 100 && c.Delivered()[a.cfg.Self] < 1; i++ {
		for _, n := range all {
			n.Tick()
		}
		for moved := true; moved; {
			moved = false
			for _, n := range all {
				for _, o := range n.Outbox() {
					if len(o.Payload) > n.cfg.MaxDatagram {
						t.Fatalf("datagram of %d bytes", len(o.Payload))
					}
					byName[o.To].Handle(n.cfg.Self, o.Payload)
					moved = true
				}
			}
		}
	}
	if got := c.Delivered()[a.cfg.Self]; got != 1 {
		t.Fatalf("c has %d of a's 1 message with 300 parked origins (buffered %d)", got, c.Stats().Buffered)
	}
}

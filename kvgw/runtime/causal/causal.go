// Package causal is causal broadcast over an unreliable, unordered network
// (sans-IO). Messages are sent once, eagerly, as datagrams that may be
// lost, duplicated or reordered; the receiver buffers anything that arrives
// before its causal predecessors and delivers every message exactly once,
// after everything it depends on. Lost messages are repaired by
// anti-entropy: members periodically swap digests (vector clocks) and push
// each other what is missing. Nothing is ever coordinated -- no sequencer,
// no leader, no lock.
//
// This is the delivery layer conflict-free replicated data types need
// (package crdt): with causal delivery, delta mutations from many replicas
// can be applied in whatever order the network produces and still converge
// to one state.
//
// Retransmission buffers are bounded by causal stability, tracked with a
// matrix clock (package vtime): once every member is known to have a
// message, it is dropped from the log.
//
// Every datagram fits the transport's limit however many origins the
// cluster has seen (a restarted member is a new origin -- see Config.Self):
// a message names only the dependencies that changed since its origin's
// previous message (or that some member may still lack), and a digest
// carries as many origins as fit, rotating through the rest, with the ones
// this node is waiting on first.
package causal

import (
	"errors"
	"math/rand/v2"
	"sort"

	"github.com/Sebby1770/kvstore/kvgw/netstack/wire"
	"github.com/Sebby1770/kvstore/kvgw/runtime/vtime"
)

// Tag is the first byte of every causal-broadcast datagram.
const Tag = 0xC5

const (
	msgData   = 1
	msgDigest = 2
)

// Config configures a Node.
type Config struct {
	// Self names this node's origin. It must never be reused once the node
	// has broadcast anything: a member that loses its state and comes back
	// under the same name would restart its sequence at 1, and every peer
	// would discard its new messages as ones it already has. Drivers give
	// each incarnation of a process its own name.
	Self string
	Rand *rand.Rand
	// MaxBuffer bounds out-of-order messages held for missing predecessors
	// (default 4096); beyond it new arrivals are dropped and anti-entropy
	// fetches them again later.
	MaxBuffer int
	// RepairBatch bounds messages pushed in answer to one digest (64).
	RepairBatch int
	// MaxPayload bounds a message's payload (default 1000 bytes: one
	// datagram with room for the header).
	MaxPayload int
	// MaxDatagram bounds an encoded datagram, header and dependencies
	// included (default 1200 bytes, under the transport's raw-payload limit).
	MaxDatagram int
}

// VC is a vector clock: origin -> highest sequence.
type VC map[string]uint64

// Delivery is one message handed to the application.
type Delivery struct {
	Origin string
	Seq    uint64
	// Deps is what the origin had delivered when it sent this, less what
	// its previous message already required (delivering Seq-1 first
	// implies those) and less what every member was known to have.
	Deps    VC
	Payload []byte
}

// Outgoing is a datagram for the driver to send.
type Outgoing struct {
	To      string
	Payload []byte
}

// Stats counts delivery-layer activity.
type Stats struct {
	Broadcast  uint64 `json:"broadcast"`
	Delivered  uint64 `json:"delivered"`
	Duplicates uint64 `json:"duplicates"`
	Buffered   int    `json:"buffered"` // waiting for predecessors now
	Overflow   uint64 `json:"overflow"` // dropped for a full buffer
	Repaired   uint64 `json:"repaired"` // messages pushed by anti-entropy
	Logged     int    `json:"logged"`   // retained for repair now
	Collected  uint64 `json:"collected"`
	Malformed  uint64 `json:"malformed"`
	Origins    int    `json:"origins"` // origins tracked now
}

type key struct {
	origin string
	seq    uint64
}

// Node is one member's causal-broadcast state machine.
type Node struct {
	cfg       Config
	seq       uint64
	sentDeps  VC     // delivered vector covered by this node's last message
	floor     VC     // every member was known (to a snapshot's source) to have this
	cursor    string // digest rotation: origins after this one come next
	delivered VC
	buffer    map[string]map[uint64]*Delivery
	nbuf      int
	log       map[string]map[uint64][]byte // encoded DATA, kept until stable
	nlog      int
	matrix    *vtime.Matrix
	peers     []string
	out       []Outgoing
	ready     []Delivery
	stats     Stats
}

// ErrTooLarge reports a payload that will not fit one datagram.
var ErrTooLarge = errors.New("causal: payload too large for one datagram")

// New starts a node.
func New(cfg Config) *Node {
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(1, 2))
	}
	if cfg.MaxBuffer <= 0 {
		cfg.MaxBuffer = 4096
	}
	if cfg.RepairBatch <= 0 {
		cfg.RepairBatch = 64
	}
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = 1000
	}
	if cfg.MaxDatagram <= 0 {
		cfg.MaxDatagram = 1200
	}
	return &Node{cfg: cfg, delivered: VC{}, floor: VC{}, buffer: map[string]map[uint64]*Delivery{},
		log: map[string]map[uint64][]byte{}, matrix: vtime.NewMatrix(cfg.Self)}
}

// SetPeers sets the other members (the driver feeds it from membership).
// Departed members stop holding garbage collection back.
func (n *Node) SetPeers(peers []string) {
	var ps []string
	for _, p := range peers {
		if p != n.cfg.Self {
			ps = append(ps, p)
		}
	}
	sort.Strings(ps)
	n.peers = ps
	n.matrix.SetMembers(ps)
}

// Peers is the current peer list.
func (n *Node) Peers() []string { return append([]string(nil), n.peers...) }

// Delivered is this node's vector clock (a copy).
func (n *Node) Delivered() VC {
	out := VC{}
	for k, v := range n.delivered {
		out[k] = v
	}
	return out
}

// Broadcast sends payload to every member. It is delivered locally at once
// and the delivery returned (it does not appear in Deliveries).
func (n *Node) Broadcast(payload []byte) (Delivery, error) {
	if len(payload) > n.cfg.MaxPayload {
		return Delivery{}, ErrTooLarge
	}
	d := Delivery{Origin: n.cfg.Self, Seq: n.seq + 1, Deps: n.newDeps(), Payload: append([]byte(nil), payload...)}
	enc := encodeData(d)
	if len(enc) > n.cfg.MaxDatagram {
		// Only a burst of concurrent writers across a large cluster names
		// this many unstable dependencies; once digests spread, it shrinks.
		return Delivery{}, ErrTooLarge
	}
	n.seq++
	n.sentDeps = n.Delivered()
	delete(n.sentDeps, n.cfg.Self)
	n.retain(d.Origin, d.Seq, enc)
	n.delivered[n.cfg.Self] = n.seq
	n.matrix.Observe(n.cfg.Self, n.cfg.Self, n.seq)
	for _, p := range n.peers {
		n.out = append(n.out, Outgoing{To: p, Payload: enc})
	}
	n.stats.Broadcast++
	return d, nil
}

// newDeps is what a new message must name. A receiver delivers it only after
// this node's previous message, and so after everything that one named;
// what has not advanced since needs no mention. Nor does what every member
// is known to have delivered already: a member that joins later installs a
// snapshot that includes it.
func (n *Node) newDeps() VC {
	deps := VC{}
	for o, s := range n.delivered {
		if o == n.cfg.Self || s <= n.sentDeps[o] || s <= n.stable(o) {
			continue
		}
		deps[o] = s
	}
	return deps
}

// stable is how far every member is known to have delivered origin's
// messages: from the matrix clock, or from a snapshot source's view.
func (n *Node) stable(origin string) uint64 {
	return max(n.matrix.Stable(origin), n.floor[origin])
}

// Stable reports, per origin, how far every member is known to have
// delivered -- for a snapshot, so that the replica installing it knows which
// dependencies its own messages need not name.
func (n *Node) Stable() VC {
	out := VC{}
	for o := range n.delivered {
		if s := n.stable(o); s > 0 {
			out[o] = s
		}
	}
	return out
}

// AssumeStable records a snapshot source's Stable view. A replica that has
// just installed a snapshot knows nothing yet of what its peers have
// delivered; without this, its first message would name every dependency it
// fast-forwarded past -- after enough member restarts, more than a datagram
// holds. It affects only which dependencies messages name, never garbage
// collection, and it is capped at what this node has delivered itself.
func (n *Node) AssumeStable(vc VC) {
	for o, s := range vc {
		if d, ok := n.delivered[o]; ok && o != n.cfg.Self {
			n.floor[o] = max(n.floor[o], min(s, d))
		}
	}
}

func (n *Node) retain(origin string, seq uint64, enc []byte) {
	m := n.log[origin]
	if m == nil {
		m = map[uint64][]byte{}
		n.log[origin] = m
	}
	if _, ok := m[seq]; !ok {
		m[seq] = enc
		n.nlog++
	}
}

// Handle processes one datagram from a peer.
func (n *Node) Handle(from string, b []byte) error {
	if len(b) < 2 || b[0] != Tag {
		n.stats.Malformed++
		return errMalformed
	}
	switch b[1] {
	case msgData:
		d, err := decodeData(b)
		if err != nil {
			n.stats.Malformed++
			return err
		}
		// What Broadcast would never send is refused: oversized payloads,
		// and dependency lists longer than any real cluster.
		if len(d.Payload) > n.cfg.MaxPayload {
			n.stats.Malformed++
			return ErrTooLarge
		}
		if len(d.Deps) > maxDeps {
			n.stats.Malformed++
			return errMalformed
		}
		n.receive(d, b)
	case msgDigest:
		sender, vc, err := decodeDigest(b)
		if err != nil {
			n.stats.Malformed++
			return err
		}
		n.handleDigest(sender, vc)
	default:
		n.stats.Malformed++
		return errMalformed
	}
	return nil
}

// Bounds on what peers' messages can make a node track. Datagrams come from
// cluster-key holders, so these are defences against a misbehaving member,
// sized far above any honest cluster.
const (
	maxOrigins   = 1 << 16 // distinct origins tracked (one per member incarnation)
	maxVCEntries = 4096    // origins named by one datagram
	maxDeps      = 256     // dependencies named by one message
)

func (n *Node) receive(d Delivery, enc []byte) {
	have, known := n.delivered[d.Origin]
	if d.Origin == n.cfg.Self || d.Seq <= have {
		n.stats.Duplicates++
		return
	}
	if !known && n.buffer[d.Origin] == nil && len(n.delivered)+len(n.buffer) >= maxOrigins {
		n.stats.Overflow++
		return
	}
	// Far ahead of delivery: it cannot be delivered before everything in
	// between, which anti-entropy will push in order -- holding it buys
	// nothing and lets a peer park junk in the buffer.
	if d.Seq-have > uint64(n.cfg.MaxBuffer) {
		n.stats.Overflow++
		return
	}
	if q := n.buffer[d.Origin]; q != nil {
		if _, dup := q[d.Seq]; dup {
			n.stats.Duplicates++
			return
		}
	}
	if n.deliverable(&d) {
		n.deliver(d, enc)
		n.drain()
		return
	}
	if n.nbuf >= n.cfg.MaxBuffer {
		n.stats.Overflow++
		return
	}
	q := n.buffer[d.Origin]
	if q == nil {
		q = map[uint64]*Delivery{}
		n.buffer[d.Origin] = q
	}
	q[d.Seq] = &d
	n.nbuf++
}

func (n *Node) deliverable(d *Delivery) bool {
	if d.Seq != n.delivered[d.Origin]+1 {
		return false
	}
	for o, s := range d.Deps {
		if o != d.Origin && s > n.delivered[o] {
			return false
		}
	}
	return true
}

func (n *Node) deliver(d Delivery, enc []byte) {
	n.delivered[d.Origin] = d.Seq
	n.matrix.Observe(n.cfg.Self, d.Origin, d.Seq)
	n.matrix.Observe(d.Origin, d.Origin, d.Seq)
	n.matrix.MergeRow(d.Origin, d.Deps)
	if enc == nil {
		enc = encodeData(d)
	}
	n.retain(d.Origin, d.Seq, enc)
	n.ready = append(n.ready, d)
	n.stats.Delivered++
}

// drain delivers buffered messages that have become deliverable, until no
// more do (one delivery can unlock a chain across origins).
func (n *Node) drain() {
	for progress := true; progress; {
		progress = false
		for origin, q := range n.buffer {
			next := n.delivered[origin] + 1
			d, ok := q[next]
			if !ok || !n.deliverable(d) {
				continue
			}
			delete(q, next)
			n.nbuf--
			if len(q) == 0 {
				delete(n.buffer, origin)
			}
			n.deliver(*d, nil)
			progress = true
		}
	}
}

// Tick runs anti-entropy (send a digest to one random peer) and garbage
// collects stable messages. Call it periodically.
func (n *Node) Tick() {
	n.collect()
	if len(n.peers) == 0 {
		return
	}
	p := n.peers[n.cfg.Rand.IntN(len(n.peers))]
	n.out = append(n.out, Outgoing{To: p, Payload: encodeDigest(n.cfg.Self, n.digest())})
}

// digest picks the origins for one digest datagram: those this node is
// waiting on (it holds later messages from them), then the next ones in
// rotation, as many as fit. A digest speaks only for the origins it names,
// so splitting the vector clock across datagrams loses nothing.
func (n *Node) digest() VC {
	vc := VC{}
	size := 2 + 10 + len(n.cfg.Self) + 3 // tag, type, sender, entry count
	add := func(o string) bool {
		if _, dup := vc[o]; dup {
			return true
		}
		sz := 10 + len(o) + 10
		if size+sz > n.cfg.MaxDatagram || len(vc) >= maxVCEntries {
			return false
		}
		size += sz
		vc[o] = n.delivered[o]
		return true
	}
	waiting := make([]string, 0, len(n.buffer))
	for o := range n.buffer {
		waiting = append(waiting, o)
	}
	sort.Strings(waiting)
	for _, o := range waiting {
		if !add(o) {
			return vc
		}
	}
	all := make([]string, 0, len(n.delivered))
	for o := range n.delivered {
		all = append(all, o)
	}
	sort.Strings(all)
	start := sort.SearchStrings(all, n.cursor)
	if start < len(all) && all[start] == n.cursor {
		start++
	}
	for i := 0; i < len(all); i++ {
		o := all[(start+i)%len(all)]
		if !add(o) {
			break
		}
		n.cursor = o
	}
	return vc
}

func (n *Node) handleDigest(sender string, vc VC) {
	n.matrix.MergeRow(sender, vc)
	origins := make([]string, 0, len(vc))
	for o := range vc {
		origins = append(origins, o)
	}
	sort.Strings(origins)
	// Push what the sender is missing of the origins it named, oldest first.
	sent := 0
	for _, o := range origins {
		for s := vc[o] + 1; s <= n.delivered[o] && sent < n.cfg.RepairBatch; s++ {
			if enc, ok := n.log[o][s]; ok {
				n.out = append(n.out, Outgoing{To: sender, Payload: enc})
				sent++
			}
		}
	}
	n.stats.Repaired += uint64(sent)
	// Where the sender knows more than we do, tell it what we have so it
	// pushes to us in turn (an origin we have never heard of included).
	behind := VC{}
	size := 2 + 10 + len(n.cfg.Self) + 3
	for _, o := range origins {
		if o == n.cfg.Self || vc[o] <= n.delivered[o] {
			continue
		}
		if size += 20 + len(o); size > n.cfg.MaxDatagram || len(behind) >= maxVCEntries {
			break
		}
		behind[o] = n.delivered[o]
	}
	if len(behind) > 0 {
		n.out = append(n.out, Outgoing{To: sender, Payload: encodeDigest(n.cfg.Self, behind)})
	}
}

func (n *Node) collect() {
	for origin, m := range n.log {
		stable := n.matrix.Stable(origin)
		for s := range m {
			if s <= stable {
				delete(m, s)
				n.nlog--
				n.stats.Collected++
			}
		}
		if len(m) == 0 {
			delete(n.log, origin)
		}
	}
}

// Outbox drains the datagrams to send.
func (n *Node) Outbox() []Outgoing {
	out := n.out
	n.out = nil
	return out
}

// Deliveries drains the messages delivered (in causal order).
func (n *Node) Deliveries() []Delivery {
	out := n.ready
	n.ready = nil
	return out
}

// Stats snapshots the counters.
func (n *Node) Stats() Stats {
	s := n.stats
	s.Buffered, s.Logged, s.Origins = n.nbuf, n.nlog, len(n.delivered)
	return s
}

// ---- codec ----

var errMalformed = errors.New("causal: malformed datagram")

func appendStr(b []byte, s string) []byte {
	b = wire.AppendVarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendVC(b []byte, vc VC) []byte {
	keys := make([]string, 0, len(vc))
	for k := range vc {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b = wire.AppendVarint(b, uint64(len(keys)))
	for _, k := range keys {
		b = appendStr(b, k)
		b = wire.AppendVarint(b, vc[k])
	}
	return b
}

func encodeData(d Delivery) []byte {
	b := []byte{Tag, msgData}
	b = appendStr(b, d.Origin)
	b = wire.AppendVarint(b, d.Seq)
	b = appendVC(b, d.Deps)
	b = wire.AppendVarint(b, uint64(len(d.Payload)))
	return append(b, d.Payload...)
}

func encodeDigest(sender string, vc VC) []byte {
	b := []byte{Tag, msgDigest}
	b = appendStr(b, sender)
	return appendVC(b, vc)
}

type reader struct {
	b   []byte
	err bool
}

func (r *reader) varint() uint64 {
	if r.err {
		return 0
	}
	v, n, err := wire.ParseVarint(r.b)
	if err != nil {
		r.err = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) bytes(n uint64) []byte {
	if r.err || n > uint64(len(r.b)) {
		r.err = true
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *reader) str() string { return string(r.bytes(r.varint())) }

func (r *reader) vc() VC {
	n := r.varint()
	if n > maxVCEntries {
		r.err = true
		return nil
	}
	vc := VC{}
	for i := uint64(0); i < n && !r.err; i++ {
		k := r.str()
		vc[k] = r.varint()
	}
	return vc
}

func decodeData(b []byte) (Delivery, error) {
	r := &reader{b: b[2:]}
	d := Delivery{Origin: r.str(), Seq: r.varint(), Deps: r.vc()}
	d.Payload = append([]byte(nil), r.bytes(r.varint())...)
	if r.err || len(r.b) != 0 || d.Seq == 0 || d.Origin == "" {
		return Delivery{}, errMalformed
	}
	return d, nil
}

func decodeDigest(b []byte) (string, VC, error) {
	r := &reader{b: b[2:]}
	s, vc := r.str(), r.vc()
	if r.err || len(r.b) != 0 || s == "" {
		return "", nil, errMalformed
	}
	return s, vc, nil
}

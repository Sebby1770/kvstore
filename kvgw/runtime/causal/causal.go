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
//
// Origins can certify themselves (OriginOf): such a name commits to an
// Ed25519 key, and every datagram sent under it carries that key's
// signature. A receiver accepts a message under a self-certifying name only
// if the signature verifies -- whoever relayed it -- so a member cannot
// write into another member's sequence.
package causal

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"sort"
	"strings"

	"github.com/Sebby1770/kvstore/kvgw/netstack/wire"
	"github.com/Sebby1770/kvstore/kvgw/runtime/vtime"
)

// Tag is the first byte of every causal-broadcast datagram.
const Tag = 0xC5

const (
	msgData         = 1
	msgDigest       = 2
	msgSignedData   = 3 // msgData sealed by its origin
	msgSignedDigest = 4 // msgDigest sealed by its sender
)

// A sealed datagram ends with the sender's Ed25519 public key and an
// Ed25519ctx signature (context sigContext, so it can never be confused with
// anything else the key signs) over every byte before the signature.
const (
	sigContext   = "kvgw causal v1"
	sealOverhead = ed25519.PublicKeySize + ed25519.SignatureSize
	certHexLen   = 32 // hex digits of key digest in a self-certifying name (128 bits)
)

// OriginOf is the self-certifying origin name for a signing key: prefix (a
// label for people, usually the member's address), "#", and the first 128
// bits of the key's SHA-256 in hex. Receivers accept messages under the name
// only when they are signed by that key. A node that generates a fresh key
// per process also gets the fresh origin per process that Config.Self
// requires.
func OriginOf(prefix string, pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return prefix + "#" + hex.EncodeToString(sum[:certHexLen/2])
}

// certified is the key digest a self-certifying name commits to, or nil for
// a name that commits to none (a member that predates origin signatures).
func certified(name string) []byte {
	i := strings.LastIndexByte(name, '#')
	if i < 0 || len(name)-i-1 != certHexLen {
		return nil
	}
	b, err := hex.DecodeString(name[i+1:])
	if err != nil || hex.EncodeToString(b) != name[i+1:] {
		return nil
	}
	return b
}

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
	// MaxPayload bounds a message's payload (default 900 bytes: one
	// datagram with room for the header, dependencies and signature).
	MaxPayload int
	// MaxDatagram bounds an encoded datagram, header and dependencies
	// included (default 1200 bytes, under the transport's raw-payload limit).
	MaxDatagram int
	// Key, when set, seals every datagram this node sends, and Self must be
	// OriginOf(prefix, the key's public half). Its peers then accept nothing
	// under Self that this node did not sign: not a forged update, and not a
	// forged next sequence number that would make them discard the genuine
	// message as a duplicate.
	Key ed25519.PrivateKey
	// RequireSigned refuses datagrams under names that do not certify
	// themselves too. By default they are accepted (and counted as
	// unsigned), for members that predate origin signatures; a
	// self-certifying name is never accepted without its signature.
	RequireSigned bool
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
	Origins    int    `json:"origins"`  // origins tracked now
	Forged     uint64 `json:"forged"`   // refused: missing or bad origin signature
	Unsigned   uint64 `json:"unsigned"` // accepted unsigned, from names that certify no key
	Signed     bool   `json:"signed"`   // this node seals what it sends
}

// held is a message waiting for its predecessors, with the datagram it came
// in (its signature travels on with it when anti-entropy relays it).
type held struct {
	d   Delivery
	enc []byte
}

// Node is one member's causal-broadcast state machine.
type Node struct {
	cfg       Config
	pub       ed25519.PublicKey // with Config.Key
	seq       uint64
	sentDeps  VC     // delivered vector covered by this node's last message
	floor     VC     // every member was known (to a snapshot's source) to have this
	cursor    string // digest rotation: origins after this one come next
	wcursor   string // the same, among origins this node is waiting on
	delivered VC
	buffer    map[string]map[uint64]*held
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

// ErrForged reports a datagram refused for its origin signature: missing
// under a self-certifying name, not matching the key the name commits to,
// or not verifying.
var ErrForged = errors.New("causal: origin signature missing or invalid")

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
		cfg.MaxPayload = 900
	}
	if cfg.MaxDatagram <= 0 {
		cfg.MaxDatagram = 1200
	}
	if len(cfg.Self) > maxName {
		panic("causal: Config.Self is longer than peers accept")
	}
	n := &Node{cfg: cfg, delivered: VC{}, floor: VC{}, buffer: map[string]map[uint64]*held{},
		log: map[string]map[uint64][]byte{}, matrix: vtime.NewMatrix(cfg.Self)}
	if cfg.Key != nil {
		n.pub = cfg.Key.Public().(ed25519.PublicKey)
		sum := sha256.Sum256(n.pub)
		if c := certified(cfg.Self); c == nil || !bytes.Equal(c, sum[:len(c)]) {
			panic("causal: Config.Self must be OriginOf(prefix, Config.Key's public key)")
		}
	}
	return n
}

// seal signs a datagram as this node, when it has a key.
func (n *Node) seal(b []byte) []byte {
	if n.cfg.Key == nil {
		return b
	}
	switch b[1] {
	case msgData:
		b[1] = msgSignedData
	case msgDigest:
		b[1] = msgSignedDigest
	}
	b = append(b, n.pub...)
	sig, err := n.cfg.Key.Sign(nil, b, &ed25519.Options{Context: sigContext})
	if err != nil {
		panic(err) // only for invalid options
	}
	return append(b, sig...)
}

func (n *Node) sealSize() int {
	if n.cfg.Key == nil {
		return 0
	}
	return sealOverhead
}

func sealed(b []byte) bool { return b[1] == msgSignedData || b[1] == msgSignedDigest }

// unseal is the datagram without its seal (what the decoders read).
func unseal(b []byte) ([]byte, error) {
	if !sealed(b) {
		return b, nil
	}
	if len(b) < 2+sealOverhead {
		return nil, errMalformed
	}
	return b[:len(b)-sealOverhead], nil
}

// authentic decides whether a datagram may speak for name, the origin (or
// digest sender) its body claims. A self-certifying name needs a signature
// by the key it commits to; any other name is taken on trust, if at all.
func (n *Node) authentic(name string, b []byte) bool {
	digest := certified(name)
	if !sealed(b) {
		if digest != nil || n.cfg.RequireSigned {
			return false
		}
		n.stats.Unsigned++
		return true
	}
	if digest == nil {
		return false // the signature would bind nothing to the name
	}
	m := len(b) - ed25519.SignatureSize
	pub := b[m-ed25519.PublicKeySize : m]
	if sum := sha256.Sum256(pub); !bytes.Equal(sum[:len(digest)], digest) {
		return false
	}
	return ed25519.VerifyWithOptions(ed25519.PublicKey(pub), b[:m], b[m:], &ed25519.Options{Context: sigContext}) == nil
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
	enc := n.seal(encodeData(d))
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
	case msgData, msgSignedData:
		body, err := unseal(b)
		if err != nil {
			n.stats.Malformed++
			return err
		}
		d, err := decodeData(body)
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
		// Duplicates are common (anti-entropy pushes overlap) and cost
		// nothing to spot; signatures are checked only on what is new.
		if n.known(&d) {
			n.stats.Duplicates++
			return nil
		}
		if !n.authentic(d.Origin, b) {
			n.stats.Forged++
			return ErrForged
		}
		n.receive(d, b)
	case msgDigest, msgSignedDigest:
		body, err := unseal(b)
		if err != nil {
			n.stats.Malformed++
			return err
		}
		sender, vc, err := decodeDigest(body)
		if err != nil {
			n.stats.Malformed++
			return err
		}
		// A digest moves the sender's row of the matrix clock, which decides
		// what is garbage collected: only the sender may speak for itself.
		if !n.authentic(sender, b) {
			n.stats.Forged++
			return ErrForged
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
	maxName      = 255     // bytes in an origin name (an address, "#", a key digest)
	maxVCEntries = 4096    // origins named by one datagram
	maxDeps      = 256     // dependencies named by one message
)

// known reports a message this node has delivered (or sent) or is holding.
func (n *Node) known(d *Delivery) bool {
	if d.Origin == n.cfg.Self || d.Seq <= n.delivered[d.Origin] {
		return true
	}
	_, ok := n.buffer[d.Origin][d.Seq]
	return ok
}

// receive takes a new, authentic message (see known, authentic).
func (n *Node) receive(d Delivery, enc []byte) {
	have, tracked := n.delivered[d.Origin]
	if !tracked && n.buffer[d.Origin] == nil && len(n.delivered)+len(n.buffer) >= maxOrigins {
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
		q = map[uint64]*held{}
		n.buffer[d.Origin] = q
	}
	q[d.Seq] = &held{d: d, enc: enc}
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
			h, ok := q[next]
			if !ok || !n.deliverable(&h.d) {
				continue
			}
			delete(q, next)
			n.nbuf--
			if len(q) == 0 {
				delete(n.buffer, origin)
			}
			n.deliver(h.d, h.enc)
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
	n.out = append(n.out, Outgoing{To: p, Payload: n.seal(encodeDigest(n.cfg.Self, n.digest()))})
}

// digest picks the origins for one digest datagram: those this node is
// waiting on (it holds later messages from them, in up to half the room),
// then the next ones in rotation, as many as fit. A digest speaks only for
// the origins it names, so splitting the vector clock across datagrams
// loses nothing.
func (n *Node) digest() VC {
	vc := VC{}
	header := 2 + 10 + len(n.cfg.Self) + 3 + n.sealSize() // tag, type, sender, entry count, seal
	size := header
	// rotate lists names in turn after *cursor, as many as fit under limit.
	// Names are bounded (maxName), so every one fits a fresh digest: the
	// rotation always moves on.
	rotate := func(names []string, cursor *string, limit int) {
		sort.Strings(names)
		start := sort.SearchStrings(names, *cursor)
		if start < len(names) && names[start] == *cursor {
			start++
		}
		for i := 0; i < len(names); i++ {
			o := names[(start+i)%len(names)]
			if _, dup := vc[o]; !dup {
				sz := 10 + len(o) + 10
				if size+sz > limit || len(vc) >= maxVCEntries {
					return
				}
				size += sz
				vc[o] = n.delivered[o]
			}
			*cursor = o
		}
	}
	// Origins this node is waiting on go first, in at most half the room
	// and in a rotation of their own: a member can park messages that will
	// never become deliverable, and they must not crowd out the rest.
	waiting := make([]string, 0, len(n.buffer))
	for o := range n.buffer {
		waiting = append(waiting, o)
	}
	rotate(waiting, &n.wcursor, header+(n.cfg.MaxDatagram-header)/2)
	all := make([]string, 0, len(n.delivered))
	for o := range n.delivered {
		all = append(all, o)
	}
	rotate(all, &n.cursor, n.cfg.MaxDatagram)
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
	size := 2 + 10 + len(n.cfg.Self) + 3 + n.sealSize()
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
		n.out = append(n.out, Outgoing{To: sender, Payload: n.seal(encodeDigest(n.cfg.Self, behind))})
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
	s.Buffered, s.Logged, s.Origins, s.Signed = n.nbuf, n.nlog, len(n.delivered), n.cfg.Key != nil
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

// str reads a name: anything longer than maxName is refused, so a member
// cannot mint an origin whose digest entry crowds out everyone else's.
func (r *reader) str() string {
	n := r.varint()
	if n > maxName {
		r.err = true
		return ""
	}
	return string(r.bytes(n))
}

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

// Package sim drives a raft cluster through a seeded, single-threaded
// simulation: a faulty network, crashing nodes, clients writing to a
// replicated key-value store, and safety invariants checked as it runs.
// The same Config always produces the same run, so any failure replays.
package sim

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"

	"github.com/PrakashLalwani/raft-lite/raft"
)

// Faults selects which failures the simulation injects.
type Faults struct {
	Drop      bool // lose 5% of messages
	Reorder   bool // wide delay jitter and 2% duplicated messages
	Partition bool // split the network, often isolating the leader
	Crash     bool // crash nodes (losing unsynced writes) and restart them
}

// ParseFaults reads a comma list such as "partition,crash", "all" or "none".
func ParseFaults(s string) (Faults, error) {
	var f Faults
	for _, name := range strings.Split(s, ",") {
		switch strings.TrimSpace(name) {
		case "drop":
			f.Drop = true
		case "reorder":
			f.Reorder = true
		case "partition":
			f.Partition = true
		case "crash":
			f.Crash = true
		case "all":
			f = Faults{true, true, true, true}
		case "none", "":
		default:
			return f, fmt.Errorf("unknown fault %q (want drop, reorder, partition, crash, all, none)", name)
		}
	}
	return f, nil
}

func (f Faults) String() string {
	var out []string
	for _, x := range []struct {
		on   bool
		name string
	}{{f.Drop, "drop"}, {f.Reorder, "reorder"}, {f.Partition, "partition"}, {f.Crash, "crash"}} {
		if x.on {
			out = append(out, x.name)
		}
	}
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, ",")
}

// Bug deliberately breaks the system, to show the checker catches it.
type Bug string

const (
	NoBug Bug = ""
	// BugNoSync skips fsync after each Ready and leaves durability to the
	// OS, which flushes every 25 steps. A crash in between loses votes and
	// entries the node already acknowledged.
	BugNoSync Bug = "nosync"
)

// Config describes one simulation run.
type Config struct {
	Nodes      int
	Seed       int64
	Steps      int // steps of faulty operation; one step is one tick
	Faults     Faults
	Bug        Bug
	Clients    int // concurrent clients, one outstanding request each
	HealSteps  int // budget for recovery once faults stop
	CheckEvery int // steps between full log scans
}

func (c *Config) defaults() {
	if c.Nodes <= 0 {
		c.Nodes = 5
	}
	if c.Clients <= 0 {
		c.Clients = 3
	}
	if c.HealSteps <= 0 {
		c.HealSteps = 500
	}
	if c.CheckEvery <= 0 {
		c.CheckEvery = 10
	}
}

// Event is a line in the run's timeline.
type Event struct {
	At   int64
	Text string
}

// Report summarizes a run.
type Report struct {
	Config      Config
	Timeline    []Event
	Leaders     map[uint64]raft.NodeID // term -> leader
	MaxTerm     uint64
	Committed   int // distinct log indexes committed
	Noops       int
	Requests    int
	Completed   int
	Redirects   int
	Retries     int
	Sent        int
	Delivered   int
	Dropped     int
	Duplicated  int
	Violations  map[string][]string
	Counts      map[string]int
	HealedAt    int64
	RecoveredIn int64 // steps from heal until a write was applied on every node
	Fingerprint uint64
}

// OK reports whether every invariant held.
func (r *Report) OK() bool { return len(r.Counts) == 0 }

type server struct {
	id    raft.NodeID
	store *raft.MemoryStorage
	node  *raft.Node // nil while crashed
	kv    *KV
}

// probeClient sends the single post-heal write that proves liveness.
const probeClient = 1000

type client struct {
	id       int
	seq      int
	cmd      Command
	target   raft.NodeID
	inflight bool
	retryAt  int64
}

type cluster struct {
	cfg     Config
	rng     *rand.Rand
	now     int64
	ids     []raft.NodeID
	servers []*server
	net     *network
	chk     *checker
	clients []*client
	rep     *Report
	trace   uint64
}

// Run executes one simulation.
func Run(cfg Config) *Report {
	cfg.defaults()
	c := newCluster(cfg)
	for c.now < int64(cfg.Steps) {
		c.step(true)
	}
	c.healAll()
	// The liveness probe: one more write that must reach every node.
	probe := &client{id: probeClient, seq: 1, target: c.ids[0], inflight: true,
		cmd: Command{Client: probeClient, Seq: 1, Key: "probe", Value: fmt.Sprint(cfg.Seed)}}
	c.clients = append(c.clients, probe)
	c.rep.Requests++
	c.submit(probe)
	for c.now < c.rep.HealedAt+int64(cfg.HealSteps) && c.rep.RecoveredIn == 0 {
		c.step(false)
		if c.appliedEverywhere(probe.cmd) {
			c.rep.RecoveredIn = c.now - c.rep.HealedAt
			c.event("probe write applied on every node: progress resumed")
		}
	}
	if c.rep.RecoveredIn == 0 {
		c.chk.fail(Liveness, "no write was applied on every node within %d steps of healing", cfg.HealSteps)
	}
	c.fullCheck()
	return c.finish()
}

func newCluster(cfg Config) *cluster {
	rng := rand.New(rand.NewSource(cfg.Seed))
	c := &cluster{
		cfg: cfg,
		rng: rng,
		net: &network{rng: rand.New(rand.NewSource(rng.Int63())), minDelay: 1, maxDelay: 3},
		chk: newChecker(cfg.Nodes),
		rep: &Report{Config: cfg, Leaders: map[uint64]raft.NodeID{}},
	}
	if cfg.Faults.Drop {
		c.net.dropRate = 0.05
	}
	if cfg.Faults.Reorder {
		c.net.maxDelay, c.net.dupRate = 8, 0.02
	}
	c.chk.onElection = func(term uint64, id raft.NodeID) {
		c.rep.Leaders[term] = id
		c.event(fmt.Sprintf("term %d: n%d elected leader", term, id))
	}
	for i := 1; i <= cfg.Nodes; i++ {
		c.ids = append(c.ids, raft.NodeID(i))
	}
	for _, id := range c.ids {
		s := &server{id: id, store: raft.NewMemoryStorage()}
		c.servers = append(c.servers, s)
		c.start(s)
	}
	for i := 1; i <= cfg.Clients; i++ {
		c.clients = append(c.clients, &client{id: i, target: c.randomID()})
	}
	return c
}

func (c *cluster) start(s *server) {
	n, err := raft.NewNode(raft.Config{
		ID:               s.id,
		Peers:            c.ids,
		ElectionTicks:    10,
		HeartbeatTicks:   2,
		MaxEntriesPerMsg: 8,
		Storage:          s.store,
		Rand:             rand.New(rand.NewSource(c.rng.Int63())),
	})
	if err != nil {
		panic(err)
	}
	s.node, s.kv = n, NewKV()
	c.chk.restarted(s.id)
}

func (c *cluster) step(faulty bool) {
	c.now++
	if faulty {
		c.injectFaults()
	}
	if c.cfg.Bug == BugNoSync && c.now%25 == 0 {
		for _, s := range c.servers {
			_ = s.store.Sync() // background writeback
		}
	}
	for _, s := range c.servers {
		if s.node != nil {
			c.guard(s, func() error { s.node.Tick(); return nil })
		}
	}
	for {
		m, ok := c.net.next(c.now)
		if !ok {
			break
		}
		s := c.servers[m.To-1]
		if s.node == nil {
			c.net.dropped++
			continue
		}
		c.net.delivered++
		c.trace = mix(mix(mix(c.trace, uint64(m.From)<<32|uint64(m.To)), uint64(m.Type)<<56|m.Term), m.PrevLogIndex)
		c.guard(s, func() error { return s.node.Step(m) })
	}
	c.runClients(faulty)
	if c.now%int64(c.cfg.CheckEvery) == 0 {
		c.fullCheck()
	}
}

// guard runs one input on a node and then handles its Ready. A panic inside
// raft is one of its own safety assertions firing: record it and crash the
// node, as a real process would.
func (c *cluster) guard(s *server, input func() error) {
	defer func() {
		if r := recover(); r != nil {
			c.chk.fail(StateMachineSafety, "n%d assertion: %v", s.id, r)
			c.crash(s)
		}
	}()
	if err := input(); err != nil {
		c.chk.fail(ElectionSafety, "n%d: %v", s.id, err)
	}
	c.process(s)
}

// process performs a Ready in the order the raft package requires:
// persist and sync, then send, then apply.
func (c *cluster) process(s *server) {
	for s.node.HasReady() {
		rd := s.node.Ready()
		if rd.HardState != nil {
			_ = s.store.SetHardState(*rd.HardState)
		}
		_ = s.store.Append(rd.Entries)
		if c.cfg.Bug != BugNoSync {
			_ = s.store.Sync()
		}
		for _, m := range rd.Messages {
			c.net.send(c.now, m)
		}
		for _, e := range rd.CommittedEntries {
			c.apply(s, e)
		}
		s.node.Advance(rd)
		c.chk.observe(s.node)
	}
}

func (c *cluster) apply(s *server, e raft.Entry) {
	c.chk.apply(s.id, e)
	cmd, _ := s.kv.Apply(e)
	for _, cl := range c.clients {
		if cl.inflight && cmd.Client == cl.id && cmd.Seq == cl.seq {
			cl.inflight = false
			c.rep.Completed++
		}
	}
}

// --- Clients ---------------------------------------------------------------

func (c *cluster) runClients(newRequests bool) {
	for _, cl := range c.clients {
		switch {
		case cl.inflight && c.now >= cl.retryAt:
			// Timed out: the leader may have crashed or been cut off.
			c.rep.Retries++
			cl.target = c.randomID()
			c.submit(cl)
		case !cl.inflight && newRequests && cl.id != probeClient && c.rng.Float64() < 0.3:
			cl.seq++
			cl.cmd = Command{Client: cl.id, Seq: cl.seq, Key: fmt.Sprintf("k%d", c.rng.Intn(8)), Value: fmt.Sprintf("c%d.%d", cl.id, cl.seq)}
			cl.inflight = true
			c.rep.Requests++
			c.submit(cl)
		}
	}
}

// submit sends a request to the client's target, following up to two
// "not the leader, try nX" redirects.
func (c *cluster) submit(cl *client) {
	for hop := 0; hop < 3; hop++ {
		s := c.servers[cl.target-1]
		if s.node == nil {
			break // connection refused
		}
		var err error
		c.guard(s, func() error { _, _, err = s.node.Propose(cl.cmd.encode()); return nil })
		if err == nil {
			cl.retryAt = c.now + 40
			return
		}
		if s.node == nil || s.node.Leader() == raft.None || s.node.Leader() == cl.target {
			break
		}
		cl.target = s.node.Leader()
		c.rep.Redirects++
	}
	cl.target = c.randomID()
	cl.retryAt = c.now + 5
}

func (c *cluster) appliedEverywhere(cmd Command) bool {
	for _, s := range c.servers {
		if s.node == nil {
			return false
		}
		if v, ok := s.kv.Get(cmd.Key); !ok || v != cmd.Value {
			return false
		}
	}
	return true
}

// --- Faults ----------------------------------------------------------------

func (c *cluster) injectFaults() {
	f := c.cfg.Faults
	if f.Partition {
		if c.net.group == nil && c.rng.Float64() < 0.004 {
			c.partition()
		} else if c.net.group != nil && c.rng.Float64() < 0.01 {
			c.net.group = nil
			c.event("partition healed")
		}
	}
	if f.Crash {
		if c.rng.Float64() < 0.003 {
			if victim := c.pickVictim(); victim != nil {
				c.crash(victim)
			}
		}
		for _, s := range c.servers {
			if s.node == nil && c.rng.Float64() < 0.01 {
				c.restart(s)
			}
		}
	}
}

// pickVictim prefers the leader half the time: leader failures exercise
// elections, log repair and the Figure 8 corner far more than follower ones.
func (c *cluster) pickVictim() *server {
	var alive []*server
	for _, s := range c.servers {
		if s.node != nil {
			alive = append(alive, s)
		}
	}
	if len(alive) == 0 {
		return nil
	}
	if l := c.leader(); l != nil && c.rng.Intn(2) == 0 {
		return l
	}
	return alive[c.rng.Intn(len(alive))]
}

func (c *cluster) partition() {
	ids := slices.Clone(c.ids)
	c.rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	cut := 1 + c.rng.Intn(len(ids)-1)
	if l := c.leader(); l != nil && c.rng.Intn(2) == 0 {
		ids, cut = append([]raft.NodeID{l.id}, slices.DeleteFunc(ids, func(id raft.NodeID) bool { return id == l.id })...), 1
	}
	c.net.group = map[raft.NodeID]int{}
	for i, id := range ids {
		if i >= cut {
			c.net.group[id] = 1
		}
	}
	c.event(fmt.Sprintf("partition %s | %s", names(ids[:cut]), names(ids[cut:])))
}

func (c *cluster) crash(s *server) {
	if s.node == nil {
		return
	}
	s.node, s.kv = nil, nil
	s.store.Crash()
	c.event(fmt.Sprintf("n%d crashed", s.id))
}

func (c *cluster) restart(s *server) {
	c.start(s)
	c.event(fmt.Sprintf("n%d restarted (term %d, %d log entries recovered)", s.id, s.node.Term(), s.node.LastIndex()))
}

func (c *cluster) healAll() {
	c.rep.HealedAt = c.now
	c.net.group, c.net.dropRate = nil, 0
	for _, s := range c.servers {
		if s.node == nil {
			c.restart(s)
		}
	}
	c.event("faults stopped: network healed, all nodes up")
}

// --- Helpers ---------------------------------------------------------------

// leader returns the live leader with the highest term, if any.
func (c *cluster) leader() *server {
	var best *server
	for _, s := range c.servers {
		if s.node != nil && s.node.Role() == raft.Leader && (best == nil || s.node.Term() > best.node.Term()) {
			best = s
		}
	}
	return best
}

func (c *cluster) randomID() raft.NodeID { return c.ids[c.rng.Intn(len(c.ids))] }

func (c *cluster) event(text string) {
	c.rep.Timeline = append(c.rep.Timeline, Event{At: c.now, Text: text})
}

func (c *cluster) fullCheck() {
	var nodes []*raft.Node
	var stores []*raft.MemoryStorage
	for _, s := range c.servers {
		if s.node != nil {
			nodes = append(nodes, s.node)
		}
		stores = append(stores, s.store)
	}
	c.chk.fullCheck(nodes, stores)
}

func (c *cluster) finish() *Report {
	r := c.rep
	for t := range r.Leaders {
		r.MaxTerm = max(r.MaxTerm, t)
	}
	for _, s := range c.servers {
		if s.node != nil {
			r.MaxTerm = max(r.MaxTerm, s.node.Term())
		}
	}
	r.Committed = len(c.chk.committed)
	for _, e := range c.chk.committed {
		if e.id.typ == raft.EntryNoop {
			r.Noops++
		}
	}
	r.Sent, r.Delivered, r.Dropped, r.Duplicated = c.net.sent, c.net.delivered, c.net.dropped, c.net.duplicated
	r.Violations, r.Counts = c.chk.violations, c.chk.counts
	r.Fingerprint = c.trace
	for _, e := range c.chk.committed {
		r.Fingerprint = mix(r.Fingerprint, e.id.term)
	}
	return r
}

func names(ids []raft.NodeID) string {
	var parts []string
	for _, id := range ids {
		parts = append(parts, fmt.Sprintf("n%d", id))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

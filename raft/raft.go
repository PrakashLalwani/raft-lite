package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
)

// ErrNotLeader is returned by Propose on a node that is not the leader. The
// caller should redirect the client to Node.Leader(), if known.
var ErrNotLeader = errors.New("raft: not the leader")

// Config describes one node.
type Config struct {
	ID    NodeID
	Peers []NodeID // every member of the cluster, including ID

	// ElectionTicks is the base election timeout. Each node waits a random
	// value in [ElectionTicks, 2*ElectionTicks) so that split votes resolve.
	ElectionTicks int
	// HeartbeatTicks is how often a leader sends AppendEntries when idle.
	// It must be well below ElectionTicks.
	HeartbeatTicks int
	// MaxEntriesPerMsg caps the entries in one AppendEntries (0 = 64).
	MaxEntriesPerMsg int

	Storage Storage
	// Rand drives the randomized election timeout. Seed it to make a run
	// reproducible.
	Rand *rand.Rand

	// UnsafeCommitOldTerms disables the Figure 8 rule, letting a leader commit
	// an entry from an earlier term just by counting replicas. It is wrong on
	// purpose and exists only so tests can show the bug that rule prevents.
	UnsafeCommitOldTerms bool
}

// Node is one Raft participant. It is not safe for concurrent use; the
// caller serializes all calls, which is what makes it deterministic.
type Node struct {
	id         NodeID
	peers      []NodeID // sorted, so iteration order is deterministic
	electTicks int
	beatTicks  int
	maxEntries int
	rng        *rand.Rand
	unsafe     bool

	// Persistent state (Figure 2), mirrored to Storage through Ready.
	term uint64
	vote NodeID
	log  []Entry // log[0] is a sentinel {Index: 0, Term: 0}

	// Volatile state.
	role    Role
	lead    NodeID
	commit  uint64
	applied uint64

	// Leader-only volatile state.
	next  map[NodeID]uint64
	match map[NodeID]uint64
	// Candidate-only: who answered our RequestVote and how.
	votes map[NodeID]bool

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int // randomized

	// Bookkeeping for Ready.
	msgs     []Message
	stableTo uint64 // log entries up to here have been handed to Storage
	savedHS  HardState
}

// NewNode creates a node, restoring term, vote and log from cfg.Storage. A
// node always starts as a follower with commit index 0: the commit index is
// volatile and is relearned from the leader.
func NewNode(cfg Config) (*Node, error) {
	switch {
	case cfg.ID == None:
		return nil, errors.New("raft: ID must be non-zero")
	case !slices.Contains(cfg.Peers, cfg.ID):
		return nil, fmt.Errorf("raft: peers %v do not include self %d", cfg.Peers, cfg.ID)
	case cfg.HeartbeatTicks <= 0 || cfg.ElectionTicks <= cfg.HeartbeatTicks:
		return nil, errors.New("raft: need 0 < HeartbeatTicks < ElectionTicks")
	case cfg.Storage == nil || cfg.Rand == nil:
		return nil, errors.New("raft: Storage and Rand are required")
	}
	hs, ents, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	n := &Node{
		id:         cfg.ID,
		peers:      slices.Sorted(slices.Values(cfg.Peers)),
		electTicks: cfg.ElectionTicks,
		beatTicks:  cfg.HeartbeatTicks,
		maxEntries: cfg.MaxEntriesPerMsg,
		rng:        cfg.Rand,
		unsafe:     cfg.UnsafeCommitOldTerms,
		term:       hs.Term,
		vote:       hs.VotedFor,
		log:        append(make([]Entry, 1, len(ents)+1), ents...),
		savedHS:    hs,
	}
	if n.maxEntries <= 0 {
		n.maxEntries = 64
	}
	for i, e := range ents {
		if e.Index != uint64(i+1) {
			return nil, fmt.Errorf("raft: stored entry %d has index %d", i+1, e.Index)
		}
	}
	n.stableTo = n.lastIndex()
	n.becomeFollower(n.term, None)
	return n, nil
}

// --- Accessors -------------------------------------------------------------

func (n *Node) ID() NodeID          { return n.id }
func (n *Node) Role() Role          { return n.role }
func (n *Node) Term() uint64        { return n.term }
func (n *Node) Leader() NodeID      { return n.lead }
func (n *Node) CommitIndex() uint64 { return n.commit }
func (n *Node) LastIndex() uint64   { return n.lastIndex() }

// EntryAt returns the entry at index i, if the node has it.
func (n *Node) EntryAt(i uint64) (Entry, bool) {
	if i == 0 || i > n.lastIndex() {
		return Entry{}, false
	}
	return n.log[i], true
}

func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }
func (n *Node) lastTerm() uint64  { return n.log[len(n.log)-1].Term }
func (n *Node) quorum() int       { return len(n.peers)/2 + 1 }

func (n *Node) termAt(i uint64) (uint64, bool) {
	if i > n.lastIndex() {
		return 0, false
	}
	return n.log[i].Term, true
}

// --- Inputs ----------------------------------------------------------------

// Tick advances logical time by one unit.
func (n *Node) Tick() {
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.beatTicks {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.campaign()
	}
}

// Propose appends a client command to the leader's log and starts
// replicating it. It returns the index and term the entry was assigned; the
// command has taken effect only once that entry shows up in CommittedEntries.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	index = n.appendLocal(Entry{Type: EntryNormal, Data: data})
	n.broadcastAppend()
	return index, n.term, nil
}

// Step processes one message from another node.
func (n *Node) Step(m Message) error {
	if m.To != n.id {
		return fmt.Errorf("raft: node %d got message for %d", n.id, m.To)
	}
	switch {
	case m.Term > n.term:
		// Rule for all servers: a higher term always wins; step down.
		lead := None
		if m.Type == MsgApp {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// The sender is stale. Answer requests so it learns the newer term
		// and steps down; ignore stale responses.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From})
		case MsgApp:
			n.send(Message{Type: MsgAppResp, To: m.From, PrevLogIndex: m.PrevLogIndex})
		}
		return nil
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		if n.role == Leader {
			return fmt.Errorf("raft: node %d is leader of term %d but got AppendEntries from %d", n.id, n.term, m.From)
		}
		n.handleAppend(m)
	case MsgAppResp:
		n.handleAppendResp(m)
	default:
		return fmt.Errorf("raft: unknown message type %v", m.Type)
	}
	return nil
}

// --- Role transitions ------------------------------------------------------

func (n *Node) becomeFollower(term uint64, lead NodeID) {
	if term > n.term {
		n.term = term
		n.vote = None
	}
	n.role = Follower
	n.lead = lead
	n.resetTimers()
}

func (n *Node) campaign() {
	n.role = Candidate
	n.term++
	n.vote = n.id
	n.lead = None
	n.votes = map[NodeID]bool{n.id: true}
	n.resetTimers()
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		if p != n.id {
			n.send(Message{Type: MsgVote, To: p, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()})
		}
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.resetTimers()
	n.next = make(map[NodeID]uint64, len(n.peers))
	n.match = make(map[NodeID]uint64, len(n.peers))
	for _, p := range n.peers {
		n.next[p] = n.lastIndex() + 1
		n.match[p] = 0
	}
	// A leader cannot commit earlier-term entries by counting replicas, so
	// it appends an entry of its own term right away (paper section 8).
	n.appendLocal(Entry{Type: EntryNoop})
	n.broadcastAppend()
}

func (n *Node) resetTimers() {
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	n.electionTimeout = n.electTicks + n.rng.Intn(n.electTicks)
}

// --- Elections -------------------------------------------------------------

func (n *Node) handleVote(m Message) {
	// Section 5.4.1: only vote for a candidate whose log is at least as
	// up-to-date as ours, so a winner holds every committed entry.
	upToDate := m.LastLogTerm > n.lastTerm() ||
		(m.LastLogTerm == n.lastTerm() && m.LastLogIndex >= n.lastIndex())
	grant := (n.vote == None || n.vote == m.From) && upToDate
	if grant {
		n.vote = m.From
		n.electionElapsed = 0
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Success: grant})
}

func (n *Node) handleVoteResp(m Message) {
	if n.role != Candidate {
		return
	}
	n.votes[m.From] = m.Success
	granted, rejected := 0, 0
	for _, ok := range n.votes {
		if ok {
			granted++
		} else {
			rejected++
		}
	}
	switch {
	case granted >= n.quorum():
		n.becomeLeader()
	case rejected >= n.quorum():
		n.becomeFollower(n.term, None) // lost; wait for the next timeout
	}
}

// --- Replication -----------------------------------------------------------

func (n *Node) appendLocal(e Entry) uint64 {
	e.Term = n.term
	e.Index = n.lastIndex() + 1
	n.log = append(n.log, e)
	n.match[n.id] = e.Index
	n.next[n.id] = e.Index + 1
	n.maybeCommit() // a single-node cluster commits immediately
	return e.Index
}

func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// sendAppend sends the follower a batch starting at its nextIndex. With
// nothing new to send it is a heartbeat, whose consistency check also
// reveals entries lost in transit (the follower rejects and next rewinds).
func (n *Node) sendAppend(to NodeID) {
	next := min(n.next[to], n.lastIndex()+1)
	prev := next - 1
	last := min(n.lastIndex(), prev+uint64(n.maxEntries))
	var ents []Entry
	if next <= last {
		// Copy: the network may hold this message while our log changes.
		ents = slices.Clone(n.log[next : last+1])
		// Pipeline: assume delivery and move on. A rejection rewinds next.
		n.next[to] = last + 1
	}
	n.send(Message{
		Type:         MsgApp,
		To:           to,
		PrevLogIndex: prev,
		PrevLogTerm:  n.log[prev].Term,
		Entries:      ents,
		LeaderCommit: n.commit,
	})
}

func (n *Node) handleAppend(m Message) {
	// m comes from the leader of our current term.
	n.becomeFollower(n.term, m.From)
	resp := Message{Type: MsgAppResp, To: m.From, PrevLogIndex: m.PrevLogIndex}

	// Consistency check: we must hold the entry that precedes the new ones.
	if t, ok := n.termAt(m.PrevLogIndex); !ok || t != m.PrevLogTerm {
		resp.ConflictHint = n.conflictHint(m.PrevLogIndex)
		n.send(resp)
		return
	}
	for i, e := range m.Entries {
		t, ok := n.termAt(e.Index)
		if ok && t == e.Term {
			// Already have it. Skipping instead of truncating matters: a
			// delayed, shorter AppendEntries must not erase newer entries.
			continue
		}
		if ok {
			if e.Index <= n.commit {
				panic(fmt.Sprintf("raft: node %d asked to overwrite committed entry %d", n.id, e.Index))
			}
			n.log = n.log[:e.Index]
			n.stableTo = min(n.stableTo, e.Index-1)
		}
		n.log = append(n.log, m.Entries[i:]...)
		break
	}
	lastNew := m.PrevLogIndex + uint64(len(m.Entries))
	if c := min(m.LeaderCommit, lastNew); c > n.commit {
		n.commit = c
	}
	resp.Success = true
	resp.MatchIndex = lastNew
	n.send(resp)
}

// conflictHint tells the leader where to retry after a failed consistency
// check: our last index if we are behind, otherwise just before the first
// entry of the conflicting term, so a whole bad term is skipped in one trip.
func (n *Node) conflictHint(prev uint64) uint64 {
	if prev > n.lastIndex() {
		return n.lastIndex()
	}
	t := n.log[prev].Term
	i := prev
	for i > 1 && n.log[i-1].Term == t {
		i--
	}
	return i - 1
}

func (n *Node) handleAppendResp(m Message) {
	if n.role != Leader {
		return
	}
	if !m.Success {
		if m.PrevLogIndex < n.match[m.From] || m.PrevLogIndex >= n.next[m.From] {
			return // stale: we already know better, or already rewound past it
		}
		n.next[m.From] = max(n.match[m.From]+1, min(m.PrevLogIndex, m.ConflictHint+1))
		n.sendAppend(m.From)
		return
	}
	if m.MatchIndex > n.match[m.From] {
		n.match[m.From] = m.MatchIndex
		n.maybeCommit()
	}
	n.next[m.From] = max(n.next[m.From], m.MatchIndex+1)
	if n.next[m.From] <= n.lastIndex() {
		n.sendAppend(m.From)
	}
}

// maybeCommit advances the commit index to the highest index stored on a
// majority, subject to the Figure 8 rule.
func (n *Node) maybeCommit() {
	matched := make([]uint64, 0, len(n.peers))
	for _, p := range n.peers {
		matched = append(matched, n.match[p])
	}
	slices.Sort(matched)
	candidate := matched[len(matched)-n.quorum()]
	if candidate <= n.commit {
		return
	}
	// Figure 8: an entry from an earlier term can sit on a majority and still
	// be overwritten by a later leader. Only entries of the current term are
	// committed by counting; earlier ones commit indirectly beneath them.
	// Terms never decrease along the log, so checking the candidate suffices.
	if n.log[candidate].Term != n.term && !n.unsafe {
		return
	}
	n.commit = candidate
}

func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

// --- Output ----------------------------------------------------------------

func (n *Node) hardState() HardState { return HardState{Term: n.term, VotedFor: n.vote} }

// HasReady reports whether Ready would return any work.
func (n *Node) HasReady() bool {
	return len(n.msgs) > 0 || n.hardState() != n.savedHS ||
		n.stableTo < n.lastIndex() || n.applied < n.commit
}

// Ready returns pending work. See Ready for the order the caller must follow.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if hs := n.hardState(); hs != n.savedHS {
		rd.HardState = &hs
	}
	if n.stableTo < n.lastIndex() {
		rd.Entries = slices.Clone(n.log[n.stableTo+1:])
	}
	if n.applied < n.commit {
		rd.CommittedEntries = slices.Clone(n.log[n.applied+1 : n.commit+1])
	}
	return rd
}

// Advance acknowledges that rd has been fully handled.
func (n *Node) Advance(rd Ready) {
	if rd.HardState != nil {
		n.savedHS = *rd.HardState
	}
	if k := len(rd.Entries); k > 0 {
		last := rd.Entries[k-1]
		if t, ok := n.termAt(last.Index); ok && t == last.Term {
			n.stableTo = max(n.stableTo, last.Index)
		}
	}
	if k := len(rd.CommittedEntries); k > 0 {
		n.applied = rd.CommittedEntries[k-1].Index
	}
}

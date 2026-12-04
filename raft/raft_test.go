package raft

import (
	"math/rand"
	"slices"
	"testing"
)

// harness wires a few nodes together with a hand-controlled message queue.
type harness struct {
	t      *testing.T
	nodes  map[NodeID]*Node
	stores map[NodeID]*MemoryStorage
	ids    []NodeID
	queue  []Message
	// applied records what each node applied, by index.
	applied map[NodeID]map[uint64]Entry
	unsafe  bool
}

func newHarness(t *testing.T, stores map[NodeID]*MemoryStorage, unsafe bool) *harness {
	h := &harness{t: t, nodes: map[NodeID]*Node{}, stores: stores, applied: map[NodeID]map[uint64]Entry{}, unsafe: unsafe}
	for id := range stores {
		h.ids = append(h.ids, id)
	}
	slices.Sort(h.ids)
	for _, id := range h.ids {
		h.start(id)
	}
	return h
}

func emptyCluster(t *testing.T, size int) *harness {
	stores := map[NodeID]*MemoryStorage{}
	for i := 1; i <= size; i++ {
		stores[NodeID(i)] = NewMemoryStorage()
	}
	return newHarness(t, stores, false)
}

func (h *harness) start(id NodeID) {
	n, err := NewNode(Config{
		ID: id, Peers: h.ids, ElectionTicks: 10, HeartbeatTicks: 2, MaxEntriesPerMsg: 1,
		Storage: h.stores[id], Rand: rand.New(rand.NewSource(int64(id))), UnsafeCommitOldTerms: h.unsafe,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.nodes[id] = n
	h.applied[id] = map[uint64]Entry{}
}

// flush performs a node's Ready the way a real server would.
func (h *harness) flush(id NodeID) {
	n, s := h.nodes[id], h.stores[id]
	for n.HasReady() {
		rd := n.Ready()
		if rd.HardState != nil {
			_ = s.SetHardState(*rd.HardState)
		}
		_ = s.Append(rd.Entries)
		_ = s.Sync()
		h.queue = append(h.queue, rd.Messages...)
		for _, e := range rd.CommittedEntries {
			h.applied[id][e.Index] = e
		}
		n.Advance(rd)
	}
}

// deliver runs the queue to quiescence, dropping messages that fail keep.
func (h *harness) deliver(keep func(Message) bool) {
	for len(h.queue) > 0 {
		m := h.queue[0]
		h.queue = h.queue[1:]
		if n := h.nodes[m.To]; n != nil && keep(m) {
			if err := n.Step(m); err != nil {
				h.t.Fatal(err)
			}
			h.flush(m.To)
		}
	}
}

func all(Message) bool { return true }

func among(ids ...NodeID) func(Message) bool {
	return func(m Message) bool { return slices.Contains(ids, m.From) && slices.Contains(ids, m.To) }
}

// campaign ticks a node until it starts an election.
func (h *harness) campaign(id NodeID) {
	n := h.nodes[id]
	term := n.Term()
	for n.Term() == term {
		n.Tick()
	}
	h.flush(id)
}

func (h *harness) leaders() []NodeID {
	var out []NodeID
	for _, id := range h.ids {
		if n := h.nodes[id]; n != nil && n.Role() == Leader {
			out = append(out, id)
		}
	}
	return out
}

func TestElectionAndNoopCommit(t *testing.T) {
	h := emptyCluster(t, 3)
	h.campaign(2)
	h.deliver(all)
	if got := h.leaders(); !slices.Equal(got, []NodeID{2}) {
		t.Fatalf("leaders = %v, want [2]", got)
	}
	// The leader committed its no-op; a heartbeat carries the commit index.
	h.nodes[2].Tick()
	h.nodes[2].Tick()
	h.flush(2)
	h.deliver(all)
	for _, id := range h.ids {
		e, ok := h.applied[id][1]
		if !ok || e.Type != EntryNoop || e.Term != 1 {
			t.Fatalf("node %d applied %+v at index 1, want term-1 no-op", id, e)
		}
	}
}

func TestReplicationAndProposeOnFollower(t *testing.T) {
	h := emptyCluster(t, 3)
	h.campaign(1)
	h.deliver(all)
	if _, _, err := h.nodes[3].Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("follower Propose err = %v, want ErrNotLeader", err)
	}
	if h.nodes[3].Leader() != 1 {
		t.Fatalf("follower leader hint = %d, want 1", h.nodes[3].Leader())
	}
	idx, _, err := h.nodes[1].Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	h.flush(1)
	h.deliver(all)
	if h.nodes[1].CommitIndex() != idx {
		t.Fatalf("commit = %d, want %d", h.nodes[1].CommitIndex(), idx)
	}
	if string(h.applied[1][idx].Data) != "x" {
		t.Fatalf("leader did not apply the proposal")
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	stores := map[NodeID]*MemoryStorage{
		1: NewMemoryStorageWith(HardState{Term: 2}, []Entry{{Index: 1, Term: 1}}),
		2: NewMemoryStorageWith(HardState{Term: 2}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}),
		3: NewMemoryStorageWith(HardState{Term: 2}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}),
	}
	h := newHarness(t, stores, false)
	h.campaign(1)
	h.deliver(all)
	if h.nodes[1].Role() == Leader {
		t.Fatal("node with a stale log won an election")
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	h := emptyCluster(t, 3)
	h.campaign(2) // node 2 asks for votes in term 1
	h.deliver(func(m Message) bool { return m.To == 1 && m.Type == MsgVote })
	if v := h.nodes[1].vote; v != 2 {
		t.Fatalf("node 1 voted for %d, want 2", v)
	}
	h.start(1) // crash and restart node 1 from storage
	err := h.nodes[1].Step(Message{Type: MsgVote, From: 3, To: 1, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	rd := h.nodes[1].Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Success {
		t.Fatalf("restarted node voted twice in term 1: %+v", rd.Messages)
	}
}

func TestConflictingSuffixIsTruncated(t *testing.T) {
	stores := map[NodeID]*MemoryStorage{
		1: NewMemoryStorageWith(HardState{Term: 3}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 3}}),
		2: NewMemoryStorageWith(HardState{Term: 3}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}, {Index: 3, Term: 2}, {Index: 4, Term: 2}}),
		3: NewMemoryStorageWith(HardState{Term: 3}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 3}}),
	}
	h := newHarness(t, stores, false)
	h.campaign(1)
	h.deliver(all)
	if h.nodes[1].Role() != Leader {
		t.Fatal("node 1 should win with votes from 1 and 3")
	}
	_, log := h.stores[2].Durable()
	want := []uint64{1, 3, 4} // terms: original, leader's term-3 entry, leader's no-op
	if got := entryTerms(log); !slices.Equal(got, want) {
		t.Fatalf("follower durable log terms = %v, want %v", got, want)
	}
}

func TestDelayedAppendDoesNotTruncate(t *testing.T) {
	stores := map[NodeID]*MemoryStorage{
		1: NewMemoryStorageWith(HardState{Term: 1}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}),
	}
	h := newHarness(t, stores, false)
	n := h.nodes[1]
	// A reordered, older AppendEntries carrying only entry 2.
	err := n.Step(Message{Type: MsgApp, From: 9, To: 1, Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{{Index: 2, Term: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if n.LastIndex() != 3 {
		t.Fatalf("stale AppendEntries truncated the log to %d entries", n.LastIndex())
	}
}

func TestLeaderStepsDownOnHigherTerm(t *testing.T) {
	h := emptyCluster(t, 3)
	h.campaign(1)
	h.deliver(all)
	if err := h.nodes[1].Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 7}); err != nil {
		t.Fatal(err)
	}
	if n := h.nodes[1]; n.Role() != Follower || n.Term() != 7 {
		t.Fatalf("leader did not step down: role %v term %d", n.Role(), n.Term())
	}
}

// figure8 recreates Figure 8 of the paper. Index 2 holds a term-2 entry on
// nodes 1 and 2 and a conflicting term-3 entry on node 5. Node 1 becomes
// leader in term 4 and copies its term-2 entry to node 3, so that entry is on
// a majority (1, 2, 3) while node 1's own term-4 no-op is not yet.
func figure8(t *testing.T, unsafe bool) *harness {
	base := []Entry{{Index: 1, Term: 1, Type: EntryNoop}}
	withX := append(slices.Clone(base), Entry{Index: 2, Term: 2, Data: []byte("x")})
	withY := append(slices.Clone(base), Entry{Index: 2, Term: 3, Data: []byte("y")})
	hs := HardState{Term: 3}
	stores := map[NodeID]*MemoryStorage{
		1: NewMemoryStorageWith(hs, withX),
		2: NewMemoryStorageWith(hs, withX),
		3: NewMemoryStorageWith(hs, base),
		4: NewMemoryStorageWith(hs, base),
		5: NewMemoryStorageWith(hs, withY),
	}
	h := newHarness(t, stores, unsafe)
	h.campaign(1)
	h.deliver(func(m Message) bool {
		// Hold back the no-op from node 3 once it has caught up to index 2.
		noopTo3 := m.To == 3 && m.Type == MsgApp && len(m.Entries) > 0 &&
			m.Entries[0].Index == 3 && h.nodes[3].LastIndex() >= 2
		return among(1, 2, 3)(m) && !noopTo3
	})
	if h.nodes[1].Role() != Leader || h.nodes[1].Term() != 4 {
		t.Fatalf("setup: node 1 is %v in term %d", h.nodes[1].Role(), h.nodes[1].Term())
	}
	if e, _ := h.nodes[3].EntryAt(2); e.Term != 2 {
		t.Fatalf("setup: node 3 does not hold the term-2 entry")
	}
	return h
}

func TestFigure8OldTermEntryNotCommittedByCounting(t *testing.T) {
	h := figure8(t, false)
	if c := h.nodes[1].CommitIndex(); c != 0 {
		t.Fatalf("leader committed index %d from an earlier term by counting replicas", c)
	}
	// Once the term-4 no-op reaches a majority, it and everything before it commit.
	h.nodes[1].Tick()
	h.nodes[1].Tick()
	h.flush(1)
	h.deliver(among(1, 2, 3))
	if c := h.nodes[1].CommitIndex(); c != 3 {
		t.Fatalf("commit = %d, want 3", c)
	}
}

func TestFigure8UnsafeRuleLosesCommittedEntry(t *testing.T) {
	h := figure8(t, true)
	if c := h.nodes[1].CommitIndex(); c != 2 {
		t.Fatalf("unsafe leader commit = %d, want 2", c)
	}
	h.flush(1)
	committed := h.applied[1][2]
	// Node 1 crashes. Node 5 (last term 3) can win votes from 3 and 4.
	delete(h.nodes, 1)
	for h.nodes[5].Role() != Leader && h.nodes[5].Term() < 10 {
		h.campaign(5)
		h.deliver(among(3, 4, 5))
	}
	h.nodes[5].Tick()
	h.nodes[5].Tick()
	h.flush(5)
	h.deliver(among(3, 4, 5))
	got := h.applied[5][2]
	if string(committed.Data) != "x" || string(got.Data) != "y" {
		t.Fatalf("expected the Figure 8 anomaly; node1 applied %q, node5 applied %q", committed.Data, got.Data)
	}
}

func TestMemoryStorageCrashDropsUnsynced(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.Append([]Entry{{Index: 1, Term: 1}})
	_ = s.Sync()
	_ = s.Append([]Entry{{Index: 2, Term: 1}})
	_ = s.SetHardState(HardState{Term: 5, VotedFor: 3})
	if _, log, _ := s.Load(); len(log) != 2 {
		t.Fatalf("live process should read its own writes, got %d entries", len(log))
	}
	s.Crash()
	hs, log, _ := s.Load()
	if len(log) != 1 || hs.Term != 0 {
		t.Fatalf("after crash: hs=%+v log=%d entries, want only synced state", hs, len(log))
	}
}

func entryTerms(ents []Entry) []uint64 {
	var out []uint64
	for _, e := range ents {
		out = append(out, e.Term)
	}
	return out
}

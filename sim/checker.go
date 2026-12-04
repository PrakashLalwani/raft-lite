package sim

import (
	"fmt"
	"slices"

	"github.com/PrakashLalwani/raft-lite/raft"
)

// The safety properties of Figure 3 in the paper, plus durability and
// liveness. Report.Violations is keyed by these names.
const (
	ElectionSafety     = "election safety"
	LogMatching        = "log matching"
	LeaderCompleteness = "leader completeness"
	StateMachineSafety = "state machine safety"
	Durability         = "committed entries durable"
	Liveness           = "liveness after heal"
)

// Invariants lists every property in report order.
var Invariants = []string{ElectionSafety, LogMatching, LeaderCompleteness, StateMachineSafety, Durability, Liveness}

// entryID is an entry's identity; two entries are "the same" when it matches.
type entryID struct {
	term uint64
	typ  raft.EntryType
	data string
}

func idOf(e raft.Entry) entryID { return entryID{e.Term, e.Type, string(e.Data)} }

// matches compares without allocating, which matters in the hot checks.
func (id entryID) matches(e raft.Entry) bool {
	return id.term == e.Term && id.typ == e.Type && id.data == string(e.Data)
}

type committedEntry struct {
	id entryID
	// seenInTerm is the observer's term when the commit was first seen. The
	// commit decision happened in this term or earlier, so every leader of a
	// later term must hold the entry.
	seenInTerm uint64
}

// checker watches every node after every step. Cheap properties are checked
// on each observation; ones that scan whole logs run on fullCheck.
type checker struct {
	quorum     int
	leaders    map[uint64]raft.NodeID // term -> the leader observed in it
	committed  []committedEntry       // committed[i-1] is index i
	applied    []entryID              // applied[i-1] is index i, whoever applied it first
	commitSeen map[raft.NodeID]uint64
	checkedAs  map[raft.NodeID]uint64 // term in which a node was last checked as leader
	violations map[string][]string    // first few messages per invariant
	counts     map[string]int
	onElection func(term uint64, id raft.NodeID)
}

func newChecker(nodes int) *checker {
	return &checker{
		quorum:     nodes/2 + 1,
		leaders:    map[uint64]raft.NodeID{},
		commitSeen: map[raft.NodeID]uint64{},
		checkedAs:  map[raft.NodeID]uint64{},
		violations: map[string][]string{},
		counts:     map[string]int{},
	}
}

func (c *checker) fail(inv, format string, args ...any) {
	c.counts[inv]++
	msg := fmt.Sprintf(format, args...)
	if len(c.violations[inv]) < 3 && !slices.Contains(c.violations[inv], msg) {
		c.violations[inv] = append(c.violations[inv], msg)
	}
}

// observe runs after a node has handled a Ready.
func (c *checker) observe(n *raft.Node) {
	id, term := n.ID(), n.Term()
	if n.Role() == raft.Leader {
		prev, seen := c.leaders[term]
		switch {
		case !seen:
			c.leaders[term] = id
			if c.onElection != nil {
				c.onElection(term, id)
			}
		case prev != id:
			c.fail(ElectionSafety, "term %d has two leaders: n%d and n%d", term, prev, id)
		}
		if c.checkedAs[id] != term {
			c.checkedAs[id] = term
			c.leaderCompleteness(n)
		}
	}
	for i := c.commitSeen[id] + 1; i <= n.CommitIndex(); i++ {
		e, _ := n.EntryAt(i)
		if i <= uint64(len(c.committed)) {
			if want := c.committed[i-1].id; !want.matches(e) {
				c.fail(StateMachineSafety, "index %d committed as term %d on n%d but as term %d earlier", i, e.Term, id, want.term)
			}
			continue
		}
		c.committed = append(c.committed, committedEntry{id: idOf(e), seenInTerm: term})
	}
	c.commitSeen[id] = n.CommitIndex()
}

// leaderCompleteness: a leader holds every entry committed in earlier terms.
func (c *checker) leaderCompleteness(n *raft.Node) {
	for i, ce := range c.committed {
		if ce.seenInTerm >= n.Term() {
			continue
		}
		if e, ok := n.EntryAt(uint64(i + 1)); !ok || !ce.id.matches(e) {
			c.fail(LeaderCompleteness, "n%d leads term %d without committed entry %d (term %d)", n.ID(), n.Term(), i+1, ce.id.term)
			return
		}
	}
}

// apply is called for every entry a node applies; State Machine Safety
// requires that no two nodes ever apply different entries at one index.
func (c *checker) apply(node raft.NodeID, e raft.Entry) {
	switch i := e.Index; {
	case i <= uint64(len(c.applied)):
		if want := c.applied[i-1]; !want.matches(e) {
			c.fail(StateMachineSafety, "n%d applied term %d at index %d; another node applied term %d", node, e.Term, i, want.term)
		}
	case i == uint64(len(c.applied))+1:
		c.applied = append(c.applied, idOf(e))
	default:
		c.fail(StateMachineSafety, "n%d applied index %d out of order", node, i)
	}
}

func (c *checker) restarted(id raft.NodeID) { c.commitSeen[id] = 0 }

// fullCheck scans every log. nodes holds the live nodes; stores holds every
// node's storage, including crashed ones, because disks survive crashes.
func (c *checker) fullCheck(nodes []*raft.Node, stores []*raft.MemoryStorage) {
	c.logMatching(nodes)
	for _, n := range nodes {
		if n.Role() == raft.Leader {
			c.leaderCompleteness(n)
		}
	}
	c.durability(stores)
}

// logMatching: if two logs hold an entry with the same index and term, the
// logs are identical up to that index. For each pair of logs it is enough to
// look at the highest index where their terms agree: if the prefixes match
// there, they match at every lower index too, and above it no terms agree.
// Prefixes are compared by a running hash.
func (c *checker) logMatching(nodes []*raft.Node) {
	prefix := make([][]uint64, len(nodes))
	for k, n := range nodes {
		h := make([]uint64, n.LastIndex()+1)
		h[0] = fnvOffset
		for i := uint64(1); i <= n.LastIndex(); i++ {
			e, _ := n.EntryAt(i)
			h[i] = mixEntry(h[i-1], e)
		}
		prefix[k] = h
	}
	term := func(n *raft.Node, i uint64) uint64 { e, _ := n.EntryAt(i); return e.Term }
	for a := range nodes {
		for b := a + 1; b < len(nodes); b++ {
			i := uint64(min(len(prefix[a]), len(prefix[b])) - 1)
			for i > 0 && term(nodes[a], i) != term(nodes[b], i) {
				i--
			}
			if prefix[a][i] != prefix[b][i] {
				c.fail(LogMatching, "n%d and n%d both have term %d at index %d but different prefixes",
					nodes[a].ID(), nodes[b].ID(), term(nodes[a], i), i)
			}
		}
	}
}

// durability: every committed entry is on the synced storage of a majority.
// That is exactly what lets a commit survive any minority of crashes.
func (c *checker) durability(stores []*raft.MemoryStorage) {
	for i, ce := range c.committed {
		copies := 0
		for _, s := range stores {
			if _, log := s.Durable(); i < len(log) && ce.id.matches(log[i]) {
				copies++
			}
		}
		if copies < c.quorum {
			c.fail(Durability, "committed entry %d is durable on %d nodes, quorum is %d", i+1, copies, c.quorum)
			return
		}
	}
}

const (
	fnvOffset uint64 = 14695981039346656037
	fnvPrime  uint64 = 1099511628211
)

func mix(h, v uint64) uint64 {
	for range 8 {
		h ^= v & 0xff
		h *= fnvPrime
		v >>= 8
	}
	return h
}

func mixEntry(h uint64, e raft.Entry) uint64 {
	h = mix(h, e.Term)
	h = mix(h, uint64(e.Type))
	for _, b := range e.Data {
		h = (h ^ uint64(b)) * fnvPrime
	}
	return h
}

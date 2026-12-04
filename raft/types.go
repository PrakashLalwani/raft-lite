// Package raft implements the core of the Raft consensus algorithm
// (Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm")
// as a deterministic, single-threaded state machine.
//
// A Node performs no I/O and owns no goroutines or clocks. The caller feeds it
// time (Tick), network input (Step) and client commands (Propose), then drains
// a Ready: state to persist, messages to send and entries to apply. Because the
// node is a pure function of its inputs, a whole cluster can be driven by a
// seeded simulator and every run can be replayed exactly.
package raft

import "fmt"

// NodeID identifies a cluster member. The zero value means "no node".
type NodeID uint64

// None is the absence of a node, e.g. "no vote cast" or "leader unknown".
const None NodeID = 0

// Role is the position a node currently holds in its term.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", r)
}

// EntryType distinguishes client commands from entries Raft adds for itself.
type EntryType uint8

const (
	// EntryNormal carries an opaque client command.
	EntryNormal EntryType = iota
	// EntryNoop is appended by every new leader so that it can commit an
	// entry from its own term, which (by the Figure 8 rule) is what commits
	// any entries left over from earlier terms.
	EntryNoop
)

// Entry is one slot of the replicated log. Indexes start at 1.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// MsgType enumerates the two RPCs of the paper and their responses.
type MsgType uint8

const (
	MsgVote     MsgType = iota // RequestVote
	MsgVoteResp                // RequestVote response
	MsgApp                     // AppendEntries (also the heartbeat)
	MsgAppResp                 // AppendEntries response
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	}
	return fmt.Sprintf("MsgType(%d)", t)
}

// Message is the unit exchanged between nodes. Field names follow Figure 2 of
// the paper; each message type uses only the fields relevant to it.
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64 // sender's currentTerm

	// MsgVote: the candidate's last log position (the "up-to-date" check).
	LastLogIndex uint64
	LastLogTerm  uint64

	// MsgApp: the entry immediately preceding Entries (the consistency check).
	// MsgAppResp echoes PrevLogIndex so the leader can discard stale replies.
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64

	// Responses. Success means "vote granted" or "entries accepted".
	Success bool
	// MsgAppResp on success: the highest index known to match the leader.
	MatchIndex uint64
	// MsgAppResp on failure: the leader may skip back to this PrevLogIndex
	// instead of retrying one entry at a time (paper section 5.3).
	ConflictHint uint64
}

// HardState is the per-node state that must survive a crash (Figure 2,
// "Persistent state on all servers"); the log is persisted alongside it.
type HardState struct {
	Term     uint64
	VotedFor NodeID
}

// Ready is a batch of work the caller must perform, in this order:
//
//  1. Persist HardState (if non-nil) and Entries, then make them durable
//     (Storage.Sync). Votes and acknowledgements in Messages are promises
//     that are only valid once this state survives a crash.
//  2. Send Messages.
//  3. Apply CommittedEntries to the state machine.
//  4. Call Node.Advance with this Ready.
type Ready struct {
	HardState        *HardState
	Entries          []Entry
	Messages         []Message
	CommittedEntries []Entry
}

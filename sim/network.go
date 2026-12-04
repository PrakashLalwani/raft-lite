package sim

import (
	"container/heap"
	"math/rand"

	"github.com/PrakashLalwani/raft-lite/raft"
)

// network is a seeded, lossy, reordering message bus. Every message gets a
// random delivery time; a priority queue releases them in time order, so
// messages overtake each other whenever their delays differ.
type network struct {
	rng      *rand.Rand
	queue    envelopes
	seq      uint64
	minDelay int64
	maxDelay int64
	dropRate float64
	dupRate  float64
	// group maps each node to a partition side; nil means fully connected.
	group map[raft.NodeID]int

	sent, delivered, dropped, duplicated int
}

type envelope struct {
	at  int64
	seq uint64 // tie-breaker keeps the order total, hence deterministic
	msg raft.Message
}

func (nw *network) send(now int64, m raft.Message) {
	nw.sent++
	if nw.rng.Float64() < nw.dropRate {
		nw.dropped++
		return
	}
	copies := 1
	if nw.rng.Float64() < nw.dupRate {
		copies = 2
		nw.duplicated++
	}
	for range copies {
		nw.seq++
		delay := nw.minDelay + nw.rng.Int63n(nw.maxDelay-nw.minDelay+1)
		heap.Push(&nw.queue, envelope{at: now + delay, seq: nw.seq, msg: m})
	}
}

// next pops the next message due at or before now.
func (nw *network) next(now int64) (raft.Message, bool) {
	for len(nw.queue) > 0 && nw.queue[0].at <= now {
		env := heap.Pop(&nw.queue).(envelope)
		// Partitions are checked on arrival: a message in flight when the
		// network splits is lost, as it would be on a real link.
		if !nw.connected(env.msg.From, env.msg.To) {
			nw.dropped++
			continue
		}
		return env.msg, true
	}
	return raft.Message{}, false
}

func (nw *network) connected(a, b raft.NodeID) bool {
	return nw.group == nil || nw.group[a] == nw.group[b]
}

type envelopes []envelope

func (q envelopes) Len() int { return len(q) }
func (q envelopes) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q envelopes) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *envelopes) Push(x any)   { *q = append(*q, x.(envelope)) }
func (q *envelopes) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

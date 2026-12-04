package raft

import "fmt"

// Storage is the durable home of a node's HardState and log.
//
// Writes may be buffered (like a write to the page cache); only Sync makes
// them durable. A node must never send a message that depends on state that
// has not been synced, because a crash would silently take the promise back.
type Storage interface {
	// Load returns everything previously written, used when a node starts.
	Load() (HardState, []Entry, error)
	// SetHardState records term and vote.
	SetHardState(HardState) error
	// Append writes entries, first discarding any existing entries at or
	// after entries[0].Index (conflict truncation).
	Append(entries []Entry) error
	// Sync makes all earlier writes durable.
	Sync() error
}

// MemoryStorage is an in-memory Storage that models fsync: writes go to a
// pending buffer, Sync moves them to the durable state, and Crash throws the
// buffer away the way a power loss would.
type MemoryStorage struct {
	hs      HardState
	log     []Entry // durable; log[i].Index == i+1
	pending []write
	syncs   int
}

type write struct {
	hs      *HardState
	entries []Entry
}

// NewMemoryStorage returns empty storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// NewMemoryStorageWith returns storage that already holds a durable state,
// useful for building a specific scenario in tests.
func NewMemoryStorageWith(hs HardState, entries []Entry) *MemoryStorage {
	s := &MemoryStorage{hs: hs}
	if err := s.apply(write{entries: entries}); err != nil {
		panic(err)
	}
	return s
}

// Load returns the durable state with pending writes applied on top: while
// the process is alive it can read its own unsynced writes.
func (s *MemoryStorage) Load() (HardState, []Entry, error) {
	view := &MemoryStorage{hs: s.hs, log: append([]Entry(nil), s.log...)}
	for _, w := range s.pending {
		if err := view.apply(w); err != nil {
			return HardState{}, nil, err
		}
	}
	return view.hs, view.log, nil
}

func (s *MemoryStorage) SetHardState(hs HardState) error {
	s.pending = append(s.pending, write{hs: &hs})
	return nil
}

func (s *MemoryStorage) Append(entries []Entry) error {
	if len(entries) > 0 {
		s.pending = append(s.pending, write{entries: append([]Entry(nil), entries...)})
	}
	return nil
}

func (s *MemoryStorage) Sync() error {
	for _, w := range s.pending {
		if err := s.apply(w); err != nil {
			return err
		}
	}
	s.pending = nil
	s.syncs++
	return nil
}

// Crash discards every write that was not synced.
func (s *MemoryStorage) Crash() { s.pending = nil }

// Durable exposes the synced state for invariant checks. The returned slice
// must not be modified.
func (s *MemoryStorage) Durable() (HardState, []Entry) { return s.hs, s.log }

// Syncs reports how many times Sync has been called.
func (s *MemoryStorage) Syncs() int { return s.syncs }

func (s *MemoryStorage) apply(w write) error {
	if w.hs != nil {
		s.hs = *w.hs
	}
	if len(w.entries) == 0 {
		return nil
	}
	first := w.entries[0].Index
	if first == 0 || first > uint64(len(s.log))+1 {
		return fmt.Errorf("raft: append at index %d leaves a gap after %d", first, len(s.log))
	}
	keep := s.log[:first-1]
	if int(first-1) < len(s.log) {
		// Truncating: copy so slices handed out by Durable stay intact.
		keep = append([]Entry(nil), keep...)
	}
	s.log = append(keep, w.entries...)
	return nil
}

package sim

import (
	"encoding/json"

	"github.com/PrakashLalwani/raft-lite/raft"
)

// Command is a client write. (Client, Seq) identifies it so that a retried
// request is applied at most once (paper section 8).
type Command struct {
	Client int    `json:"c"`
	Seq    int    `json:"s"`
	Key    string `json:"k"`
	Value  string `json:"v"`
}

func (c Command) encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return b
}

func decode(b []byte) (Command, error) {
	var c Command
	err := json.Unmarshal(b, &c)
	return c, err
}

// KV is the replicated state machine: a map plus per-client deduplication.
// It is rebuilt from the log after a restart, since nothing here is durable.
type KV struct {
	data    map[string]string
	lastSeq map[int]int
}

func NewKV() *KV { return &KV{data: map[string]string{}, lastSeq: map[int]int{}} }

// Apply executes one committed entry and returns the command it carried, if
// any. Duplicates (a retry of an already-applied request) are skipped.
func (kv *KV) Apply(e raft.Entry) (Command, bool) {
	if e.Type != raft.EntryNormal {
		return Command{}, false
	}
	c, err := decode(e.Data)
	if err != nil {
		panic(err) // only this package writes commands
	}
	if c.Seq <= kv.lastSeq[c.Client] {
		return c, false
	}
	kv.lastSeq[c.Client] = c.Seq
	kv.data[c.Key] = c.Value
	return c, true
}

func (kv *KV) Get(key string) (string, bool) {
	v, ok := kv.data[key]
	return v, ok
}

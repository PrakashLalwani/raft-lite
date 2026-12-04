# raft-lite

[![CI](https://github.com/PrakashLalwani/raft-lite/actions/workflows/ci.yml/badge.svg)](https://github.com/PrakashLalwani/raft-lite/actions/workflows/ci.yml)

A compact Raft consensus implementation in Go, written from the paper
([Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm*, extended version](https://raft.github.io/raft.pdf))
and tested the way storage engines are tested: by running hundreds of seeded,
fully deterministic simulations of a faulty cluster and checking Raft's safety
properties after every step.

- **Core** (`raft/`): one node is a single-threaded state machine. Ticks, messages and
  proposals go in. State to persist, messages to send and committed entries come out.
  It does no I/O and has no goroutines or clocks of its own.
- **Simulator** (`sim/`): a seeded network that delays, drops, reorders, duplicates and
  partitions messages; nodes that crash, lose unsynced writes and restart; clients writing
  to a replicated key-value store through leader redirects; and an invariant checker.
- **CLI** (`cmd/sim`): run one seed and read the timeline, or sweep a range of seeds.

Standard library only, about 2,200 lines including tests.

```
$ go run ./cmd/sim -nodes=5 -seed=7 -faults=partition,crash -steps=5000
raft-lite simulation  nodes=5 seed=7 steps=5000 faults=partition,crash

Timeline
  t=17     term 1: n4 elected leader
  t=90     n3 crashed
  t=93     partition {n4} | {n3,n5,n1,n2}
  t=109    term 2: n2 elected leader
  t=110    partition healed
  t=120    n3 restarted (term 1, 34 log entries recovered)
  t=195    partition {n4,n2} | {n3,n5,n1}
  t=205    n3 crashed
  t=220    n2 crashed
  t=265    n1 crashed
  t=277    n3 restarted (term 2, 68 log entries recovered)
  t=299    partition healed
  t=327    n1 restarted (term 6, 68 log entries recovered)
  t=341    term 12: n3 elected leader
  ...

Summary
  terms reached        58 (16 had a leader; the others were elections nobody won)
  leader per term      1:n4  2:n2  12:n3  17:n4  26:n1  32:n1  34:n3  35:n1
                       37:n5  39:n3  41:n1  52:n2  53:n4  54:n3  56:n5  58:n1
  committed entries    2038 (2022 client commands, 16 leader no-ops)
  client requests      2020 sent, 2020 completed, 46 leader redirects, 197 timeouts retried
  messages             38676 sent, 35074 delivered, 3589 dropped, 0 duplicated
  recovery             faults stopped at t=5000; a new write reached every node 40 steps later
  run fingerprint      d0358cb7677e2a96 (same seed, same fingerprint)

Invariants
  PASS  election safety
  PASS  log matching
  PASS  leader completeness
  PASS  state machine safety
  PASS  committed entries durable
  PASS  liveness after heal
```

Run it yourself (Go 1.23+, or Docker if Go is not installed):

```sh
go test -race ./...
go run ./cmd/sim -nodes=5 -seed=7 -faults=partition,crash -steps=5000
go run ./cmd/sim -faults=all -sweep=200          # 200 seeds, one line each
go run ./cmd/sim -nodes=5 -seed=21 -faults=crash -steps=3000 -bug=nosync   # watch it break

docker run --rm -v "$PWD":/src -w /src golang:1.23 go test -race ./...
```

## What consensus solves

Several machines must agree on one ordered sequence of commands even though any
of them can crash and the network can lose, delay or reorder messages. If every
replica applies the same commands in the same order to the same deterministic
state machine, every replica ends in the same state. That is a *replicated
state machine*, and agreeing on the log is the hard part.

Raft gets agreement from majorities. A leader is elected by a majority, and an
entry is committed once a majority stores it. Any two majorities overlap in at
least one node, so a new leader always meets someone who saw every committed
entry. A five-node cluster tolerates two failures and keeps working as long as
three nodes can talk to each other.

You rarely see consensus directly. It sits underneath the systems that hold the
small, critical facts everything else depends on:

| System | What Raft does there |
|---|---|
| etcd (and so Kubernetes) | every write to the cluster's configuration store goes through a Raft log |
| Consul | the service catalog and KV store are replicated with Raft |
| Kafka (KRaft mode) | cluster metadata (topics, partitions, leaders) lives in a Raft quorum instead of ZooKeeper |
| CockroachDB, TiKV | data is split into ranges, and each range is its own Raft group |

Raft only orders the log. Leases, linearizable reads, membership changes and
snapshots are extra layers built on top of it. This repo leaves most of them out.

## Design: a deterministic core

```
             Tick()   Step(msg)   Propose(cmd)
                │         │           │
                ▼         ▼           ▼
          ┌──────────────────────────────────┐
          │            raft.Node             │   pure state machine:
          │  term, vote, log, commit index,  │   no I/O, no goroutines,
          │  role, nextIndex/matchIndex      │   no clock, seeded RNG
          └──────────────────────────────────┘
                          │ Ready()
                          ▼
   1. persist HardState + Entries, then Sync   (votes and acks are promises)
   2. send Messages
   3. apply CommittedEntries to the state machine
   4. Advance(ready)
```

The order inside `Ready` is part of correctness. A node may not grant a vote or
acknowledge an entry until that fact is on disk: if it crashes and forgets, it
can vote twice in one term or let a "committed" entry disappear. `MemoryStorage`
models this. Writes sit in a pending buffer, `Sync` makes them durable, and
`Crash` drops whatever was not synced.

| File | Contents |
|---|---|
| `raft/types.go` | `Entry`, `Message` (Figure 2 field names), `HardState`, `Ready` |
| `raft/raft.go` | elections, AppendEntries, conflict truncation, commit rule, Ready/Advance |
| `raft/storage.go` | `Storage` interface and the fsync-simulating `MemoryStorage` |
| `sim/network.go` | seeded delay, drop, duplicate, reorder and partitions |
| `sim/cluster.go` | the step loop, crash/restart, clients with redirects, fault injection |
| `sim/checker.go` | the invariants |
| `sim/kv.go` | the replicated key-value store, with per-client deduplication |
| `cmd/sim` | the CLI |

## Roles and terms

```
                election timeout:                   votes from a majority
                term+1, vote for self
   start ──► Follower ─────────────────────► Candidate ──────────────────► Leader
               ▲  ▲                            │  ▲  │                        │
               │  │  hears from a leader of    │  │  │ election timeout       │
               │  └─ this term, or any higher ─┘  └──┘ (split vote): term+1,  │
               │     term                             try again               │
               │                                                              │
               └──────────────────── sees a higher term ──────────────────────┘
```

Time is divided into **terms**, numbered consecutively. Each term starts with an
election, and at most one leader wins it. A term can also end with no leader at all
(a split vote), and then the next term starts quickly:

```
 term │    1    │  2  │ 3 │       4        │
      │elect│ normal op │ ✗ │elect│ normal op…
                        └ split vote, no leader
```

Terms act as a logical clock. Every message carries the sender's term. A node
that sees a higher term adopts it and becomes a follower at once, and a message
from a lower term is answered with a refusal so the sender learns it is stale.

Election timeouts are randomized (here between `ElectionTicks` and `2×ElectionTicks`),
so one node usually times out first and wins before the others start. Leaders
send heartbeats (empty AppendEntries) well inside that window. A new leader
immediately appends a **no-op entry** of its own term. The next section explains why.

## Why the Figure 8 rule matters

The obvious commit rule is "an entry is committed once a majority stores it."
That rule is wrong. Figure 8 in the paper shows why, and `TestFigure8*` in
`raft/raft_test.go` replays it step by step:

```
before n1 crashes                              after n5 wins term 5
index:          1    2    3                    index:          1    2    3
n1 (leader t4)  t1   t2   t4  ← 'x' is t2      n5 (leader t5)  t1   t3   t5
n2              t1   t2   t4                   n3              t1   t3   t5   ← 'x' overwritten by 'y'
n3              t1   t2       ← 'x' copied     n4              t1   t3   t5
n4              t1
n5              t1   t3       ← 'y'
```

1. n1 leads term 4 and copies its term-2 entry `x` to n3. Now `x` is on a
   majority (n1, n2, n3).
2. If n1 treated that as committed and applied `x`, and then crashed, n5 could
   still win term 5. Its last entry has term 3, which is *more* up to date than
   the term-2 logs of n3 and n4, so they vote for it.
3. n5 overwrites index 2 with `y`. One node applied `x` at index 2 and others apply
   `y`. State Machine Safety is broken.

The rule (section 5.4.2): **a leader only commits entries from its own current
term by counting replicas.** Earlier-term entries commit indirectly, because
committing an entry also commits everything before it. In the scenario above,
once n1's term-4 no-op reaches a majority, no node with an older last term can
win an election any more, so `x` really is safe. That is why every new leader
appends a no-op: without it, entries from earlier terms would wait for the next
client write before they could commit.

`maybeCommit` in `raft/raft.go` is the whole rule in one comparison. It is easy
to "simplify" away, and `Config.UnsafeCommitOldTerms` exists only so a test can
show what happens when you do.

## Deterministic simulation testing

Distributed bugs live in interleavings: a vote that arrives after a crash, a
duplicate AppendEntries that shows up late, a partition that heals mid-election.
Unit tests check the interleavings someone thought of. Integration tests on real
networks and threads hit random interleavings, but you cannot replay them, so a
failure seen once in CI may never be seen again.

Deterministic simulation testing (DST), as FoundationDB built and TigerBeetle
practises, takes every source of nondeterminism and puts it behind one seed:

- **Time** is a counter. One simulation step is one `Tick`.
- **The network** is a priority queue. Each message gets a seeded delay, so
  messages overtake each other. Some are dropped or duplicated, and partitions
  drop whatever arrives across the cut.
- **Randomness** (election timeouts, fault choices, client keys) comes from RNGs
  derived from the seed.
- **Concurrency** is absent. One thread steps one node at a time, and nodes and
  peers are iterated in sorted order, never Go map order.

So `Run(seed)` is a pure function. `TestSameSeedSameRun` checks that two runs
with the same seed produce the same fingerprint, a hash over every delivered
message and every committed entry. A failing seed in CI replays exactly on a
laptop, under a debugger, as often as you like. Because the run never sleeps, a
5,000-step run (several simulated minutes of a real cluster) takes a fraction of
a second.

Faults are aimed where Raft is fragile. Half of the crashes and partitions pick
the current leader, because leader loss is what exercises elections, log repair
and conflict truncation.

### Does the harness catch real bugs?

A checker that never fails proves nothing, so you can switch on a deliberate bug.
`-bug=nosync` skips the fsync after each Ready and leaves durability to a
background flush. Nodes now acknowledge entries and votes they can lose in a crash:

```
$ go run ./cmd/sim -nodes=5 -seed=21 -faults=crash -steps=3000 -bug=nosync
...
Invariants
  PASS  election safety
  PASS  log matching
  FAIL  leader completeness (167 violations)
          n3 leads term 4 without committed entry 716 (term 1)
          n5 leads term 7 without committed entry 716 (term 1)
  FAIL  state machine safety (61 violations)
          n5 assertion: raft: node 5 asked to overwrite committed entry 716
          n3 applied term 4 at index 716; another node applied term 1
          n3 applied term 4 at index 717; another node applied term 1
  FAIL  committed entries durable (316 violations)
          committed entry 4 is durable on 1 nodes, quorum is 3
          committed entry 17 is durable on 1 nodes, quorum is 3
          committed entry 32 is durable on 0 nodes, quorum is 3
  FAIL  liveness after heal (1 violations)
          no write was applied on every node within 500 steps of healing
```

The durability check fires first, as an early warning. The real damage comes
later: a node that lost acknowledged entries helps elect a leader that never had
entry 716, and nodes apply different commands at the same index. A single crash
schedule like this is almost impossible to reproduce on real machines. Here it
is one command line.

`TestCatchesMissingFsync` asserts this.

One honest negative result: when the Figure 8 rule was disabled, random
simulation did **not** find the bug in several thousand seeds. The no-op shrinks
the danger window to a few ticks: the old-term entry has to reach a majority in
a batch before the no-op does, and then the leader has to crash in exactly that
gap. That is why this bug gets a hand-built scenario test rather than relying on
random search. It is also the usual limit of DST: rare windows need steered
fault injection, as in FoundationDB's `BUGGIFY`, not just more seeds.

## Invariants checked

The checker sees every node after every input it processes. Cheap checks run on
every observation. Checks that scan whole logs run every 10 steps and at the end.

| Invariant | Meaning | How it is checked |
|---|---|---|
| Election Safety | at most one leader per term | record the leader of each term; a second node leading the same term fails |
| Log Matching | same index and term means identical logs up to there | for each pair of logs, find the highest index where the terms agree and compare prefix hashes there |
| Leader Completeness | a leader holds every entry committed in earlier terms | when a node becomes leader (and on every full check), compare its log with the committed entries seen in lower terms |
| State Machine Safety | no two nodes apply different entries at one index | a global index → entry record checked on every apply; the core's "would overwrite a committed entry" assertion also lands here |
| Durability | committed entries survive crashes | every committed entry must be in the *synced* storage of a majority, crashed nodes included |
| Liveness | after faults stop, the cluster recovers | heal every partition, restart every node, then a new write must be applied on **every** node within 500 steps |

`TestSafetyAcrossSeeds` runs 600 simulations (150 seeds × 4 fault mixes, 3 and 5
nodes, 1,500 steps each, with drops, reordering, duplication, partitions and
crashes) under the race detector and requires every invariant to hold.

## Raft versus Paxos

Both rely on the same idea: majorities overlap, so every decision is seen by
anyone who later forms a majority. They differ in how they are presented and
structured. Single-decree Paxos agrees on one value. Real systems need
Multi-Paxos, which the original papers leave largely unspecified (leader
election, log gaps, reconfiguration), so every production Paxos ends up a
slightly different protocol. Raft was designed for understandability. It makes
the strong leader central (log entries only flow from leader to followers), it
forbids log holes, and it uses the up-to-date vote check so that a new leader
never needs to fetch missing committed entries. That gives up some of Paxos's
flexibility, such as accepting entries out of order or letting any node propose,
in exchange for a protocol that can be specified fully and implemented from one
figure.

## Limitations

This is a teaching implementation. Things a production Raft has that this one
does not:

- **No pre-vote.** A node cut off from the cluster keeps timing out, raising its
  term and starting elections it cannot win. When it reconnects, its higher term
  forces the healthy leader to step down, which causes a needless election, even
  though the returning node's stale log means it cannot win. The sample run
  above shows this: 58 terms but only 16 leaders. With **pre-vote** (Ongaro's
  thesis, section 9.6), a candidate first asks "would you vote for me?" without
  raising its term. Peers answer yes only if they have not heard from a leader
  recently and the candidate's log is up to date. Only after a majority says yes
  does it run a real election, so a partitioned node never inflates its term.
  Check-quorum (a leader that cannot reach a majority steps down) is also absent.
- **No membership changes.** The peer set is fixed at startup. Joint consensus or
  single-server changes (thesis chapter 4) are not implemented.
- **No log compaction or snapshots.** The log grows forever and is held fully in
  memory. A restarted node replays its whole log into the state machine.
- **No linearizable reads.** Clients only write. Reading from the leader's state
  machine without a ReadIndex round (confirm leadership with a heartbeat quorum,
  wait until applied ≥ commit index at that point) or a lease could return stale
  data from a deposed leader.
- **Simplified clients and transport.** Clients can reach every node even during
  partitions, requests are retried with per-client sequence numbers for
  deduplication, and there is no real network or disk. The `Storage` interface
  and `Ready` loop are where a real WAL and transport would plug in.
- **Throughput is not a goal.** Leaders pipeline AppendEntries but have no flow
  control, and a leader does not write to its own disk in parallel with
  replicating (paper section 10.2.1).

## How this was built

I wrote this while learning Go, to understand Raft by building it rather than
reading about it, and to practise deterministic simulation testing on a protocol
where it matters. I developed it with AI-assisted tooling. I reviewed every change,
ran and questioned every test, and I own the design and the code. The
implementation follows the paper directly and is not derived from etcd/raft or
hashicorp/raft, although the `Ready` hand-off is in the spirit of etcd's design.

## License

MIT © 2026 Prakash Lalwani. See [LICENSE](LICENSE).

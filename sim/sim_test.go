package sim

import (
	"fmt"
	"slices"
	"testing"

	"github.com/PrakashLalwani/raft-lite/raft"
)

func mustFaults(t *testing.T, s string) Faults {
	t.Helper()
	f, err := ParseFaults(s)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func describe(r *Report) string {
	out := fmt.Sprintf("repro: go run ./cmd/sim -nodes=%d -seed=%d -steps=%d -faults=%s",
		r.Config.Nodes, r.Config.Seed, r.Config.Steps, r.Config.Faults)
	if r.Config.Bug != NoBug {
		out += " -bug=" + string(r.Config.Bug)
	}
	out += "\n"
	for _, inv := range Invariants {
		for _, v := range r.Violations[inv] {
			out += fmt.Sprintf("  %s: %s\n", inv, v)
		}
	}
	return out
}

// TestSafetyAcrossSeeds is the main event: hundreds of randomized runs, each
// checking every invariant continuously and then demanding recovery.
func TestSafetyAcrossSeeds(t *testing.T) {
	seeds := 150
	if testing.Short() {
		seeds = 20
	}
	cases := []struct {
		nodes  int
		faults string
	}{
		{3, "all"},
		{5, "all"},
		{5, "partition,crash"},
		{5, "drop,reorder"},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("nodes=%d/faults=%s", tc.nodes, tc.faults), func(t *testing.T) {
			t.Parallel()
			committed, elections := 0, 0
			for seed := int64(1); seed <= int64(seeds); seed++ {
				r := Run(Config{Nodes: tc.nodes, Seed: seed, Steps: 1500, Faults: mustFaults(t, tc.faults)})
				if !r.OK() {
					t.Fatalf("seed %d violated invariants\n%s", seed, describe(r))
				}
				committed += r.Committed
				elections += len(r.Leaders)
			}
			if committed < seeds*50 {
				t.Fatalf("only %d entries committed over %d runs; the cluster is barely making progress", committed, seeds)
			}
			t.Logf("%d seeds: %d entries committed, %d leaders elected, no violations", seeds, committed, elections)
		})
	}
}

func TestHealthyClusterElectsOnceAndServesClients(t *testing.T) {
	r := Run(Config{Nodes: 5, Seed: 3, Steps: 1000})
	if !r.OK() {
		t.Fatal(describe(r))
	}
	if r.MaxTerm > 2 {
		t.Fatalf("a fault-free cluster went through %d terms", r.MaxTerm)
	}
	if r.Completed < 100 || r.Completed > r.Requests+1 {
		t.Fatalf("completed %d of %d requests", r.Completed, r.Requests)
	}
}

func TestSameSeedSameRun(t *testing.T) {
	cfg := Config{Nodes: 5, Seed: 42, Steps: 1500, Faults: mustFaults(t, "all")}
	a, b := Run(cfg), Run(cfg)
	if a.Fingerprint != b.Fingerprint || !slices.Equal(a.Timeline, b.Timeline) {
		t.Fatal("two runs with the same seed diverged; the simulation is not deterministic")
	}
	cfg.Seed = 43
	if c := Run(cfg); c.Fingerprint == a.Fingerprint {
		t.Fatal("different seeds produced the same run")
	}
}

// The harness must catch real bugs, or its green runs mean nothing.

func TestCatchesMissingFsync(t *testing.T) {
	t.Parallel()
	r := Run(Config{Nodes: 3, Seed: 1, Steps: 1500, Faults: mustFaults(t, "crash"), Bug: BugNoSync})
	if r.Counts[Durability] == 0 {
		t.Fatalf("skipping fsync went unnoticed\n%s", describe(r))
	}
	// The durability check is the early warning. The real damage, nodes
	// applying different commands, needs an unlucky crash; find a seed with one.
	for seed := int64(1); seed <= 100; seed++ {
		r := Run(Config{Nodes: 5, Seed: seed, Steps: 3000, Faults: mustFaults(t, "crash"), Bug: BugNoSync})
		if r.Counts[StateMachineSafety] > 0 {
			t.Logf("seed %d: without fsync, nodes diverged:\n%s", seed, describe(r))
			return
		}
	}
	t.Fatal("no seed showed divergence without fsync")
}

func TestKVDeduplicatesRetries(t *testing.T) {
	kv := NewKV()
	put := func(seq int, v string) bool {
		_, fresh := kv.Apply(raft.Entry{Type: raft.EntryNormal, Data: Command{Client: 1, Seq: seq, Key: "k", Value: v}.encode()})
		return fresh
	}
	if !put(1, "a") || put(1, "a") || !put(2, "b") || put(1, "stale") {
		t.Fatal("dedup by (client, seq) is wrong")
	}
	if v, _ := kv.Get("k"); v != "b" {
		t.Fatalf("k = %q, want b", v)
	}
}

func TestParseFaults(t *testing.T) {
	f := mustFaults(t, "partition,crash")
	if f.String() != "partition,crash" {
		t.Fatalf("round trip gave %q", f)
	}
	if _, err := ParseFaults("meteor"); err == nil {
		t.Fatal("unknown fault accepted")
	}
}

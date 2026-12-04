// Command sim runs one seeded Raft simulation (or a sweep of seeds) and
// prints a timeline, a summary and the invariant verdicts.
//
//	go run ./cmd/sim -nodes=5 -seed=7 -faults=partition,crash -steps=5000
package main

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/PrakashLalwani/raft-lite/sim"
)

func main() {
	nodes := flag.Int("nodes", 5, "cluster size")
	seed := flag.Int64("seed", 1, "random seed; the same seed replays the same run")
	steps := flag.Int("steps", 5000, "steps (ticks) of faulty operation before healing")
	faults := flag.String("faults", "partition,crash", "comma list: drop, reorder, partition, crash, all, none")
	bug := flag.String("bug", "", "inject a known bug to watch the checker catch it: nosync")
	sweep := flag.Int("sweep", 0, "run this many seeds starting at -seed and print one line each")
	events := flag.Int("events", 40, "timeline lines to print (0 = all)")
	flag.Parse()

	f, err := sim.ParseFaults(*faults)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	switch sim.Bug(*bug) {
	case sim.NoBug, sim.BugNoSync:
	default:
		fmt.Fprintf(os.Stderr, "unknown bug %q\n", *bug)
		os.Exit(2)
	}
	if *nodes < 1 {
		fmt.Fprintln(os.Stderr, "need at least one node")
		os.Exit(2)
	}
	cfg := sim.Config{Nodes: *nodes, Seed: *seed, Steps: *steps, Faults: f, Bug: sim.Bug(*bug)}

	if *sweep > 0 {
		os.Exit(runSweep(cfg, *sweep))
	}
	r := sim.Run(cfg)
	printReport(r, *events)
	if !r.OK() {
		os.Exit(1)
	}
}

func runSweep(cfg sim.Config, n int) int {
	failed, first := 0, cfg.Seed
	for i := 0; i < n; i++ {
		cfg.Seed = first + int64(i)
		r := sim.Run(cfg)
		verdict := "ok"
		if !r.OK() {
			failed++
			var bad []string
			for _, inv := range sim.Invariants {
				if r.Counts[inv] > 0 {
					bad = append(bad, inv)
				}
			}
			verdict = "VIOLATED: " + strings.Join(bad, ", ")
		}
		fmt.Printf("seed %-6d terms %-4d commits %-5d %s\n", cfg.Seed, r.MaxTerm, r.Committed, verdict)
	}
	fmt.Printf("\n%d/%d seeds passed\n", n-failed, n)
	if failed > 0 {
		return 1
	}
	return 0
}

func printReport(r *sim.Report, maxEvents int) {
	c := r.Config
	bug := ""
	if c.Bug != sim.NoBug {
		bug = fmt.Sprintf("  bug=%s (deliberately unsafe)", c.Bug)
	}
	fmt.Printf("raft-lite simulation  nodes=%d seed=%d steps=%d faults=%s%s\n\n", c.Nodes, c.Seed, c.Steps, c.Faults, bug)

	fmt.Println("Timeline")
	shown := r.Timeline
	if maxEvents > 0 && len(shown) > maxEvents {
		shown = shown[:maxEvents]
	}
	for _, e := range shown {
		fmt.Printf("  t=%-6d %s\n", e.At, e.Text)
	}
	if len(shown) < len(r.Timeline) {
		fmt.Printf("  ... %d more events (use -events=0 to see all)\n", len(r.Timeline)-len(shown))
	}

	fmt.Println("\nSummary")
	terms := make([]uint64, 0, len(r.Leaders))
	for t := range r.Leaders {
		terms = append(terms, t)
	}
	slices.Sort(terms)
	var per []string
	for _, t := range terms {
		per = append(per, fmt.Sprintf("%d:n%d", t, r.Leaders[t]))
	}
	fmt.Printf("  terms reached        %d (%d had a leader; the others were elections nobody won)\n", r.MaxTerm, len(terms))
	fmt.Printf("  leader per term      %s\n", wrap(per, 8, "                       "))
	fmt.Printf("  committed entries    %d (%d client commands, %d leader no-ops)\n", r.Committed, r.Committed-r.Noops, r.Noops)
	fmt.Printf("  client requests      %d sent, %d completed, %d leader redirects, %d timeouts retried\n", r.Requests, r.Completed, r.Redirects, r.Retries)
	fmt.Printf("  messages             %d sent, %d delivered, %d dropped, %d duplicated\n", r.Sent, r.Delivered, r.Dropped, r.Duplicated)
	if r.RecoveredIn > 0 {
		fmt.Printf("  recovery             faults stopped at t=%d; a new write reached every node %d steps later\n", r.HealedAt, r.RecoveredIn)
	}
	fmt.Printf("  run fingerprint      %016x (same seed, same fingerprint)\n", r.Fingerprint)

	fmt.Println("\nInvariants")
	for _, inv := range sim.Invariants {
		if r.Counts[inv] == 0 {
			fmt.Printf("  PASS  %s\n", inv)
			continue
		}
		fmt.Printf("  FAIL  %s (%d violations)\n", inv, r.Counts[inv])
		for _, v := range r.Violations[inv] {
			fmt.Printf("          %s\n", v)
		}
	}
}

func wrap(items []string, perLine int, indent string) string {
	var b strings.Builder
	for i, it := range items {
		if i > 0 && i%perLine == 0 {
			b.WriteString("\n" + indent)
		} else if i > 0 {
			b.WriteString("  ")
		}
		b.WriteString(it)
	}
	if b.Len() == 0 {
		return "-"
	}
	return b.String()
}

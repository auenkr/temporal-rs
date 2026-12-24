// Program historyref drives the mutable state of the pinned Go server with random operations and
// writes what they did as JSON, one case per line, for tests/go_compat.rs.
//
// Usage: historyref <seed> <number of cases> <output>
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
)

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: historyref <seed> <number of cases> <output>")
		os.Exit(2)
	}
	seed, err := strconv.ParseInt(os.Args[1], 10, 64)
	must(err)
	count, err := strconv.Atoi(os.Args[2])
	must(err)
	file, err := os.Create(os.Args[3])
	must(err)
	out := bufio.NewWriterSize(file, 1<<20)
	encoder := json.NewEncoder(out)

	world := newWorld()
	operations := make(map[string]int)
	failures := make(map[string]int)
	panics := make(map[string]int)
	written := 0
	// Keep the cases that exposed heartbeat accounting, tombstone order,
	// grouped cancellations, nested sync tasks and workflow unpause.
	regressions := []int64{
		51485202269144975, 51485202269143638, 51485202269145800,
		51499567270238397, 51499567270239893,
	}
	for i := range count + len(regressions) {
		caseSeed := seed*1_000_003 + int64(i)
		if i >= count {
			caseSeed = regressions[i-count]
		}
		c, panicked := runCase(world, caseSeed)
		if panicked != "" {
			if i >= count {
				panic(fmt.Sprintf("regression case %d: %s", caseSeed, panicked))
			}
			// The input was not valid enough for the Go server.
			panics[panicked]++
			continue
		}
		for _, step := range c.Steps {
			operations[step.Op]++
			if step.Error != nil {
				failures[step.Op+": "+step.Error.Message]++
			}
		}
		must(encoder.Encode(c))
		written++
	}
	must(out.Flush())
	must(file.Close())

	report := json.NewEncoder(os.Stderr)
	report.SetIndent("", "  ")
	must(report.Encode(map[string]any{
		"Written":    written,
		"Operations": operations,
		"Errors":     failures,
		"Panics":     panics,
	}))
	if (written-len(regressions))*10 < count*9 {
		fmt.Fprintln(os.Stderr, "too many cases were dropped")
		os.Exit(1)
	}
}

func runCase(w *world, seed int64) (c *testCase, panicked string) {
	g := &generator{world: w, rng: rand.New(rand.NewSource(seed))}
	g.out.Seed = seed
	defer func() {
		if r := recover(); r != nil {
			panicked = fmt.Sprintf("%s: %v", g.current, r)
		}
	}()
	g.run()
	return &g.out, ""
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

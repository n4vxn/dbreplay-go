// Command dbreplay captures a concurrent workload and replays it under three
// scheduling policies, printing a comparison table.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/n4vxn/dbreplay-go/pkg/capture"
	"github.com/n4vxn/dbreplay-go/pkg/engine"
	"github.com/n4vxn/dbreplay-go/pkg/replay"
)

func main() {
	sessions := flag.Int("sessions", 8, "concurrent capture sessions")
	ops := flag.Int("ops", 2000, "operations per session")
	workers := flag.Int("workers", 8, "replay workers")
	seed := flag.Int64("seed", 42, "capture RNG seed")
	flag.Parse()

	store := engine.New()
	start := time.Now()
	calls, err := capture.Capture(store, *sessions, *ops, *seed)
	check(err)
	captureTime := time.Since(start)
	var buf bytes.Buffer
	check(capture.Encode(calls, &buf))
	size := buf.Len()
	trace, err := capture.Decode(&buf)
	check(err)
	fmt.Printf("captured %d calls across %d sessions in %s (%d bytes on the wire)\n",
		len(calls), *sessions, round(captureTime), size)

	modes := []replay.Mode{replay.ModeSCN, replay.ModeUnthrottled, replay.ModeSerial}
	results := make([]replay.Stats, len(modes))
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "mode\tops\ttime\tops/sec\tp95\tdivergence")
	for i, mode := range modes {
		results[i] = replay.Replay(trace, mode, *workers)
		s := results[i]
		fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%s\t%d\n",
			mode, s.Ops, round(s.Elapsed), int64(s.Throughput), round(s.P95), s.Divergence)
	}
	tw.Flush()
	scn, unthrottled, serial := results[0], results[1], results[2]
	fmt.Printf("state hash  scn=%08x  unthrottled=%08x  serial=%08x\n",
		scn.StateHash, unthrottled.StateHash, serial.StateHash)
	fmt.Printf("\nSCN waits kept reads consistent (%d divergences) at %.0f%% of unthrottled throughput; serial was slowest at %.0f%%.\n",
		scn.Divergence, 100*scn.Throughput/unthrottled.Throughput, 100*serial.Throughput/unthrottled.Throughput)
}

func round(d time.Duration) string {
	if d < time.Millisecond {
		return d.Round(100 * time.Nanosecond).String()
	}
	return d.Round(10 * time.Microsecond).String()
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "dbreplay:", err)
		os.Exit(1)
	}
}

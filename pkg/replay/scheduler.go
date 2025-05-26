// Package replay executes a captured trace against a fresh store and reports
// how faithfully a scheduling policy reproduces the captured observations.
package replay

import (
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/n4vxn/dbreplay-go/pkg/capture"
	"github.com/n4vxn/dbreplay-go/pkg/engine"
)

// Mode selects a replay scheduling policy.
type Mode int

const (
	// ModeSCN waits for each call's recorded WaitForSCN before running it.
	ModeSCN Mode = iota
	// ModeUnthrottled runs calls as workers pick them up, ignoring SCNs.
	ModeUnthrottled
	// ModeSerial runs the trace in order on a single worker.
	ModeSerial
)

// String returns the short name used in reports.
func (m Mode) String() string { return [...]string{"scn", "unthrottled", "serial"}[m] }

// Stats summarises one replay run.
type Stats struct {
	Ops        int
	Elapsed    time.Duration
	Throughput float64
	P95        time.Duration
	Divergence int
	StateHash  uint64
}

// Replay executes calls against a fresh store under the chosen policy. workers
// bounds concurrency; ModeSerial always runs on one worker.
func Replay(calls []capture.Call, mode Mode, workers int) Stats {
	if workers < 1 || mode == ModeSerial {
		workers = 1
	}
	store := engine.New()
	latencies := make([][]time.Duration, workers)
	var cursor, diverged int64
	next := int64(1) // captured writes own consecutive SCNs starting at 1
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			local := make([]time.Duration, 0, len(calls)/workers+1)
			for {
				i := int(atomic.AddInt64(&cursor, 1)) - 1
				if i >= len(calls) {
					break
				}
				call, began := calls[i], time.Now()
				if mode == ModeSCN {
					store.WaitFor(call.WaitForSCN)
				}
				if call.Op == capture.Write {
					if mode == ModeSCN {
						applyInOrder(store, &next, call)
					} else {
						store.Apply(call.Key, call.Val, call.CommitSCN)
					}
				} else {
					at := call.WaitForSCN
					if mode == ModeUnthrottled {
						at = store.SCN()
					}
					if val, ok := store.GetAt(call.Key, at); engine.HashValue(val, ok) != call.ResultHash {
						atomic.AddInt64(&diverged, 1)
					}
				}
				local = append(local, time.Since(began))
			}
			latencies[w] = local
		}(w)
	}
	wg.Wait()
	return stats(len(calls), time.Since(start), latencies, int(diverged), store.Hash())
}

// applyInOrder applies a write once all earlier commits have landed.
func applyInOrder(store *engine.Store, next *int64, call capture.Call) {
	for atomic.LoadInt64(next) != call.CommitSCN {
		runtime.Gosched()
	}
	store.Apply(call.Key, call.Val, call.CommitSCN)
	atomic.StoreInt64(next, call.CommitSCN+1)
}

func stats(ops int, elapsed time.Duration, latencies [][]time.Duration, diverged int, hash uint64) Stats {
	var all []time.Duration
	for _, local := range latencies {
		all = append(all, local...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	var p95 time.Duration
	if len(all) > 0 {
		p95 = all[len(all)*95/100]
	}
	return Stats{ops, elapsed, float64(ops) / elapsed.Seconds(), p95, diverged, hash}
}

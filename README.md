# dbreplay-go

A small, standard-library-only Go implementation of the core idea behind Oracle
Database Replay: capture a concurrent workload once, then replay it against a
fresh database while preserving both session concurrency and the dependencies
between calls.

Reference: Romain Colle, Leonidas Galanis, Supiti Buranawatanachoke,
Stratos Papadomanolakis, Yujun Wang. "Oracle Database Replay." PVLDB
2(2): 1542–1545, 2009.

## Why SCNs

Every captured call records the system change number (SCN) it waited for and,
for writes, the SCN at which it committed. A replay that ignores those SCNs can
run faster, but a read may then observe a value written later in the original
timeline. The workload is no longer a faithful reproduction, even if the final
data converges.

The scheduler therefore holds a call until the replay store's watermark reaches
its `WaitForSCN`. Calls whose dependencies are already satisfied run in
parallel, so independent sessions still overlap.

## Flow

```
production workload
       |
       v
 capture (concurrent sessions, per-call WaitForSCN / CommitSCN)
       |
       v
 binary trace (length-prefixed records)
       |
       v
 replay scheduler
   |          |          |
   v          v          v
  scn     unthrottled   serial
   |          |          |
   +----------+----------+
              |
              v
   ops/sec, p95 latency, read divergence
```

## Replay modes

- **scn** — dependency aware. A call waits for its recorded `WaitForSCN`;
  writes are applied in commit order so the watermark has no gaps. Reads see
  the same snapshots as production.
- **unthrottled** — SCNs are ignored and calls run as workers pick them up.
  Reads use the store's current SCN, so they often observe writes from the
  future. Fast, but divergent.
- **serial** — one worker in trace order. Correct, but it gives up the
  concurrency the captured workload had.

Divergence counts reads whose result hash differs from the captured one.

## Layout

| Path | Role |
|---|---|
| `pkg/engine/mvcc.go` | in-memory versioned store and SCN watermark |
| `pkg/capture/capture.go` | concurrent capture sessions and trace encoding |
| `pkg/replay/scheduler.go` | `scn`, `unthrottled`, and `serial` replay |
| `cmd/dbreplay/main.go` | capture, replay, and comparison table |

## Run

```
go run ./cmd/dbreplay -sessions 8 -ops 2000 -workers 8 -seed 42
```

| Flag | Default | Meaning |
|---|---:|---|
| `-sessions` | 8 | concurrent capture sessions |
| `-ops` | 2000 | operations per session |
| `-workers` | 8 | replay workers |
| `-seed` | 42 | capture RNG seed |

The store is in memory and values carry an 8 KiB row body so that hashing a
read result has a realistic cost. Timings depend on the machine.

## Measured output

Run on this machine with the default flags:

```
captured 16000 calls across 8 sessions in 40.22ms (32761814 bytes on the wire)
mode         ops    time     ops/sec  p95     divergence
scn          16000  20.95ms  763709   46.8µs  0
unthrottled  16000  15.87ms  1008215  10.8µs  1739
serial       16000  21.56ms  741974   2µs     0
state hash  scn=1f4377e8  unthrottled=1f4377e8  serial=1f4377e8

SCN waits kept reads consistent (0 divergences) at 76% of unthrottled throughput; serial was slowest at 74%.
```

SCN replay reproduces every captured read at a modest throughput cost versus
unthrottled replay; serial replay is slowest because it discards concurrency.
All three modes converge to the same final state digest, which shows that
correct final data alone does not prove a faithful replay.

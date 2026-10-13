# One-to-One Ring Buffer Benchmark and Linux Qualification

## Scope

This gate measures the Agrona-compatible `ringbuffer.OneToOne` implementation.
It does not qualify a matching capacity, a matching owner loop, process-to-process
transport, or a production deployment. Matching must still derive byte capacity
from its approved slot budget and maximum payload with checked arithmetic.

The ordinary benchmark uses three payload sizes: 8 bytes, 64 bytes, and the
ring maximum. It covers the legal 16-byte minimum data capacity, a 1 MiB typical
capacity, and a 16 MiB upper-case candidate. The 16 MiB case is only a benchmark
case. It is not an approved production maximum and grants no matching capacity
qualification.

## Ordinary benchmark

Run on any supported development host:

```bash
go test ./aeron/ringbuffer -run '^$' -bench '^BenchmarkOneToOne' -benchmem
```

The suite includes producer-only operation with simulated consumer release,
consumer-only delivery with an in-timer fixture reset, two-goroutine steady
state, `TryClaim`/`Commit`, and full-to-recovery. Every steady-state benchmark
calls `ReportAllocs`. The regular
test `TestOneToOneSteadyStateOperationsAllocateNothing` separately fails unless
initialized `Write`/`Read` and `TryClaim`/`Commit`/`Read` each remain at zero
allocations per operation.

Ordinary benchmark results are diagnostic. They do not establish production
qualification because the threads are not pinned to reserved physical cores.

## Linux qualification preconditions

The qualification runner accepts only Linux amd64 or arm64. The operator must:

1. Reserve two logical CPU IDs exclusively for the run.
2. Select CPUs on distinct physical cores. The script rejects sibling threads.
3. Disable or control frequency scaling and competing system work according to
   the machine's benchmark runbook.
4. Use the same machine, CPU IDs, Go version, warmup, duration, capacity, and
   payload when creating and comparing a baseline.
5. Run from a clean Git worktree. Modified and untracked files are rejected so
   the recorded commit identifies the exact code under test. Failure to inspect
   Git status is also a rejection, never evidence of a clean tree.

The test locks both workers to OS threads and calls `SchedSetaffinity`. It busy
spins during transfer. It reports throughput, p50, p99, p99.9, maximum one-way
in-process latency, and the total number of full observations. Time controls the
benchmark interval only; it does not affect message identity or correctness.

## Bootstrap a baseline candidate

The first run records evidence but never grants qualification:

```bash
./scripts/qualify-spsc-linux.sh \
  --producer-cpu 2 --consumer-cpu 4 \
  --warmup 15s --duration 30s \
  --record-candidate /tmp/spsc-candidate.json
```

The JSON is written to a unique temporary file in the destination directory,
synced, closed, atomically renamed, and followed by a directory sync. An error
after rename means the replacement may be visible but its crash durability was
not confirmed; the run fails and must not be treated as evidence. The JSON and
terminal output are explicitly marked `NOT_QUALIFIED`. Review and
freeze this file before using it as a baseline. Freezing it is an operational
approval step; it does not retroactively make that candidate a PASS.

## Compare against a frozen baseline

The first approved gate is fixed at 10 percent for throughput and latency:

```bash
./scripts/qualify-spsc-linux.sh \
  --producer-cpu 2 --consumer-cpu 4 \
  --warmup 15s --duration 30s \
  --baseline /path/to/approved-baseline.json \
  --max-throughput-regression-percent 10 \
  --max-latency-regression-percent 10 \
  --output /tmp/spsc-result.json
```

The runner fails closed when a required argument or metric is absent, the
platform or physical-core checks fail, parameters differ from the baseline, or
the candidate throughput is more than 10 percent lower. It also fails when p50,
p99, or p99.9 is more than 10 percent higher. Maximum latency and full count are
always reported but do not gate because maximum is highly sensitive to host
interrupts. The script first runs the deterministic 3,000,000-message race
stress tests, then the pinned measurement.

amd64 and arm64 require separate runs on real target machines. Cross-compiling
the test binary proves only build compatibility and must be recorded as
`NOT_QUALIFIED` for an architecture that was not run.

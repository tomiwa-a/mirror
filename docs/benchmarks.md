# Benchmarks

Measured, not targeted. Run them with `make bench`. Figures below are the median of three runs.

**Hardware:** Apple M4 (10 cores), macOS, `darwin/arm64`, Go 1.26.11. Numbers vary by machine; rerun before quoting them.

| Benchmark | What it measures | Result |
|---|---|---|
| `BenchmarkDecodeInsert` | pgoutput `INSERT` frame to `Event` (text format, 6 columns) | ~2.0 µs/op, 80 MB/s, 42 allocs |
| `BenchmarkEnvelopeMarshal` | `Event` to JSON | ~1.1 µs/op, 3 allocs |
| `BenchmarkPipeline1Lane` | submit → route → lane → worker → watermark, no-op sink, one aggregate | ~1.0 µs/event |
| `BenchmarkPipeline1kLanes` | same, spread over 1,000 aggregates | ~1.4 µs/event |
| `BenchmarkPipeline10kLanes` | same, spread over 10,000 aggregates | ~1.4 µs/event |

## Reading them

- The pipeline cost per event is flat from 1 to 10,000 lanes. Lane count is not the bottleneck; the sink is.
- A decoded, delivered event costs a few microseconds inside Mirror. With a real sink that is network-bound, throughput is set by sink latency and concurrency (`workers`, and `concurrency` per webhook endpoint), not by Mirror.
- These are in-process numbers with a no-op sink. They exclude Postgres, the network, and the dead-letter store.

## What is not measured

End-to-end throughput against a real Postgres and NATS has not been benchmarked. The integration suite delivers a few hundred events, which proves correctness but is not a throughput test.

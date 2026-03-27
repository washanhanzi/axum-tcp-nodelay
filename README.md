# axum-tcp-nodelay

Minimal standalone repro for an HTTP/2 latency regression seen when accepted sockets are
wrapped with `axum::serve(...).tap_io(|tcp_stream| tcp_stream.set_nodelay(true))`.

This repo intentionally removes `connectrpc` and serves a single axum route that returns a
manual gRPC-like unary response:

- `content-type: application/grpc`
- a small length-prefixed body
- `grpc-status: 0` trailers

The benchmark client opens one plaintext HTTP/2 connection and issues concurrent unary
requests against three server modes:

- `axum::serve`
- `axum::serve + tap_io`
- `axum::serve + nodelay`

Run:

```bash
cargo run --release -- 16 1000 3000
```

GitHub Actions:

- pushing to branch `bench` runs `.github/workflows/bench.yml` on `ubuntu-latest`
- the workflow writes the benchmark output to the job summary and uploads `benchmark-results`

Arguments are:

1. concurrency
2. warmup milliseconds
3. measurement milliseconds

Observed on this machine on March 27, 2026:

```text
$ cargo run --release -- 16 1000 3000
Mode                    Concurrency   Requests/sec     p50 (ms)     p99 (ms)
------------------------------------------------------------------------------
axum::serve                      16          27781         0.23         0.66
axum::serve + tap_io             16          48252         0.21         0.50
axum::serve + nodelay            16           2129         0.41        42.51

$ cargo run --release -- 64 1000 3000
Mode                    Concurrency   Requests/sec     p50 (ms)     p99 (ms)
------------------------------------------------------------------------------
axum::serve                      64          50054         1.28         1.74
axum::serve + tap_io             64          47661         1.30         1.81
axum::serve + nodelay            64           2874        42.00        44.27

$ cargo run --release -- 256 1000 3000
Mode                    Concurrency   Requests/sec     p50 (ms)     p99 (ms)
------------------------------------------------------------------------------
axum::serve                     256          48139         5.16         7.09
axum::serve + tap_io            256          47011         5.15         7.44
axum::serve + nodelay           256          41098         5.32        47.93
```

This reproduces the same qualitative behavior as the earlier benchmark without any
`connectrpc` code in the server path.

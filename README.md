# axum-tcp-nodelay

Minimal standalone diagnostic harness for isolating HTTP/2 tail-latency behavior around
`TCP_NODELAY`, axum, and hyper.

The repo now splits the benchmark into separate processes:

- `server`: starts one transport stack on an ephemeral port and prints the bound address
- `client`: benchmarks one stack against a running server and prints a JSON result
- `driver`: spawns the server and client as separate processes and runs a diagnostic matrix

The transport ladder currently covers:

- `raw-tcp`
- `hyper-http1`
- `hyper-http2`
- `hyper-grpc`
- `axum-http2`
- `axum-grpc`

The matrix varies:

- server socket mode: `default`, `noop`, `nodelay`
- client socket mode: `default`, `nodelay`
- connection pattern: one shared connection or one connection per worker

Run locally:

```bash
cargo build --release --bins
target/release/driver --concurrency 16,64,256 --warmup-ms 1000 --measure-ms 3000
```

GitHub Actions:

- pushing to branch `bench` runs `.github/workflows/bench.yml` on `ubuntu-latest`
- the workflow builds all binaries, runs the driver matrix, writes the full output to the job summary, and uploads `diagnostic-results`

Current local findings from the split-process harness:

- `hyper-http1` stays clean, so the benchmark architecture itself is not enough to explain the `~40 ms` tail
- one shared HTTP/2 connection with client-side defaults can show a `~40 ms` p99 at low concurrency
- enabling `TCP_NODELAY` on the client side fixes that single-connection HTTP/2 case locally
- enabling `TCP_NODELAY` on accepted server sockets makes the HTTP/2 cases much worse
- one-request-per-connection HTTP/2 also shows the `~40 ms` tail with client-side defaults

That points away from `connectrpc` or axum alone and toward a transport-level interaction
between HTTP/2 request patterns and TCP delayed-ACK / tiny-write behavior.

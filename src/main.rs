use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::header::{CONTENT_TYPE, TE};
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::serve::ListenerExt;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http2;
use hyper_util::rt::{TokioExecutor, TokioIo};

const MAX_LATENCY_SAMPLES: usize = 250_000;
const REQUEST_PAYLOAD: &[u8] = b"axum tcp nodelay repro";
const URI: &str = "http://localhost/grpc.Echo/Unary";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ServerMode {
    Axum,
    TapIoNoop,
    TapIoNodelay,
}

impl ServerMode {
    fn label(self) -> &'static str {
        match self {
            Self::Axum => "axum::serve",
            Self::TapIoNoop => "axum::serve + tap_io",
            Self::TapIoNodelay => "axum::serve + nodelay",
        }
    }
}

struct BenchResult {
    mode: ServerMode,
    concurrency: usize,
    rps: f64,
    p50_us: u64,
    p99_us: u64,
}

fn grpc_frame(payload: &[u8]) -> Bytes {
    let mut frame = Vec::with_capacity(payload.len() + 5);
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    Bytes::from(frame)
}

fn grpc_payload(frame: &[u8]) -> Bytes {
    if frame.len() < 5 {
        return Bytes::new();
    }

    let payload_len = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
    let payload_end = 5usize.saturating_add(payload_len).min(frame.len());
    Bytes::copy_from_slice(&frame[5..payload_end])
}

async fn grpc_echo(request: Request) -> impl IntoResponse {
    let collected = request
        .into_body()
        .collect()
        .await
        .expect("failed to read request body");
    let payload = grpc_payload(&collected.to_bytes());

    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));

    let body = Full::new(grpc_frame(&payload))
        .with_trailers(async move { Some(Ok::<HeaderMap, std::convert::Infallible>(trailers)) });

    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/grpc")
        .body(Body::new(body))
        .expect("failed to build grpc-like response")
}

async fn start_server(
    mode: ServerMode,
) -> anyhow::Result<(std::net::SocketAddr, tokio::task::JoinHandle<()>)> {
    let app = Router::new().route("/grpc.Echo/Unary", post(grpc_echo));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        match mode {
            ServerMode::Axum => {
                let _ = axum::serve(listener, app).await;
            }
            ServerMode::TapIoNoop => {
                let listener = listener.tap_io(|_tcp_stream| {});
                let _ = axum::serve(listener, app).await;
            }
            ServerMode::TapIoNodelay => {
                let listener = listener.tap_io(|tcp_stream| {
                    let _ = tcp_stream.set_nodelay(true);
                });
                let _ = axum::serve(listener, app).await;
            }
        }
    });

    Ok((addr, handle))
}

async fn open_connection(
    addr: std::net::SocketAddr,
) -> anyhow::Result<hyper::client::conn::http2::SendRequest<Full<Bytes>>> {
    let stream = tokio::net::TcpStream::connect(addr).await?;
    let io = TokioIo::new(stream);
    let (sender, conn) = http2::Builder::new(TokioExecutor::new())
        .handshake(io)
        .await
        .context("http2 handshake failed")?;

    tokio::spawn(async move {
        let _ = conn.await;
    });

    Ok(sender)
}

async fn run_request(
    mut sender: hyper::client::conn::http2::SendRequest<Full<Bytes>>,
    frame: Bytes,
) -> anyhow::Result<()> {
    sender.ready().await?;
    let request = http::Request::builder()
        .method("POST")
        .uri(URI)
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(frame))?;

    let response = sender.send_request(request).await?;
    let status = response.status();
    if status != StatusCode::OK {
        anyhow::bail!("unexpected HTTP status {status}");
    }

    let headers = response.headers().clone();
    let trailers = response
        .into_body()
        .collect()
        .await
        .context("failed to read response body")?
        .trailers()
        .cloned()
        .unwrap_or_default();

    let grpc_status = trailers
        .get("grpc-status")
        .or_else(|| headers.get("grpc-status"))
        .and_then(|value| value.to_str().ok())
        .unwrap_or("0");
    if grpc_status != "0" {
        anyhow::bail!("unexpected grpc-status {grpc_status}");
    }

    Ok(())
}

async fn bench_mode(
    mode: ServerMode,
    concurrency: usize,
    warmup: Duration,
    measurement: Duration,
) -> anyhow::Result<BenchResult> {
    let (addr, handle) = start_server(mode).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let sender = open_connection(addr).await?;
    let frame = grpc_frame(REQUEST_PAYLOAD);
    let running = Arc::new(AtomicBool::new(true));
    let completed = Arc::new(AtomicU64::new(0));
    let latencies = Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(
        MAX_LATENCY_SAMPLES.min(measurement.as_secs() as usize * 50_000),
    )));

    let mut workers = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let sender = sender.clone();
        let frame = frame.clone();
        let running = Arc::clone(&running);
        let completed = Arc::clone(&completed);
        let latencies = Arc::clone(&latencies);
        workers.push(tokio::spawn(async move {
            while running.load(Ordering::Relaxed) {
                let start = Instant::now();
                if run_request(sender.clone(), frame.clone()).await.is_ok() {
                    let elapsed = start.elapsed();
                    let count = completed.fetch_add(1, Ordering::Relaxed);
                    if count.is_multiple_of(10) {
                        let mut samples = latencies.lock().await;
                        if samples.len() < MAX_LATENCY_SAMPLES {
                            samples.push(elapsed.as_micros() as u64);
                        }
                    }
                }
            }
        }));
    }

    tokio::time::sleep(warmup).await;
    completed.store(0, Ordering::Relaxed);
    latencies.lock().await.clear();
    let measure_start = Instant::now();

    tokio::time::sleep(measurement).await;
    running.store(false, Ordering::Relaxed);
    let elapsed = measure_start.elapsed();

    for worker in workers {
        let _ = worker.await;
    }

    handle.abort();

    let total = completed.load(Ordering::Relaxed);
    let rps = total as f64 / elapsed.as_secs_f64();
    let mut samples = latencies.lock().await;
    samples.sort_unstable();

    let p50_us = if samples.is_empty() {
        0
    } else {
        samples[samples.len() / 2]
    };
    let p99_us = if samples.is_empty() {
        0
    } else {
        samples[samples.len() * 99 / 100]
    };

    Ok(BenchResult {
        mode,
        concurrency,
        rps,
        p50_us,
        p99_us,
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let concurrency = args
        .get(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(16);
    let warmup_ms = args
        .get(2)
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000);
    let measure_ms = args
        .get(3)
        .and_then(|value| value.parse().ok())
        .unwrap_or(3_000);

    let warmup = Duration::from_millis(warmup_ms);
    let measurement = Duration::from_millis(measure_ms);
    let baseline = bench_mode(ServerMode::Axum, concurrency, warmup, measurement).await?;
    let tap_io = bench_mode(ServerMode::TapIoNoop, concurrency, warmup, measurement).await?;
    let nodelay = bench_mode(ServerMode::TapIoNodelay, concurrency, warmup, measurement).await?;

    println!(
        "{:<22} {:>12} {:>14} {:>12} {:>12}",
        "Mode", "Concurrency", "Requests/sec", "p50 (ms)", "p99 (ms)"
    );
    println!("{}", "-".repeat(78));
    for result in [baseline, tap_io, nodelay] {
        println!(
            "{:<22} {:>12} {:>14.0} {:>12.2} {:>12.2}",
            result.mode.label(),
            result.concurrency,
            result.rps,
            result.p50_us as f64 / 1_000.0,
            result.p99_us as f64 / 1_000.0,
        );
    }

    Ok(())
}

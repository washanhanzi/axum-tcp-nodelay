use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use anyhow::Context;
use bytes::Bytes;
use http::header::{CONTENT_TYPE, TE};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    BenchResult, ClientConfig, GRPC_URI, HTTP_URI, MAX_LATENCY_SAMPLES, REQUEST_PAYLOAD, Stack,
    grpc_frame, grpc_payload, percentile_us,
};

pub async fn run_client(config: ClientConfig) -> anyhow::Result<BenchResult> {
    anyhow::ensure!(
        config.connections > 0,
        "connections must be greater than zero"
    );
    anyhow::ensure!(
        config.concurrency > 0,
        "concurrency must be greater than zero"
    );

    match config.stack {
        Stack::RawTcp => bench_raw_tcp(config).await,
        Stack::HyperHttp1 => bench_http1(config).await,
        Stack::HyperHttp2 | Stack::AxumHttp2 => bench_http2_plain(config).await,
        Stack::HyperGrpc | Stack::AxumGrpc => bench_http2_grpc(config).await,
    }
}

async fn bench_raw_tcp(config: ClientConfig) -> anyhow::Result<BenchResult> {
    let mut connections = Vec::with_capacity(config.connections);
    for _ in 0..config.connections {
        connections.push(Arc::new(tokio::sync::Mutex::new(
            RawTcpConnection::connect(config.addr, config.client_nodelay).await?,
        )));
    }

    let running = Arc::new(AtomicBool::new(true));
    let completed = Arc::new(AtomicU64::new(0));
    let latencies = Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(
        MAX_LATENCY_SAMPLES.min(config.measurement.as_secs() as usize * 50_000),
    )));
    let first_error = Arc::new(tokio::sync::Mutex::new(None::<String>));

    let mut workers = Vec::with_capacity(config.concurrency);
    for worker_idx in 0..config.concurrency {
        let running = Arc::clone(&running);
        let completed = Arc::clone(&completed);
        let latencies = Arc::clone(&latencies);
        let first_error = Arc::clone(&first_error);
        let connection = Arc::clone(&connections[worker_idx % connections.len()]);

        workers.push(tokio::spawn(async move {
            while running.load(Ordering::Relaxed) {
                let start = Instant::now();
                let result = {
                    let mut connection = connection.lock().await;
                    connection.request(REQUEST_PAYLOAD).await
                };

                match result {
                    Ok(()) => {
                        record_latency(&completed, &latencies, start.elapsed().as_micros() as u64)
                            .await
                    }
                    Err(error) => {
                        running.store(false, Ordering::Relaxed);
                        let mut slot = first_error.lock().await;
                        if slot.is_none() {
                            *slot = Some(error.to_string());
                        }
                    }
                }
            }
        }));
    }

    finish_bench(config, running, completed, latencies, first_error, workers).await
}

async fn bench_http1(config: ClientConfig) -> anyhow::Result<BenchResult> {
    let mut connections = Vec::with_capacity(config.connections);
    for _ in 0..config.connections {
        connections.push(Arc::new(tokio::sync::Mutex::new(
            Http1Connection::connect(config.addr, config.client_nodelay).await?,
        )));
    }

    let running = Arc::new(AtomicBool::new(true));
    let completed = Arc::new(AtomicU64::new(0));
    let latencies = Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(
        MAX_LATENCY_SAMPLES.min(config.measurement.as_secs() as usize * 50_000),
    )));
    let first_error = Arc::new(tokio::sync::Mutex::new(None::<String>));

    let mut workers = Vec::with_capacity(config.concurrency);
    for worker_idx in 0..config.concurrency {
        let running = Arc::clone(&running);
        let completed = Arc::clone(&completed);
        let latencies = Arc::clone(&latencies);
        let first_error = Arc::clone(&first_error);
        let connection = Arc::clone(&connections[worker_idx % connections.len()]);

        workers.push(tokio::spawn(async move {
            while running.load(Ordering::Relaxed) {
                let start = Instant::now();
                let result = {
                    let mut connection = connection.lock().await;
                    connection.request(HTTP_URI, REQUEST_PAYLOAD).await
                };

                match result {
                    Ok(()) => {
                        record_latency(&completed, &latencies, start.elapsed().as_micros() as u64)
                            .await
                    }
                    Err(error) => {
                        running.store(false, Ordering::Relaxed);
                        let mut slot = first_error.lock().await;
                        if slot.is_none() {
                            *slot = Some(error.to_string());
                        }
                    }
                }
            }
        }));
    }

    finish_bench(config, running, completed, latencies, first_error, workers).await
}

async fn bench_http2_plain(config: ClientConfig) -> anyhow::Result<BenchResult> {
    let mut senders = Vec::with_capacity(config.connections);
    for _ in 0..config.connections {
        senders.push(Http2Connection::connect(config.addr, config.client_nodelay).await?);
    }

    run_h2_bench(config, senders, Http2RequestKind::Plain).await
}

async fn bench_http2_grpc(config: ClientConfig) -> anyhow::Result<BenchResult> {
    let mut senders = Vec::with_capacity(config.connections);
    for _ in 0..config.connections {
        senders.push(Http2Connection::connect(config.addr, config.client_nodelay).await?);
    }

    run_h2_bench(config, senders, Http2RequestKind::Grpc).await
}

async fn run_h2_bench(
    config: ClientConfig,
    senders: Vec<Http2Connection>,
    request_kind: Http2RequestKind,
) -> anyhow::Result<BenchResult> {
    let running = Arc::new(AtomicBool::new(true));
    let completed = Arc::new(AtomicU64::new(0));
    let latencies = Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(
        MAX_LATENCY_SAMPLES.min(config.measurement.as_secs() as usize * 50_000),
    )));
    let first_error = Arc::new(tokio::sync::Mutex::new(None::<String>));

    let mut workers = Vec::with_capacity(config.concurrency);
    for worker_idx in 0..config.concurrency {
        let running = Arc::clone(&running);
        let completed = Arc::clone(&completed);
        let latencies = Arc::clone(&latencies);
        let first_error = Arc::clone(&first_error);
        let sender = senders[worker_idx % senders.len()].sender.clone();

        workers.push(tokio::spawn(async move {
            while running.load(Ordering::Relaxed) {
                let start = Instant::now();
                let result = match request_kind {
                    Http2RequestKind::Plain => run_http2_plain_request(sender.clone()).await,
                    Http2RequestKind::Grpc => run_http2_grpc_request(sender.clone()).await,
                };

                match result {
                    Ok(()) => {
                        record_latency(&completed, &latencies, start.elapsed().as_micros() as u64)
                            .await
                    }
                    Err(error) => {
                        running.store(false, Ordering::Relaxed);
                        let mut slot = first_error.lock().await;
                        if slot.is_none() {
                            *slot = Some(error.to_string());
                        }
                    }
                }
            }
        }));
    }

    finish_bench(config, running, completed, latencies, first_error, workers).await
}

async fn finish_bench(
    config: ClientConfig,
    running: Arc<AtomicBool>,
    completed: Arc<AtomicU64>,
    latencies: Arc<tokio::sync::Mutex<Vec<u64>>>,
    first_error: Arc<tokio::sync::Mutex<Option<String>>>,
    workers: Vec<tokio::task::JoinHandle<()>>,
) -> anyhow::Result<BenchResult> {
    tokio::time::sleep(config.warmup).await;
    completed.store(0, Ordering::Relaxed);
    latencies.lock().await.clear();
    let measure_start = Instant::now();

    tokio::time::sleep(config.measurement).await;
    running.store(false, Ordering::Relaxed);
    let elapsed = measure_start.elapsed();

    for worker in workers {
        let _ = worker.await;
    }

    if let Some(error) = first_error.lock().await.take() {
        anyhow::bail!(error);
    }

    let total = completed.load(Ordering::Relaxed);
    let rps = total as f64 / elapsed.as_secs_f64();
    let mut samples = latencies.lock().await;
    let p50_us = percentile_us(&mut samples, 50, 100);
    let p99_us = percentile_us(&mut samples, 99, 100);

    Ok(BenchResult {
        stack: config.stack,
        server_socket: config.server_socket,
        client_nodelay: config.client_nodelay,
        connections: config.connections,
        concurrency: config.concurrency,
        rps,
        p50_us,
        p99_us,
    })
}

async fn record_latency(
    completed: &AtomicU64,
    latencies: &tokio::sync::Mutex<Vec<u64>>,
    elapsed_us: u64,
) {
    let count = completed.fetch_add(1, Ordering::Relaxed);
    if count.is_multiple_of(10) {
        let mut samples = latencies.lock().await;
        if samples.len() < MAX_LATENCY_SAMPLES {
            samples.push(elapsed_us);
        }
    }
}

struct RawTcpConnection {
    stream: tokio::net::TcpStream,
}

impl RawTcpConnection {
    async fn connect(addr: std::net::SocketAddr, client_nodelay: bool) -> anyhow::Result<Self> {
        let stream = tokio::net::TcpStream::connect(addr).await?;
        if client_nodelay {
            stream.set_nodelay(true)?;
        }
        Ok(Self { stream })
    }

    async fn request(&mut self, payload: &[u8]) -> anyhow::Result<()> {
        let frame_len = (payload.len() as u32).to_be_bytes();
        self.stream.write_all(&frame_len).await?;
        self.stream.write_all(payload).await?;
        self.stream.flush().await?;

        let mut response_len = [0u8; 4];
        self.stream.read_exact(&mut response_len).await?;
        let response_len = u32::from_be_bytes(response_len) as usize;
        let mut response = vec![0u8; response_len];
        self.stream.read_exact(&mut response).await?;
        anyhow::ensure!(response == payload, "unexpected raw tcp response payload");
        Ok(())
    }
}

struct Http1Connection {
    sender: http1::SendRequest<Full<Bytes>>,
}

impl Http1Connection {
    async fn connect(addr: std::net::SocketAddr, client_nodelay: bool) -> anyhow::Result<Self> {
        let stream = tokio::net::TcpStream::connect(addr).await?;
        if client_nodelay {
            stream.set_nodelay(true)?;
        }

        let (sender, conn) = http1::handshake(TokioIo::new(stream))
            .await
            .context("http1 handshake failed")?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        Ok(Self { sender })
    }

    async fn request(&mut self, uri: &str, payload: &[u8]) -> anyhow::Result<()> {
        self.sender.ready().await?;
        let request = http::Request::builder()
            .method("POST")
            .uri(uri)
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(Full::new(Bytes::copy_from_slice(payload)))?;

        let response = self.sender.send_request(request).await?;
        validate_plain_response(response, payload).await
    }
}

struct Http2Connection {
    sender: http2::SendRequest<Full<Bytes>>,
}

impl Http2Connection {
    async fn connect(addr: std::net::SocketAddr, client_nodelay: bool) -> anyhow::Result<Self> {
        let stream = tokio::net::TcpStream::connect(addr).await?;
        if client_nodelay {
            stream.set_nodelay(true)?;
        }

        let (sender, conn) = http2::Builder::new(TokioExecutor::new())
            .handshake(TokioIo::new(stream))
            .await
            .context("http2 handshake failed")?;
        tokio::spawn(async move {
            let _ = conn.await;
        });

        Ok(Self { sender })
    }
}

#[derive(Clone, Copy)]
enum Http2RequestKind {
    Plain,
    Grpc,
}

async fn run_http2_plain_request(
    mut sender: http2::SendRequest<Full<Bytes>>,
) -> anyhow::Result<()> {
    sender.ready().await?;
    let request = http::Request::builder()
        .method("POST")
        .uri(HTTP_URI)
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(Full::new(Bytes::copy_from_slice(REQUEST_PAYLOAD)))?;

    let response = sender.send_request(request).await?;
    validate_plain_response(response, REQUEST_PAYLOAD).await
}

async fn run_http2_grpc_request(mut sender: http2::SendRequest<Full<Bytes>>) -> anyhow::Result<()> {
    sender.ready().await?;
    let request = http::Request::builder()
        .method("POST")
        .uri(GRPC_URI)
        .header(CONTENT_TYPE, "application/grpc")
        .header(TE, "trailers")
        .body(Full::new(grpc_frame(REQUEST_PAYLOAD)))?;

    let response = sender.send_request(request).await?;
    validate_grpc_response(response).await
}

async fn validate_plain_response(
    response: http::Response<Incoming>,
    expected_payload: &[u8],
) -> anyhow::Result<()> {
    let status = response.status();
    anyhow::ensure!(
        status == http::StatusCode::OK,
        "unexpected HTTP status {status}"
    );

    let payload = response
        .into_body()
        .collect()
        .await
        .context("failed to read response body")?
        .to_bytes();
    anyhow::ensure!(
        payload.as_ref() == expected_payload,
        "unexpected response payload"
    );
    Ok(())
}

async fn validate_grpc_response(response: http::Response<Incoming>) -> anyhow::Result<()> {
    let status = response.status();
    anyhow::ensure!(
        status == http::StatusCode::OK,
        "unexpected HTTP status {status}"
    );

    let headers = response.headers().clone();
    let collected = response
        .into_body()
        .collect()
        .await
        .context("failed to read grpc response body")?;
    let trailers = collected.trailers().cloned().unwrap_or_default();
    let body = collected.to_bytes();

    let grpc_status = trailers
        .get("grpc-status")
        .or_else(|| headers.get("grpc-status"))
        .and_then(|value| value.to_str().ok())
        .unwrap_or("0");
    anyhow::ensure!(grpc_status == "0", "unexpected grpc-status {grpc_status}");
    anyhow::ensure!(
        grpc_payload(&body).as_ref() == REQUEST_PAYLOAD,
        "unexpected grpc response payload"
    );

    Ok(())
}

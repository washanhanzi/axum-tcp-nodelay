use std::net::SocketAddr;
use std::time::Duration;

use clap::ValueEnum;
use serde::{Deserialize, Serialize};

pub mod client;
pub mod server;

pub const HTTP_URI: &str = "http://localhost/echo";
pub const GRPC_URI: &str = "http://localhost/grpc.Echo/Unary";
pub const REQUEST_PAYLOAD: &[u8] = b"axum tcp nodelay repro";
pub const MAX_LATENCY_SAMPLES: usize = 250_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, ValueEnum)]
#[value(rename_all = "kebab-case")]
#[serde(rename_all = "kebab-case")]
pub enum Stack {
    RawTcp,
    HyperHttp1,
    HyperHttp2,
    HyperGrpc,
    AxumHttp2,
    AxumGrpc,
}

impl Stack {
    pub fn label(self) -> &'static str {
        match self {
            Self::RawTcp => "raw-tcp",
            Self::HyperHttp1 => "hyper-http1",
            Self::HyperHttp2 => "hyper-http2",
            Self::HyperGrpc => "hyper-grpc",
            Self::AxumHttp2 => "axum-http2",
            Self::AxumGrpc => "axum-grpc",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, ValueEnum)]
#[value(rename_all = "kebab-case")]
#[serde(rename_all = "kebab-case")]
pub enum SocketMode {
    Default,
    Noop,
    Nodelay,
}

impl SocketMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Noop => "noop",
            Self::Nodelay => "nodelay",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub stack: Stack,
    pub socket_mode: SocketMode,
    pub bind_addr: SocketAddr,
}

#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub stack: Stack,
    pub server_socket: SocketMode,
    pub addr: SocketAddr,
    pub concurrency: usize,
    pub connections: usize,
    pub warmup: Duration,
    pub measurement: Duration,
    pub client_nodelay: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchResult {
    pub stack: Stack,
    pub server_socket: SocketMode,
    pub client_nodelay: bool,
    pub connections: usize,
    pub concurrency: usize,
    pub rps: f64,
    pub p50_us: u64,
    pub p99_us: u64,
}

pub fn grpc_frame(payload: &[u8]) -> bytes::Bytes {
    let mut frame = Vec::with_capacity(payload.len() + 5);
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    bytes::Bytes::from(frame)
}

pub fn grpc_payload(frame: &[u8]) -> bytes::Bytes {
    if frame.len() < 5 {
        return bytes::Bytes::new();
    }

    let payload_len = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
    let payload_end = 5usize.saturating_add(payload_len).min(frame.len());
    bytes::Bytes::copy_from_slice(&frame[5..payload_end])
}

pub fn percentile_us(samples: &mut [u64], numerator: usize, denominator: usize) -> u64 {
    if samples.is_empty() {
        return 0;
    }

    samples.sort_unstable();
    let index = samples.len().saturating_sub(1) * numerator / denominator;
    samples[index]
}

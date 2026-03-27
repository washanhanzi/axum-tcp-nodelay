use std::convert::Infallible;
use std::io::Write;

use anyhow::Context;
use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::serve::ListenerExt;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{ServerConfig, SocketMode, Stack, grpc_frame, grpc_payload};

pub async fn run_server(config: ServerConfig) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(config.bind_addr).await?;
    let addr = listener.local_addr()?;
    println!("{addr}");
    std::io::stdout().flush().context("flush server addr")?;

    match config.stack {
        Stack::RawTcp => serve_raw_tcp(listener, config.socket_mode).await,
        Stack::HyperHttp1 => serve_hyper(listener, config.socket_mode, HyperMode::Http1).await,
        Stack::HyperHttp2 => serve_hyper(listener, config.socket_mode, HyperMode::Http2).await,
        Stack::HyperGrpc => serve_hyper(listener, config.socket_mode, HyperMode::Grpc).await,
        Stack::AxumHttp2 => serve_axum(listener, config.socket_mode, false).await,
        Stack::AxumGrpc => serve_axum(listener, config.socket_mode, true).await,
    }
}

async fn serve_raw_tcp(
    listener: tokio::net::TcpListener,
    socket_mode: SocketMode,
) -> anyhow::Result<()> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        apply_socket_mode(&stream, socket_mode)?;
        tokio::spawn(async move {
            let _ = async {
                let mut len_buf = [0u8; 4];
                loop {
                    stream.read_exact(&mut len_buf).await?;
                    let frame_len = u32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; frame_len];
                    stream.read_exact(&mut payload).await?;
                    stream.write_all(&len_buf).await?;
                    stream.write_all(&payload).await?;
                    stream.flush().await?;
                }
                #[allow(unreachable_code)]
                Ok::<(), anyhow::Error>(())
            }
            .await;
        });
    }
}

#[derive(Clone, Copy)]
enum HyperMode {
    Http1,
    Http2,
    Grpc,
}

async fn serve_hyper(
    listener: tokio::net::TcpListener,
    socket_mode: SocketMode,
    hyper_mode: HyperMode,
) -> anyhow::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        apply_socket_mode(&stream, socket_mode)?;
        tokio::spawn(async move {
            let service = service_fn(http_echo_service);
            let io = TokioIo::new(stream);
            let result = match hyper_mode {
                HyperMode::Http1 => http1::Builder::new()
                    .keep_alive(true)
                    .serve_connection(io, service)
                    .await
                    .map_err(anyhow::Error::from),
                HyperMode::Http2 => http2::Builder::new(TokioExecutor::new())
                    .serve_connection(io, service)
                    .await
                    .map_err(anyhow::Error::from),
                HyperMode::Grpc => http2::Builder::new(TokioExecutor::new())
                    .serve_connection(io, service_fn(grpc_echo_service))
                    .await
                    .map_err(anyhow::Error::from),
            };
            let _ = result;
        });
    }
}

async fn http_echo_service(
    request: hyper::Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let payload = request
        .into_body()
        .collect()
        .await
        .expect("failed to read request body")
        .to_bytes();

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(Full::new(payload))
        .expect("failed to build response"))
}

async fn grpc_echo_service(
    request: hyper::Request<Incoming>,
) -> Result<Response<Body>, Infallible> {
    let payload = request
        .into_body()
        .collect()
        .await
        .expect("failed to read request body")
        .to_bytes();
    let payload = grpc_payload(&payload);

    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));

    let body = Full::new(grpc_frame(&payload))
        .with_trailers(async move { Some(Ok::<HeaderMap, Infallible>(trailers)) });

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/grpc")
        .body(Body::new(body))
        .expect("failed to build grpc response"))
}

async fn serve_axum(
    listener: tokio::net::TcpListener,
    socket_mode: SocketMode,
    grpc: bool,
) -> anyhow::Result<()> {
    let app = if grpc {
        Router::new().route("/grpc.Echo/Unary", post(axum_grpc_echo))
    } else {
        Router::new().route("/echo", post(axum_http_echo))
    };

    match socket_mode {
        SocketMode::Default => axum::serve(listener, app)
            .await
            .map_err(anyhow::Error::from),
        SocketMode::Noop => {
            let listener = listener.tap_io(|_tcp_stream| {});
            axum::serve(listener, app)
                .await
                .map_err(anyhow::Error::from)
        }
        SocketMode::Nodelay => {
            let listener = listener.tap_io(|tcp_stream| {
                let _ = tcp_stream.set_nodelay(true);
            });
            axum::serve(listener, app)
                .await
                .map_err(anyhow::Error::from)
        }
    }
}

async fn axum_http_echo(request: Request) -> impl IntoResponse {
    let payload = request
        .into_body()
        .collect()
        .await
        .expect("failed to read request body")
        .to_bytes();

    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(Body::from(payload))
        .expect("failed to build response")
}

async fn axum_grpc_echo(request: Request) -> impl IntoResponse {
    let payload = request
        .into_body()
        .collect()
        .await
        .expect("failed to read request body")
        .to_bytes();
    let payload = grpc_payload(&payload);

    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));

    let body = Full::new(grpc_frame(&payload))
        .with_trailers(async move { Some(Ok::<HeaderMap, Infallible>(trailers)) });

    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/grpc")
        .body(Body::new(body))
        .expect("failed to build grpc response")
}

fn apply_socket_mode(
    stream: &tokio::net::TcpStream,
    socket_mode: SocketMode,
) -> anyhow::Result<()> {
    if socket_mode == SocketMode::Nodelay {
        stream.set_nodelay(true)?;
    }
    Ok(())
}

use clap::Parser;

use axum_tcp_nodelay::client::run_client;
use axum_tcp_nodelay::{ClientConfig, SocketMode, Stack};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, value_enum)]
    stack: Stack,
    #[arg(long, value_enum)]
    server_socket: SocketMode,
    #[arg(long)]
    addr: std::net::SocketAddr,
    #[arg(long)]
    concurrency: usize,
    #[arg(long)]
    connections: usize,
    #[arg(long, default_value_t = 1000)]
    warmup_ms: u64,
    #[arg(long, default_value_t = 3000)]
    measure_ms: u64,
    #[arg(long, default_value_t = false)]
    client_nodelay: bool,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let result = runtime.block_on(run_client(ClientConfig {
        stack: args.stack,
        server_socket: args.server_socket,
        addr: args.addr,
        concurrency: args.concurrency,
        connections: args.connections,
        warmup: std::time::Duration::from_millis(args.warmup_ms),
        measurement: std::time::Duration::from_millis(args.measure_ms),
        client_nodelay: args.client_nodelay,
    }))?;

    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}

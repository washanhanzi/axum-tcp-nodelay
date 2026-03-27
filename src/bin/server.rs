use clap::Parser;

use axum_tcp_nodelay::server::run_server;
use axum_tcp_nodelay::{ServerConfig, SocketMode, Stack};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, value_enum)]
    stack: Stack,
    #[arg(long, value_enum, default_value_t = SocketMode::Default)]
    socket_mode: SocketMode,
    #[arg(long, default_value = "127.0.0.1:0")]
    bind_addr: std::net::SocketAddr,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    runtime.block_on(run_server(ServerConfig {
        stack: args.stack,
        socket_mode: args.socket_mode,
        bind_addr: args.bind_addr,
    }))
}

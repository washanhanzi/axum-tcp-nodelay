use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::Context;
use clap::Parser;

use axum_tcp_nodelay::{BenchResult, SocketMode, Stack};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, value_delimiter = ',', default_values_t = [16usize, 64, 256])]
    concurrency: Vec<usize>,
    #[arg(long, default_value_t = 1000)]
    warmup_ms: u64,
    #[arg(long, default_value_t = 3000)]
    measure_ms: u64,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ConnectionMode {
    Single,
    PerWorker,
}

impl ConnectionMode {
    fn resolve(self, concurrency: usize) -> usize {
        match self {
            Self::Single => 1,
            Self::PerWorker => concurrency,
        }
    }
}

#[derive(Clone, Copy)]
struct Scenario {
    stack: Stack,
    server_socket: SocketMode,
    client_nodelay: bool,
    connection_mode: ConnectionMode,
}

impl Scenario {
    fn scenarios() -> Vec<Self> {
        vec![
            Self {
                stack: Stack::RawTcp,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::RawTcp,
                server_socket: SocketMode::Nodelay,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::HyperHttp1,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::HyperHttp1,
                server_socket: SocketMode::Nodelay,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::HyperHttp2,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::HyperHttp2,
                server_socket: SocketMode::Default,
                client_nodelay: true,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::HyperHttp2,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::HyperHttp2,
                server_socket: SocketMode::Nodelay,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::HyperGrpc,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::HyperGrpc,
                server_socket: SocketMode::Default,
                client_nodelay: true,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::HyperGrpc,
                server_socket: SocketMode::Nodelay,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumHttp2,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumHttp2,
                server_socket: SocketMode::Default,
                client_nodelay: true,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumHttp2,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::AxumHttp2,
                server_socket: SocketMode::Noop,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumHttp2,
                server_socket: SocketMode::Nodelay,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumGrpc,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumGrpc,
                server_socket: SocketMode::Default,
                client_nodelay: true,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumGrpc,
                server_socket: SocketMode::Default,
                client_nodelay: false,
                connection_mode: ConnectionMode::PerWorker,
            },
            Self {
                stack: Stack::AxumGrpc,
                server_socket: SocketMode::Noop,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
            Self {
                stack: Stack::AxumGrpc,
                server_socket: SocketMode::Nodelay,
                client_nodelay: false,
                connection_mode: ConnectionMode::Single,
            },
        ]
    }
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let server_bin = resolve_bin("server")?;
    let client_bin = resolve_bin("client")?;

    print_environment();
    println!(
        "{:<14} {:<12} {:<12} {:>12} {:>12} {:>14} {:>12} {:>12}",
        "Stack",
        "Server Socket",
        "Client Socket",
        "Connections",
        "Concurrency",
        "Requests/sec",
        "p50 (ms)",
        "p99 (ms)"
    );
    println!("{}", "-".repeat(108));

    for scenario in Scenario::scenarios() {
        for &concurrency in &args.concurrency {
            let connections = scenario.connection_mode.resolve(concurrency);
            let result = run_scenario(
                &server_bin,
                &client_bin,
                scenario,
                concurrency,
                connections,
                args.warmup_ms,
                args.measure_ms,
            )?;
            println!(
                "{:<14} {:<12} {:<12} {:>12} {:>12} {:>14.0} {:>12.2} {:>12.2}",
                result.stack.label(),
                result.server_socket.label(),
                if result.client_nodelay {
                    "nodelay"
                } else {
                    "default"
                },
                if scenario.connection_mode == ConnectionMode::PerWorker {
                    "per-worker".to_string()
                } else {
                    result.connections.to_string()
                },
                result.concurrency,
                result.rps,
                result.p50_us as f64 / 1_000.0,
                result.p99_us as f64 / 1_000.0,
            );
        }
    }

    Ok(())
}

fn run_scenario(
    server_bin: &Path,
    client_bin: &Path,
    scenario: Scenario,
    concurrency: usize,
    connections: usize,
    warmup_ms: u64,
    measure_ms: u64,
) -> anyhow::Result<BenchResult> {
    let mut server = Command::new(server_bin)
        .arg("--stack")
        .arg(scenario.stack.label())
        .arg("--socket-mode")
        .arg(scenario.server_socket.label())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| format!("spawn server {}", scenario.stack.label()))?;

    let stdout = server.stdout.take().context("capture server stdout")?;
    let mut stdout = BufReader::new(stdout);
    let mut addr_line = String::new();
    stdout
        .read_line(&mut addr_line)
        .context("read server addr")?;
    let addr = addr_line.trim().parse::<std::net::SocketAddr>()?;

    let mut client = Command::new(client_bin);
    client
        .arg("--stack")
        .arg(scenario.stack.label())
        .arg("--server-socket")
        .arg(scenario.server_socket.label())
        .arg("--addr")
        .arg(addr.to_string())
        .arg("--concurrency")
        .arg(concurrency.to_string())
        .arg("--connections")
        .arg(connections.to_string())
        .arg("--warmup-ms")
        .arg(warmup_ms.to_string())
        .arg("--measure-ms")
        .arg(measure_ms.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    if scenario.client_nodelay {
        client.arg("--client-nodelay");
    }

    let output = client
        .output()
        .with_context(|| format!("run client {}", scenario.stack.label()))?;

    let _ = server.kill();
    let _ = server.wait();

    anyhow::ensure!(
        output.status.success(),
        "client benchmark failed for {} {}",
        scenario.stack.label(),
        scenario.server_socket.label()
    );

    let stdout = String::from_utf8(output.stdout)?;
    let result = serde_json::from_str::<BenchResult>(stdout.trim())?;
    Ok(result)
}

fn resolve_bin(name: &str) -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe().context("resolve current executable")?;
    let file_name = if std::env::consts::EXE_EXTENSION.is_empty() {
        name.to_string()
    } else {
        format!("{name}.{}", std::env::consts::EXE_EXTENSION)
    };

    for base in [exe.parent(), exe.parent().and_then(Path::parent)] {
        if let Some(base) = base {
            let candidate = base.join(&file_name);
            if candidate.exists() {
                return Ok(candidate);
            }
        }
    }

    anyhow::bail!("could not find sibling binary {file_name}");
}

fn print_environment() {
    println!("# axum tcp nodelay diagnostics");
    if let Ok(parallelism) = std::thread::available_parallelism() {
        println!("available_parallelism: {}", parallelism.get());
    }
    if let Ok(cpu_max) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        println!("cgroup cpu.max: {}", cpu_max.trim());
    }
    if let Ok(output) = Command::new("uname").arg("-a").output() {
        println!("uname: {}", String::from_utf8_lossy(&output.stdout).trim());
    }
    if let Ok(output) = Command::new("nproc").output() {
        println!("nproc: {}", String::from_utf8_lossy(&output.stdout).trim());
    }
    println!();
}

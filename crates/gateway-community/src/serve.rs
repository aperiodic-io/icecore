//! A gateway's process (`icecore-gateway-community`, and the Enterprise `icecore-gateway` of
//! icecore-tenancy): its arguments, its doors with the tenancy it is given, and its stop.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use icecore_gateway::MakeAdmit;
use std::net::SocketAddr;
use std::path::PathBuf;

/// The service's gateway: tenants connect to it and not to the nodes.
#[derive(Parser)]
#[command(args_conflicts_with_subcommands = true)]
struct Cli {
    /// A JSON file: `icecore_gateway::Config`.
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// A node and its HTTP door in this process, with no config: the data under ./.icecore,
    /// and a token for the streams under dev/ (docs/QUICKSTART.md).
    Dev {
        /// Where the HTTP door listens: a loopback address unless --listen is given.
        #[arg(long, default_value = "127.0.0.1:8080")]
        http: SocketAddr,
        /// Serve on an address beyond this machine (whoever reaches it with the token reads
        /// and writes the streams).
        #[arg(long)]
        listen: bool,
    },
}

/// Runs the gateway named `name` with the tenancy `make` makes, until it is told to stop.
pub async fn main(name: &str, make: MakeAdmit) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    match Cli::parse() {
        Cli {
            cmd: Some(Cmd::Dev { http, listen }),
            ..
        } => {
            let dev = crate::dev::start(crate::dev::DIR.as_ref(), http, listen).await?;
            print!("{}", dev.banner());
        }
        Cli {
            config: Some(config),
            ..
        } => {
            let cfg = serde_json::from_slice(&std::fs::read(&config).context("read config")?)?;
            icecore_gateway::open_with(cfg, make, crate::PRODUCTS).await?;
        }
        _ => anyhow::bail!("give --config <file>, or run `{name} dev`"),
    }
    stopped().await;
    Ok(())
}

/// The supervisor's stop, SIGTERM, or an interrupt (`dev` in a terminal, or a container's first
/// process, which sees no signal it does not handle). Everything acknowledged is on disk already
/// (and under write caching rests on the other copies, as after a kill), so the process just
/// ends, and is not killed only after the supervisor's grace period.
async fn stopped() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).expect("a handler for SIGTERM");
    let mut int = signal(SignalKind::interrupt()).expect("a handler for SIGINT");
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
}

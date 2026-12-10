mod advertisements;
mod discovery;
mod http;
mod profiles;
mod swarm;
mod wire;

use anyhow::{Result, ensure};
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(version, about = "Independent synthetic MeshLLM nodes in one process")]
struct Options {
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u16).range(1..=1000))]
    nodes: u16,
    /// Local status and OpenAI-compatible dummy API.
    #[arg(long, default_value = "127.0.0.1:19438")]
    listen: SocketAddr,
    /// Create a LAN-local test mesh instead of discovering the community mesh.
    #[arg(long)]
    isolated: bool,
    /// Enable direct UDP paths. Default uses relays and avoids NAT probing.
    #[arg(long, conflicts_with = "isolated")]
    direct: bool,
    /// Nostr discovery relays, queried once for the whole process.
    #[arg(long)]
    nostr_relay: Vec<String>,
    /// Iroh relay for the simulated identities; defaults to the bootstrap relay.
    #[arg(long)]
    relay: Option<String>,
    /// Optional published mesh name to select during community discovery.
    #[arg(long)]
    mesh_name: Option<String>,
    /// Select a published mesh, or identify an existing isolated test mesh.
    #[arg(long)]
    mesh_id: Option<String>,
    /// Join an existing loopback-only test mesh instead of creating one.
    #[arg(long, requires_all = ["isolated", "mesh_id"])]
    join_file: Option<PathBuf>,
    /// Bound generated response length, including when callers request more.
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u16).range(1..=4096))]
    max_output_tokens: u16,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("warn,mesh_node_swarm=info")),
        )
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize logging: {error}"))?;
    let options = Options::parse();
    ensure!(
        !options.isolated || options.relay.is_none(),
        "--isolated cannot use an external relay"
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(swarm::run(options))
}

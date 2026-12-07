//! `metadb init` prepares a device; `metadb serve` runs one node.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use metadb::format::init_device;
use metadb::io::open_device;
use metadb::lease::now_ms;
use metadb::{Node, NodeConfig};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "metadb", about = "A shared-disk metadata KV: one writer, many readers")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Writes the superblock and clears the lease. Destroys whatever was on the device.
    Init {
        #[arg(long)]
        device: PathBuf,
        #[arg(long, default_value = "node-a")]
        node_id: String,
    },
    /// Runs one node: writer if it wins the election, reader otherwise.
    Serve {
        #[arg(long)]
        node_id: String,
        /// Address to bind, e.g. 0.0.0.0:9100.
        #[arg(long)]
        listen: String,
        /// Address other nodes reach this one at, e.g. http://10.0.1.12:9100.
        #[arg(long)]
        advertise: String,
        #[arg(long)]
        device: PathBuf,
        /// Bypass the page cache. Required on a shared device.
        #[arg(long, default_value_t = false)]
        direct: bool,
        #[arg(long, default_value_t = 1024)]
        cache_mib: usize,
        /// How long a writer's lease lasts without a renewal.
        #[arg(long, default_value_t = 2000)]
        lease_ttl_ms: u64,
        /// How often a node checks the lease, renews it, and heartbeats.
        #[arg(long, default_value_t = 100)]
        tick_ms: u64,
        /// Take the writer role through an NVMe reservation instead of flock.
        #[arg(long, default_value_t = false)]
        nvme_reservation: bool,
        #[arg(long, default_value_t = 1)]
        nvme_key: u64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "metadb=info".into()),
        )
        .init();

    match Cli::parse().command {
        Command::Init { device, node_id } => {
            let file = open_device(&device, false)?;
            init_device(&file, &node_id, now_ms())?;
            println!("initialized {}", device.display());
        }
        Command::Serve {
            node_id,
            listen,
            advertise,
            device,
            direct,
            cache_mib,
            lease_ttl_ms,
            tick_ms,
            nvme_reservation,
            nvme_key,
        } => {
            let cfg = NodeConfig {
                node_id,
                listen,
                advertise,
                device,
                direct,
                cache_bytes: cache_mib * 1024 * 1024,
                lease_ttl_ms,
                tick_ms,
                nvme_reservation,
                nvme_key,
            };
            let node = Node::new(cfg).context("creating the node")?;
            node.serve().await?;
        }
    }
    Ok(())
}

// mimalloc, where the build has it (the `mimalloc` feature, on by default; docs/MEMORY.md, finding 18)
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use icecore_cluster::client::{MeshClient, Writer};
use icecore_cluster::node::{Node, NodeConfig, PeerConfig};
use icecore_cluster::proto::{Control, ControlResp};
use icecore_cluster::transport::Addr;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Icecore mesh node and admin CLI")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a node.
    Serve {
        #[arg(long)]
        config: PathBuf,
        /// The config lists every node in `peers`; this node is the one whose id is the
        /// hostname's ordinal (a StatefulSet pod `icecore-2` is node 2).
        #[arg(long)]
        member_from_hostname: bool,
        /// Tokio worker threads (default: all cores).
        #[arg(long)]
        threads: Option<usize>,
        /// `current-thread` (the default, unless `--threads` is given) runs the node's network
        /// and replication on one thread: the least CPU per record. `multi-thread` only for a
        /// node with 2+ cores to itself that needs its peak rate (about 37% more at about 30%
        /// more CPU per batch, on 2 cores).
        #[arg(long, value_enum)]
        runtime: Option<Runtime>,
    },
    /// Write configs for an N-node local cluster (one failure domain label per node).
    Init {
        #[arg(long, default_value_t = 3)]
        nodes: u32,
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 7000)]
        base_port: u16,
        /// Segment file size in MiB.
        #[arg(long, default_value_t = 1024)]
        segment_mb: u64,
        /// Keep at most this many MiB of log per node (unbounded if unset).
        #[arg(long)]
        retention_mb: Option<u64>,
        #[arg(long, default_value_t = 1000)]
        rpc_timeout_ms: u64,
    },
    /// Query node status.
    Status {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// The names of the streams with a prefix that hold something, one a line.
    Streams {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Who holds an owned stream's pen, as each node has it: the epoch it is fenced at (the
    /// newest owner's), the runs of its log it holds to (each owner's epoch and first sequence
    /// number),
    /// the events it holds, and the epoch the stream is deleted below. A line a node; a node
    /// that does not answer says why, and the command fails if none does.
    Owner {
        stream: String,
        #[arg(long)]
        cluster: PathBuf,
        /// One JSON object in place of the lines.
        #[arg(long)]
        json: bool,
    },
    /// What the streams with a prefix hold on each node, a line a node (the usage meter's
    /// sample; a node that does not answer is left out, and the command fails).
    Stored {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Restore a node of an empty cluster from the off-site archive, before it is started
    /// (the design notes): every batch the archive holds of the node's streams goes
    /// to its log. Run it on every node, with the node's own config. It fails on an object
    /// that is missing or does not read, and prints what it did and how long it took.
    Restore {
        /// The node's config, as `serve` takes it.
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        member_from_hostname: bool,
        /// Another archive than the config's (`object_store`, with its destinations): one
        /// url, and its options below.
        #[arg(long)]
        from: Option<String>,
        /// That store's options, `name=value` (as `object_store.options`).
        #[arg(long)]
        option: Vec<String>,
        /// One tenant alone: what the archive holds under its prefix.
        #[arg(long)]
        tenant: Option<String>,
        /// Go on past what does not read, and list it.
        #[arg(long)]
        lossy: bool,
    },
    /// Export the stopped node to one file that a Community node's `restore` takes
    /// (the design notes): every stream's batches the node holds and the
    /// reader groups' positions. Refused unless the list gives the node every stream (as many
    /// copies as nodes) and repair has filled every log it holds.
    Backup {
        /// The node's config, as `serve` takes it.
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        member_from_hostname: bool,
        #[arg(long)]
        to: PathBuf,
        /// Export what the node holds though it is not the cluster's whole.
        #[arg(long)]
        partial: bool,
    },
    /// Append N demo events (descending event time, ascending sequence).
    Demo {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 10)]
        count: u64,
        #[arg(long, default_value_t = 2)]
        copies: u8,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value = "demo-writer")]
        writer: String,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Event-time ordered read of a stream from one node.
    Read {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value = "market")]
        stream: String,
        #[arg(long, default_value_t = 0)]
        node: usize,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Trigger an anti-entropy pass on one node.
    Repair {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Reread every batch one node holds from its disk, and restore each that does not read
    /// from a peer holding the bytes the node acknowledged.
    Scrub {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long, default_value_t = 0)]
        node: usize,
    },
    /// Give every node a new list of the cluster's nodes: streams move to the nodes the list
    /// adds and off the nodes it leaves out, which keep what they hold until the streams'
    /// new nodes have it. `--cluster` lists every node to tell, those added and those left
    /// out included; `--nodes` is the new list (a JSON array of `{"id", "domain", "addr"}`).
    ///
    /// Refused while more than one node has not settled under the list the cluster goes by
    /// (followed every peer and handed off what it left): a takeover of an owned stream while
    /// two lists' moves overlap can number over acknowledged events. `--force` gives it
    /// anyway, and says so.
    Place {
        #[arg(long)]
        cluster: PathBuf,
        #[arg(long)]
        nodes: PathBuf,
        #[arg(long)]
        force: bool,
    },
}


#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum Runtime {
    MultiThread,
    CurrentThread,
}

/// `place --nodes`: the list of nodes alone (streams are placed as they are now), or with
/// how many nodes a stream is on.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum PlaceFile {
    Nodes(Vec<icecore_cluster::proto::Member>),
    List {
        nodes: Vec<icecore_cluster::proto::Member>,
        target_copies: u8,
        #[serde(default)]
        copies: std::collections::BTreeMap<String, u8>,
    },
}

/// A node's answer `has` (`Control::Placement`) is the list `place` gives: the same version,
/// nodes (in any order) and rules.
fn goes_by(has: &ControlResp, place: &Control) -> bool {
    let sorted = |nodes: &[icecore_cluster::proto::Member]| {
        let mut nodes = nodes.to_vec();
        nodes.sort_by_key(|n| n.id);
        nodes
    };
    match (has, place) {
        (
            ControlResp::Placement {
                version: v,
                nodes: n,
                rules: r,
                ..
            },
            Control::Place {
                version,
                nodes,
                rules,
            },
        ) => v == version && r == rules && sorted(n) == sorted(nodes),
        _ => false,
    }
}

/// The list to give, from the operator's file and the lists the nodes go by (version, rules).
/// The nodes that stand in the way of a new list: those that did not answer, go by a
/// list older than the newest, or have not settled under it. With more than one, a takeover of
/// an owned stream while two lists' moves overlap can number over acknowledged events
/// (crates/models/src/owned.rs, OwnedLists `gate`: all but one, as the controller replaces one).
fn unsettled(said: &[Option<(u64, bool)>]) -> Vec<usize> {
    let newest = said.iter().flatten().map(|s| s.0).max();
    (0..said.len())
        .filter(|&i| said[i].is_none_or(|(v, settled)| Some(v) < newest || !settled))
        .collect()
}

/// A file that does not say how many nodes a stream is on keeps what the newest list says;
/// if that is the nodes' configs (no list was given yet) and they differ, the nodes place
/// streams differently today and the operator must say which is meant.
fn place_rules(
    file: PlaceFile,
    lists: &[(u64, icecore_cluster::proto::Rules)],
) -> Result<(
    Vec<icecore_cluster::proto::Member>,
    icecore_cluster::proto::Rules,
)> {
    use icecore_cluster::proto::{PLACEMENT_SCHEME, Rules};
    match file {
        PlaceFile::List {
            nodes,
            target_copies,
            copies,
        } => Ok((
            nodes,
            Rules {
                scheme: PLACEMENT_SCHEME,
                target_copies,
                copies,
            },
        )),
        PlaceFile::Nodes(nodes) => {
            let newest = lists
                .iter()
                .map(|l| l.0)
                .max()
                .context("no node answered")?;
            let mut rules = lists.iter().filter(|l| l.0 == newest).map(|l| &l.1);
            let first = rules.next().context("no node answered")?;
            anyhow::ensure!(
                rules.all(|r| r == first),
                "the nodes' configs differ on how many nodes a stream is on (`target_copies`, \
                 `copies`): give {{\"nodes\": [...], \"target_copies\": N, \"copies\": {{...}}}}"
            );
            Ok((nodes, first.clone()))
        }
    }
}

/// `cluster.json`: what clients need to reach the nodes.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ClusterFile {
    pub token: String,
    pub nodes: Vec<String>,
    /// CA certificates (PEM) the nodes' certificates are checked against, for `tls://` nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca: Option<PathBuf>,
}



/// The archive a restore reads: the one a node's config names, with its destinations, or
/// the one at `from`, with the store's options as `name=value`.
/// The deleted tenants' ids a restore from a store given by url (`--from`) takes beside what
/// that store holds: the config's archive's, in its default destination. Not known, a
/// restore refuses: the store given by url does not hold them.
async fn also_deleted(
    source: &mut icecore_cluster::archive::Archive,
    own: Option<&icecore_cluster::archive::ObjectStoreConfig>,
    from: Option<&str>,
) -> anyhow::Result<()> {
    match (from, own) {
        (Some(_), Some(own)) => {
            let own = icecore_cluster::archive::Archive::open(own)?;
            source.also_deleted = own.deleted().await.context(
                "the deleted tenants' ids in the config's archive (its default destination's \
                 _/control) do not read: a restore --from another store does not guess them",
            )?;
        }
        (Some(_), None) => println!(
            "the config names no object_store: the deleted tenants' ids are only what the store \
             given by --from holds"
        ),
        (None, _) => {}
    }
    Ok(())
}

fn archive_of(
    cfg: Option<&icecore_cluster::archive::ObjectStoreConfig>,
    from: Option<&str>,
    options: &[String],
) -> Result<icecore_cluster::archive::Archive> {
    let Some(url) = from else {
        let cfg = cfg.context(
            "no archive: the node's config names no object_store, and there is no --from",
        )?;
        return icecore_cluster::archive::Archive::open(cfg);
    };
    let options = options.iter().map(|o| {
        let (name, value) = o.split_once('=').context("an option is name=value")?;
        Ok((name.to_string(), value.to_string()))
    });
    let options: std::collections::BTreeMap<_, _> = options.collect::<Result<_>>()?;
    let cfg = serde_json::from_value(serde_json::json!({ "url": url, "options": options }))?;
    icecore_cluster::archive::Archive::open(&cfg)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> Result<T> {
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

fn load_node_config(path: &std::path::Path, member_from_hostname: bool) -> Result<NodeConfig> {
    let bytes = std::fs::read(path).context("read config")?;
    let mut cfg = NodeConfig::parse(&bytes).context("read config")?;
    if member_from_hostname {
        let host = std::env::var("HOSTNAME").context("HOSTNAME")?;
        cfg = cfg.for_member(icecore_cluster::node::ordinal(&host)?)?;
    }
    Ok(cfg)
}

pub fn client_from(path: &std::path::Path) -> Result<std::sync::Arc<MeshClient>> {
    let c: ClusterFile = read_json(path)?;
    if let Some(ca) = &c.ca {
        icecore_cluster::transport::trust(ca)?;
    }
    let addrs = c
        .nodes
        .iter()
        .map(|s| s.parse())
        .collect::<Result<Vec<Addr>>>()?;
    MeshClient::new(addrs, c.token)
}

/// The runtime `serve` asked for: one thread unless worker threads were asked for.
fn flavor(runtime: Option<Runtime>, threads: Option<usize>) -> Result<Runtime> {
    Ok(match (runtime, threads) {
        (Some(Runtime::CurrentThread), Some(_)) => {
            anyhow::bail!("--threads does not apply to --runtime current-thread")
        }
        (Some(r), _) => r,
        (None, Some(_)) => Runtime::MultiThread,
        (None, None) => Runtime::CurrentThread,
    })
}

fn builder(runtime: Runtime, threads: Option<usize>) -> tokio::runtime::Builder {
    match runtime {
        Runtime::CurrentThread => tokio::runtime::Builder::new_current_thread(),
        Runtime::MultiThread => {
            let mut b = tokio::runtime::Builder::new_multi_thread();
            if let Some(t) = threads {
                b.worker_threads(t);
            }
            b
        }
    }
}

/// A node on turmoil's simulated network and disk (the `sim` feature: the deterministic
/// simulation's build, crates/cluster/tests/sim.rs) never runs: an `--all-features` build
/// starts nothing. (Not a `compile_error!`: cargo builds a package's binaries for its
/// integration tests, the simulation's included.)
fn not_simulated() -> Result<()> {
    anyhow::ensure!(
        !cfg!(feature = "sim"),
        "icecore-node built with `sim`: not a node"
    );
    Ok(())
}

/// mimalloc's `mi_option_purge_delay` (`mimalloc.h`, v3: the 16th of `mi_option_e`).
#[cfg(feature = "mimalloc")]
const MI_OPTION_PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

/// How long the allocator keeps the pages it frees before it gives them back to the system.
/// Its default (1 s) let a node without a memory cgroup keep them, and its peak with them
/// (CI's @memory scenarios over their bounds). None at all (an earlier change's 0) has every batch
/// fault and zero its pages again: the kernel's `clear_page_erms` took 22% of a node's CPU
/// against 6% with the default, and a node-bound bench/compare under write caching acked 9%
/// fewer records/s. At 250 ms it gets 5% of that back (50 and 100 ms nothing measurable), and
/// the @memory scenarios without a cgroup peak 0-18 MiB above 0's, within every bound
/// (`model_allocator`).
/// Limitation: one constant for every node; a delay that follows the cgroup's limit if a
/// workload's peak or its page faults say so.
#[cfg(feature = "mimalloc")]
const PURGE_DELAY_MS: std::ffi::c_long = 250;

#[cfg(feature = "mimalloc")]
#[allow(unsafe_code)]
fn set_purge_delay() {
    // SAFETY: sets an option of the allocator in use, which it reads at each purge.
    unsafe { libmimalloc_sys::mi_option_set(MI_OPTION_PURGE_DELAY, PURGE_DELAY_MS) };
}

fn main() -> Result<()> {
    // (first: a page the allocator touches before it is huge for good)
    no_huge_pages();
    #[cfg(feature = "mimalloc")]
    set_purge_delay();
    not_simulated()?;
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    // (a panic on a core thread ends the process; a request's fails the request)
    icecore_node::panics::abort_on_core_panic();
    let (threads, runtime) = match &cli.cmd {
        Cmd::Serve {
            threads, runtime, ..
        } => (*threads, flavor(*runtime, *threads)?),
        _ => (Some(2), Runtime::MultiThread),
    };
    // (before the runtime starts a thread: each takes SIGTERM's mask)
    let stop = matches!(cli.cmd, Cmd::Serve { .. }).then(icecore_node::sigterm::watch);
    builder(runtime, threads)
        .enable_all()
        .build()?
        .block_on(run(cli.cmd, stop))
}

/// No transparent huge pages for this process, whatever the host's setting: on a host set to
/// `always` each 2 MiB the allocator touched is backed by a whole page, and the node's resident
/// memory grows by what it never used (`features/memory.feature`: 30-40 MiB at 20,000 streams).
/// Databases ask the same (Redis, MongoDB). A kernel without the call keeps its setting.
#[allow(unsafe_code)]
fn no_huge_pages() {
    // SAFETY: a prctl of this process's own flag, with no pointer argument.
    let r = unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
    if r != 0 {
        tracing::warn!(
            "transparent huge pages left on: {}",
            std::io::Error::last_os_error()
        );
    }
}

async fn run(cmd: Cmd, stop: Option<icecore_node::sigterm::Stop>) -> Result<()> {
    match cmd {
        Cmd::Serve {
            config,
            member_from_hostname,
            ..
        } => {
            let cfg = load_node_config(&config, member_from_hostname)?;
            // SIGTERM: at once until the node serves, then a drain (icecore-node's `sigterm`)
            let (stop, deadline) = (stop.expect("watched"), cfg.drain_timeout_ms);
            let stop = move |fatal| {
                let ms = std::time::Duration::from_millis(deadline);
                let drain = stop.serving(ms, fatal);
                async move {
                    let _ = drain.await;
                }
            };
            if Node::run(cfg, stop).await? {
                tracing::info!("drained: exiting");
                std::process::exit(0)
            }
            std::process::exit(70) // a storage fault: restart and recover
        }
        Cmd::Init {
            nodes,
            dir,
            base_port,
            segment_mb,
            retention_mb,
            rpc_timeout_ms,
        } => {
            icecore_cluster::node::edition_command(nodes, false, cfg!(feature = "enterprise"))?;
            icecore_node::node::private_dir(&dir)?;
            let token = icecore_cluster::proto::hex_encode(&rand::random::<[u8; 16]>());
            let addrs: Vec<String> = (0..nodes)
                .map(|i| format!("tcp://127.0.0.1:{}", base_port + i as u16))
                .collect();
            for i in 0..nodes {
                let port = base_port + i as u16;
                let sock = format!("127.0.0.1:{port}").parse()?;
                let mut cfg = NodeConfig::single(
                    i,
                    &format!("domain-{i}"),
                    std::path::absolute(dir.join(format!("n{i}")))?,
                    token.clone(),
                );
                cfg.listen_tcp = Some(sock);
                cfg.target_copies = icecore_node::node::copies_of(nodes as usize);
                cfg.peers = (0..nodes)
                    .filter(|&j| j != i)
                    .map(|j| PeerConfig {
                        id: j,
                        domain: format!("domain-{j}"),
                        addr: addrs[j as usize].clone(),
                    })
                    .collect();
                cfg.rpc_timeout_ms = rpc_timeout_ms;
                cfg.segment_size = segment_mb << 20;
                cfg.retention_bytes = retention_mb.map(|m| m << 20);
                icecore_node::node::private_file(
                    &dir.join(format!("node-{i}.json")),
                    &serde_json::to_vec_pretty(&cfg.as_written())?,
                )?;
            }
            let cluster = ClusterFile {
                token,
                nodes: addrs,
                ca: None,
            };
            icecore_node::node::private_file(
                &dir.join("cluster.json"),
                &serde_json::to_vec_pretty(&cluster)?,
            )?;
            println!(
                "wrote {} node configs and cluster.json to {}",
                nodes,
                dir.display()
            );
            Ok(())
        }
        Cmd::Status { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Status).await?)?
            );
            Ok(())
        }
        Cmd::Streams { cluster, prefix } => {
            for name in client_from(&cluster)?.streams(&prefix, 0).await? {
                println!("{name}");
            }
            Ok(())
        }
        Cmd::Backup {
            config,
            member_from_hostname,
            to,
            partial,
        } => {
            let cfg = load_node_config(&config, member_from_hostname)?;
            icecore_node::backup::holds_a_log(&cfg.data_dir)?;
            let enterprise = cfg!(feature = "enterprise");
            let node =
                icecore_cluster::node::LocalNode::open_with(cfg, Default::default(), enterprise)
                    .await?;
            if let Some(why) = icecore_cluster::node::short_export(&node)?.filter(|_| !partial) {
                anyhow::bail!("refused: {why} (or --partial)");
            }
            let d = icecore_node::backup::backup(&node, &to).await?;
            println!(
                "backed up node {} to {}: {} logs, {} batches in {} chunks, {} bytes",
                node.cfg.id,
                to.display(),
                d.logs,
                d.batches,
                d.chunks,
                d.bytes
            );
            Ok(())
        }
        Cmd::Restore {
            config,
            member_from_hostname,
            from,
            option,
            tenant,
            lossy,
        } => {
            icecore_cluster::node::edition_command(
                1,
                tenant.is_some(),
                cfg!(feature = "enterprise"),
            )?;
            let cfg = load_node_config(&config, member_from_hostname)?;
            let mut source = archive_of(cfg.object_store.as_ref(), from.as_deref(), &option)?;
            also_deleted(&mut source, cfg.object_store.as_ref(), from.as_deref()).await?;
            let began = icecore_cluster::clock::now();
            let node = Node::open(cfg).await?;
            let did = source.restore(&node, tenant.as_deref(), lossy).await?;
            for what in &did.unread {
                println!("not read: {what}");
            }
            for what in &did.conflicts {
                println!("refused, other bytes under its identity: {what}");
            }
            let (batches, _, bytes) = node.local.store.totals();
            println!(
                "restored node {} in {:.1} s: {} logs from {} chunks, {} batches and {} bytes \
                 held, {} logs begin past their first batch, {} chunks below where their log \
                 begins, {} objects not read, {} refused for other bytes under their identity",
                node.local.cfg.id,
                icecore_cluster::clock::elapsed(began).as_secs_f64(),
                did.logs,
                did.chunks,
                batches,
                bytes,
                did.starts,
                did.below,
                did.unread.len(),
                did.conflicts.len()
            );
            Ok(())
        }
        Cmd::Owner {
            stream,
            cluster,
            json,
        } => {
            let c = client_from(&cluster)?;
            let mut nodes = vec![];
            for i in 0..c.node_count() {
                nodes.push(
                    owner_copy(&c, i, &stream)
                        .await
                        .map_err(|e| format!("{e:#}")),
                );
            }
            match json {
                true => println!("{}", owner_json(&stream, &nodes)),
                false => print!("{}", owner_text(&stream, &nodes)),
            }
            anyhow::ensure!(
                nodes.iter().any(Result::is_ok),
                "no node of {stream:?} answered"
            );
            Ok(())
        }
        Cmd::Stored { cluster, prefix } => {
            let said = client_from(&cluster)?.stored(&prefix).await;
            for (node, s) in said.iter().enumerate() {
                if let Some((streams, bytes)) = s {
                    println!("node {node}: {streams} streams, {bytes} bytes");
                }
            }
            anyhow::ensure!(said.iter().all(Option::is_some), "a node did not answer");
            Ok(())
        }
        Cmd::Place {
            cluster,
            nodes,
            force,
        } => {
            let c = client_from(&cluster)?;
            let file: PlaceFile = read_json(&nodes)?;
            // one above the newest list any node goes by, placing streams as that list does
            // unless the file says how
            let (mut lists, mut said) = (vec![], vec![]);
            for i in 0..c.node_count() {
                let answer = c.control(i, &Control::Placement).await;
                said.push(match answer {
                    Ok(ControlResp::Placement {
                        version,
                        rules,
                        settled,
                        ..
                    }) => {
                        lists.push((version, rules));
                        Some((version, settled))
                    }
                    _ => None,
                });
            }
            let stand = unsettled(&said);
            if stand.len() > 1 && !force {
                anyhow::bail!(
                    "nodes {stand:?} have not settled under the list the cluster goes by: a new \
                     list now can lose acknowledged events of owned streams (a takeover while \
                     two lists' moves overlap can number over them). Wait until they settle, or \
                     give --force to accept that loss"
                );
            }
            if stand.len() > 1 {
                println!(
                    "nodes {stand:?} have not settled: given anyway (--force), and a takeover \
                     of an owned stream may lose acknowledged events"
                );
            }
            let (nodes, rules) = place_rules(file, &lists)?;
            let version = lists.iter().map(|l| l.0).max().unwrap_or(0);
            let place = Control::Place {
                version: version + 1,
                nodes,
                rules,
            };
            // a node that did not take the list goes by it already (a peer was quicker), or
            // by another as new: of two lists given one version the cluster ends on one, and
            // the operator whose list lost must be told
            let (mut told, mut other) = (0, 0);
            for i in 0..c.node_count() {
                let took = match c.control(i, &place).await {
                    Ok(ControlResp::Placed { adopted: true }) => Ok(()),
                    Ok(ControlResp::Placed { adopted: false }) => {
                        match c.control(i, &Control::Placement).await {
                            Ok(has) if goes_by(&has, &place) => Ok(()),
                            Ok(ControlResp::Placement { version, .. }) => {
                                other += 1;
                                Err(format!("it goes by another list, of version {version}"))
                            }
                            Ok(r) => Err(format!("{r:?}")),
                            Err(e) => Err(format!("{e:#}")),
                        }
                    }
                    Ok(r) => Err(format!("{r:?}")),
                    Err(e) => Err(format!("{e:#}")),
                };
                match took {
                    Ok(()) => told += 1,
                    Err(why) => println!("node {i} did not take the list: {why}"),
                }
            }
            println!(
                "list {} is with {told} of {} nodes; the others take it from them",
                version + 1,
                c.node_count()
            );
            anyhow::ensure!(told > 0, "no node took the list");
            anyhow::ensure!(
                other == 0,
                "{other} nodes go by another list as new as this one: the cluster ends on one \
                 of the two. Look at what the nodes go by, and give the list again if it is not this"
            );
            Ok(())
        }
        Cmd::Repair { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Repair).await?)?
            );
            Ok(())
        }
        Cmd::Scrub { cluster, node } => {
            let c = client_from(&cluster)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&c.control(node, &Control::Scrub).await?)?
            );
            Ok(())
        }
        Cmd::Read {
            cluster,
            stream,
            node,
            limit,
        } => {
            let c = client_from(&cluster)?;
            let r = c
                .control(
                    node,
                    &Control::Read {
                        stream,
                        from_time_us: 0,
                        limit,
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
            Ok(())
        }
        Cmd::Demo {
            cluster,
            count,
            copies,
            stream,
            writer,
            node,
        } => {
            let c = client_from(&cluster)?;
            let epoch = icecore_cluster::clock::since_epoch().as_secs();
            let mut w = Writer::new(c, &stream, &writer, epoch, node, copies);
            for i in 0..count {
                let payload = format!("event {i}");
                // Event time runs backwards to show that read order is event
                // time, not writer sequence.
                let r = w
                    .append(&[(demo_time(i, count), payload.as_bytes())])
                    .await?;
                println!(
                    "seq {} -> node {} copies {} nodes {:#b}",
                    w.next_seq - 1,
                    r.node,
                    r.ack.copies,
                    r.ack.nodes
                );
            }
            Ok(())
        }
    }
}

/// A node's copy of an owned stream (`Control::Owned`), and its delete floor (`Control::Floor`).
#[derive(Debug, PartialEq)]
struct OwnerCopy {
    fence: u64,
    /// (owner epoch, first sequence number) a run.
    runs: Vec<(u64, u64)>,
    held: u64,
    deleted_below: u64,
}

impl OwnerCopy {
    /// Deleted: the delete's floor is above every owner the node promised (`owned::Copy`,
    /// rule `delete_refuses`); an owner that took the name over since is at or above it.
    fn deleted(&self) -> bool {
        self.deleted_below > self.fence
    }
}

async fn owner_copy(c: &MeshClient, node: usize, stream: &str) -> Result<OwnerCopy> {
    let stream = stream.to_string();
    let owned = Control::Owned {
        stream: stream.clone(),
    };
    let ControlResp::Copy {
        fence, log, held, ..
    } = c.control(node, &owned).await?
    else {
        anyhow::bail!("not a copy of an owned stream");
    };
    let floor = Control::Floor { stream };
    let ControlResp::Deleted { epoch } = c.control(node, &floor).await? else {
        anyhow::bail!("no delete floor");
    };
    Ok(OwnerCopy {
        fence,
        runs: log,
        held,
        deleted_below: epoch,
    })
}

/// `owner --json`: `{"stream", "nodes": [{"node", "fence", "runs": [{"epoch", "first_seq"}],
/// "held", "deleted_below", "deleted"} | {"node", "error"}]}`.
fn owner_json(stream: &str, nodes: &[Result<OwnerCopy, String>]) -> serde_json::Value {
    let node = |(i, n): (usize, &Result<OwnerCopy, String>)| match n {
        Ok(c) => serde_json::json!({
            "node": i,
            "fence": c.fence,
            "runs": c.runs.iter().map(|&(epoch, first_seq)| {
                serde_json::json!({ "epoch": epoch, "first_seq": first_seq })
            }).collect::<Vec<_>>(),
            "held": c.held,
            "deleted_below": c.deleted_below,
            "deleted": c.deleted(),
        }),
        Err(e) => serde_json::json!({ "node": i, "error": e }),
    };
    serde_json::json!({ "stream": stream, "nodes": nodes.iter().enumerate().map(node).collect::<Vec<_>>() })
}

/// `owner`: the stream, then a line a node.
fn owner_text(stream: &str, nodes: &[Result<OwnerCopy, String>]) -> String {
    let mut out = format!("stream {stream}\n");
    for (i, n) in nodes.iter().enumerate() {
        let line = match n {
            Err(e) => format!("no answer: {e}"),
            Ok(c) => {
                let runs = match c.runs.is_empty() {
                    true => "none".to_string(),
                    false => (c.runs.iter())
                        .map(|(e, s)| format!("epoch {e} from seq {s}"))
                        .collect::<Vec<_>>()
                        .join(", "),
                };
                let copy = format!("fence {}, {} events, runs: {runs}", c.fence, c.held);
                match c.deleted() {
                    true => format!("deleted below epoch {} ({copy})", c.deleted_below),
                    false => copy,
                }
            }
        };
        out.push_str(&format!("node {i}: {line}\n"));
    }
    out
}

/// The event time of demo event `i` of `count`: running backwards, a second apart.
fn demo_time(i: u64, count: u64) -> u64 {
    (count - i) * 1000
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: `demo --count 2000` panicked in a debug build (the time went below zero
        /// after event 1000).
        #[test]
        fn demo_times_run_backwards_for_any_count(count in 1u64..100_000) {
            let times: Vec<u64> = (0..count).map(|i| demo_time(i, count)).collect();
            prop_assert!(times.windows(2).all(|w| w[0] > w[1]));
        }
    }

    /// Why: a list given while two nodes have not settled can make a takeover of an
    /// owned stream number over acknowledged events. A node stands in the way if it did not
    /// answer, goes by an older list, or has not settled; one that settled under the newest
    /// list does not.
    #[test]
    fn a_node_that_has_not_settled_or_did_not_answer_stands_in_the_way_of_a_list() {
        let said = [
            Some((3, true)),
            Some((3, false)),
            None,
            Some((2, true)),
            Some((3, true)),
        ];
        assert_eq!(unsettled(&said), [1, 2, 3]);
        assert_eq!(
            unsettled(&[Some((0, true)), Some((0, true))]),
            Vec::<usize>::new()
        );
        assert_eq!(unsettled(&[None, None]), [0, 1]);
    }

    /// Why: an operator reads from `owner` who holds the pen, and a script reads its JSON.
    /// Each node's copy is shown as it is, a deleted copy says so (and one taken over at the
    /// floor since does not), and a node that did not answer says why.
    #[test]
    fn owner_shows_each_node_s_copy_and_says_which_are_deleted() {
        let copy = |fence, deleted_below| OwnerCopy {
            fence,
            runs: vec![(3, 0), (7, 4)],
            held: 6,
            deleted_below,
        };
        let nodes = [
            Ok(copy(7, 0)),
            Ok(copy(7, 8)),
            Ok(copy(8, 8)),
            Err("connection refused".to_string()),
            Ok(OwnerCopy {
                runs: vec![],
                ..copy(0, 0)
            }),
        ];
        assert_eq!(
            owner_text("s", &nodes),
            "stream s\n\
             node 0: fence 7, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4\n\
             node 1: deleted below epoch 8 (fence 7, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4)\n\
             node 2: fence 8, 6 events, runs: epoch 3 from seq 0, epoch 7 from seq 4\n\
             node 3: no answer: connection refused\n\
             node 4: fence 0, 6 events, runs: none\n"
        );
        let json = owner_json("s", &nodes);
        assert_eq!(json["stream"], "s");
        assert_eq!(
            json["nodes"][1],
            serde_json::json!({
                "node": 1, "fence": 7, "held": 6, "deleted_below": 8, "deleted": true,
                "runs": [{"epoch": 3, "first_seq": 0}, {"epoch": 7, "first_seq": 4}],
            })
        );
        assert_eq!(json["nodes"][2]["deleted"], false);
        assert_eq!(
            json["nodes"][3],
            serde_json::json!({ "node": 3, "error": "connection refused" })
        );
    }

    /// Why: a node runs only in a build without `sim`, whose sockets and files are the
    /// kernel's (the simulation's build is never one that ships).
    #[test]
    fn a_build_without_the_simulation_runs_a_node() {
        assert!(not_simulated().is_ok());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: an operator who changes the nodes must not change by accident how many nodes a
    /// stream is on, so a file of nodes alone keeps what the newest list says. Before any
    /// list was given that is the nodes' configs, which nothing checked against each other:
    /// if they differ the command must stop and ask, not pick one node's.
    #[test]
    fn a_list_of_nodes_alone_keeps_the_copies_of_the_newest_list_and_asks_if_configs_differ() {
        use icecore_cluster::proto::{PLACEMENT_SCHEME, Rules};
        let rules = |target, class: Option<u8>| Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: target,
            copies: class
                .map(|c| ("scratch/*".to_string(), c))
                .into_iter()
                .collect(),
        };
        let file = |text: &str| serde_json::from_str::<PlaceFile>(text).unwrap();
        let node = r#"{"id": 1, "domain": "a", "addr": "tcp://h:1"}"#;
        let alone = format!("[{node}]");
        // the newest list's, whatever older ones and configs say
        let lists = [
            (0, rules(5, None)),
            (2, rules(3, Some(2))),
            (1, rules(4, None)),
        ];
        let (nodes, by) = place_rules(file(&alone), &lists).unwrap();
        assert_eq!((nodes.len(), nodes[0].id, by), (1, 1, rules(3, Some(2))));
        // configs that agree are the first list's; configs that differ are asked about
        let same = [(0, rules(3, None)), (0, rules(3, None))];
        assert_eq!(place_rules(file(&alone), &same).unwrap().1, rules(3, None));
        let differ = [(0, rules(3, None)), (0, rules(3, Some(2)))];
        let e = place_rules(file(&alone), &differ).unwrap_err().to_string();
        assert!(e.contains("differ") && e.contains("target_copies"), "{e}");
        assert!(place_rules(file(&alone), &[]).is_err(), "no node answered");
        // a file that says: what it says, whatever the nodes go by
        let says =
            format!(r#"{{"nodes": [{node}], "target_copies": 2, "copies": {{"scratch/*": 1}}}}"#);
        assert_eq!(
            place_rules(file(&says), &differ).unwrap().1,
            rules(2, Some(1))
        );
        let says = format!(r#"{{"nodes": [{node}], "target_copies": 4}}"#);
        assert_eq!(place_rules(file(&says), &[]).unwrap().1, rules(4, None));
        // (and a file that is neither is refused, not read as a list of no nodes)
        assert!(serde_json::from_str::<PlaceFile>(r#"{"nodes": []}"#).is_err());
    }

    /// Why: `place` counted any answer as a node told, so the operator whose list lost to
    /// another of the same version was not shown it. A node that did not take the list is
    /// fine only if it goes by exactly that list already.
    #[test]
    fn a_node_goes_by_the_list_given_only_if_version_nodes_and_rules_are_the_same() {
        use icecore_cluster::proto::{Member, PLACEMENT_SCHEME, Rules};
        let member = |id: u32, domain: &str| Member {
            id,
            domain: domain.into(),
            addr: format!("tcp://h{id}:1"),
        };
        let rules = |target| Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: target,
            copies: Default::default(),
        };
        let place = Control::Place {
            version: 4,
            nodes: vec![member(0, "a"), member(1, "b")],
            rules: rules(3),
        };
        let has = |version, nodes, target| ControlResp::Placement {
            version,
            nodes,
            rules: rules(target),
            settled: true,
            waits: vec![],
        };
        let same = vec![member(1, "b"), member(0, "a")];
        assert!(goes_by(&has(4, same.clone(), 3), &place), "in any order");
        assert!(!goes_by(&has(5, same.clone(), 3), &place), "a newer list");
        assert!(!goes_by(&has(3, same.clone(), 3), &place), "an older list");
        assert!(!goes_by(&has(4, same.clone(), 2), &place), "other copies");
        let other = vec![member(1, "c"), member(0, "a")];
        assert!(
            !goes_by(&has(4, other, 3), &place),
            "another list of the version"
        );
        assert!(
            !goes_by(&has(4, same[..1].to_vec(), 3), &place),
            "fewer nodes"
        );
        assert!(!goes_by(&ControlResp::Committed, &place));
    }


    /// Why: a node spends a fifth of its CPU on wake-ups between the runtime's threads, and one
    /// thread for everything takes 8% off at a fixed rate, so it is the default; `--threads`
    /// (worker threads, which only a multi-thread runtime has) keeps meaning what it meant.
    #[test]
    fn serve_runs_on_one_thread_unless_asked_for_workers() {
        let flavor = |extra: &[&str]| {
            let mut a = vec!["icecore-node", "serve", "--config", "c.json"];
            a.extend_from_slice(extra);
            match Cli::try_parse_from(a).map(|c| c.cmd) {
                Ok(Cmd::Serve {
                    runtime, threads, ..
                }) => flavor(runtime, threads).map_err(|e| e.to_string()),
                Ok(_) => unreachable!(),
                Err(e) => Err(e.to_string()),
            }
        };
        assert_eq!(flavor(&[]).unwrap(), Runtime::CurrentThread);
        assert_eq!(flavor(&["--threads", "2"]).unwrap(), Runtime::MultiThread);
        let mt = ["--runtime", "multi-thread"];
        assert_eq!(flavor(&mt).unwrap(), Runtime::MultiThread);
        let ct = ["--runtime", "current-thread"];
        assert_eq!(flavor(&ct).unwrap(), Runtime::CurrentThread);
        assert!(flavor(&["--runtime", "current-thread", "--threads", "2"]).is_err());
        assert!(flavor(&["--runtime", "fibers"]).is_err());
        let one = builder(Runtime::CurrentThread, None).build().unwrap();
        assert_eq!(one.metrics().num_workers(), 1);
        let two = builder(Runtime::MultiThread, Some(2)).build().unwrap();
        assert_eq!(two.metrics().num_workers(), 2);
    }
}

#[cfg(all(test, feature = "mimalloc"))]
mod model_allocator {
    /// Why: mimalloc keeps the pages it frees for its purge delay (1 s in this build) before it
    /// gives them back. On a node without a memory cgroup nothing takes them sooner, so its peak
    /// climbs: CI's @memory scenarios peaked up to 38 MiB above glibc's and failed their bounds
    /// (`memory.feature`, "Many streams of one batch": 120-133 MiB against 128). The node sets
    /// its own, shorter, before it does anything else.
    #[test]
    #[allow(unsafe_code)]
    fn the_node_sets_its_allocator_s_purge_delay() {
        super::set_purge_delay();
        // SAFETY: reading an option of the allocator in use.
        let delay = unsafe { libmimalloc_sys::mi_option_get(super::MI_OPTION_PURGE_DELAY) };
        assert_eq!(delay, super::PURGE_DELAY_MS);
        assert!(
            (1..1000).contains(&delay),
            "{delay} ms: not shorter than the default"
        );
    }

    /// The process's resident bytes (`VmRSS`).
    fn rss() -> u64 {
        let s = std::fs::read_to_string("/proc/self/status").unwrap();
        let kb = (s.lines())
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.trim().strip_suffix("kB"))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap();
        kb << 10
    }

    /// Frees 128 MiB of touched pages and waits up to `wait` for most of them to leave the
    /// process (the allocator purges when it next collects: a node's work does, here a collect
    /// that purges only what its delay let go). Returns whether they did.
    #[allow(unsafe_code)]
    fn given_back_within(wait: std::time::Duration) -> bool {
        // a purge already scheduled (under the delay of the moment: the default 1 s, before the
        // test sets its own, after the harness's own allocations) takes in the pages freed
        // after it at its own deadline, so whatever is pending goes first: else the pages here
        // leave at that deadline, not the delay's (a test named otherwise passed, this one never)
        // SAFETY: a collect that purges all the allocator holds (`force` true).
        unsafe { libmimalloc_sys::mi_collect(true) };
        let before = rss();
        let blocks: Vec<Vec<u8>> = (0..128).map(|i| vec![i as u8 | 1; 1 << 20]).collect();
        let touched = rss();
        assert!(
            touched >= before + (96 << 20),
            "the pages were not touched: {before} -> {touched}"
        );
        drop(blocks);
        let end = icecore_cluster::clock::now() + wait;
        while icecore_cluster::clock::now() < end {
            // SAFETY: a collect that purges only what its delay has let go (`force` false).
            unsafe { libmimalloc_sys::mi_collect(false) };
            if rss() < before + (32 << 20) {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        false
    }

    /// Why: the purge delay is a trade (and the measurement on `set_purge_delay`): freed
    /// pages the allocator keeps count to a node's peak where no memory cgroup takes them
    /// sooner, and pages it gives back at once are faulted and zeroed again by the next batch.
    /// The node's freed pages leave it within 3 times its delay, and no sooner than the
    /// delay asks (the same check with a delay longer than its wait keeps them: it can fail).
    #[test]
    #[allow(unsafe_code)]
    fn the_node_s_allocator_gives_freed_pages_back_within_a_few_times_its_purge_delay() {
        // (3 times: under the default delay (1 s) the pages are still held, so the check fails
        // without `set_purge_delay`)
        let (delay, wait) = (
            std::time::Duration::from_millis(super::PURGE_DELAY_MS as u64),
            3,
        );
        super::set_purge_delay();
        assert!(
            given_back_within(delay * wait),
            "freed pages still held {:?} after a purge delay of {delay:?}",
            delay * wait
        );
        // the control, after: a page keeps the delay it was freed under (and what the first
        // check left pending is purged first, `given_back_within`: a full run under load had the
        // control's pages leave at the first's deadline)
        // SAFETY: sets an option of the allocator in use, which it reads at each purge.
        unsafe { libmimalloc_sys::mi_option_set(super::MI_OPTION_PURGE_DELAY, 10_000) };
        let kept = given_back_within(delay * wait);
        super::set_purge_delay();
        assert!(
            !kept,
            "a delay longer than the wait gave its pages back: the check cannot fail"
        );
    }

    /// Why: an earlier change merged without its `#[global_allocator]`: the node linked mimalloc and set its
    /// option, and allocated with glibc all the same (the test above reads the option, which
    /// mimalloc answers either way). The node's own allocations are mimalloc's.
    #[test]
    #[allow(unsafe_code)]
    fn the_node_allocates_with_mimalloc() {
        let b = Box::new([7u8; 64]);
        // SAFETY: asks whether a live pointer lies in mimalloc's heap.
        let owned = unsafe { libmimalloc_sys::mi_check_owned((&*b as *const [u8; 64]).cast()) };
        assert!(owned, "a Box is not mimalloc's");
    }
}

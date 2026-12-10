use crate::{
    Options, advertisements,
    discovery::{self, Bootstrap},
    profiles::{self, Profile},
    wire,
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use iroh::{
    Endpoint, EndpointAddr, EndpointId, SecretKey,
    endpoint::{Connection, RelayMode},
};
use mesh_llm_protocol::{
    proto::node::{GossipFrame, PeerAnnouncement, SignedNodeRecord},
    protocol::{ALPN_V1, NODE_PROTOCOL_GENERATION},
};
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

pub(crate) struct Node {
    pub index: usize,
    pub key: SecretKey,
    pub endpoint: Endpoint,
    pub profile: Profile,
    pub connections: Mutex<HashMap<EndpointId, Connection>>,
}

pub(crate) struct Shared {
    pub nodes: RwLock<Vec<Arc<Node>>>,
    pub target_nodes: usize,
    pub mesh_id: String,
    pub isolated: bool,
    pub max_output_tokens: u16,
    pub requests: AtomicU64,
    pub gossip_exchanges: AtomicU64,
    pub stream_slots: Arc<Semaphore>,
    snapshots: RwLock<Snapshots>,
    port: u16,
}

#[derive(Default)]
struct Snapshots {
    own: HashMap<usize, Vec<u8>>,
    records: BTreeMap<usize, (PeerAnnouncement, SignedNodeRecord)>,
    all: Option<Vec<u8>>,
}

impl Shared {
    pub(crate) fn nodes(&self) -> Vec<Arc<Node>> {
        self.nodes.read().unwrap().clone()
    }

    pub(crate) fn gossip(&self, index: usize, all: bool) -> Result<Vec<u8>> {
        if !all {
            return self
                .snapshots
                .read()
                .unwrap()
                .own
                .get(&index)
                .cloned()
                .context("node advertisement is not ready");
        }
        ensure!(index == 0, "only the coordinator sends the full inventory");
        let mut snapshot = self.snapshots.write().unwrap();
        if snapshot.all.is_none() {
            let sender_id = snapshot
                .records
                .get(&index)
                .context("node advertisement is not ready")?
                .0
                .endpoint_id
                .clone();
            snapshot.all = Some(
                GossipFrame {
                    r#gen: NODE_PROTOCOL_GENERATION,
                    sender_id,
                    peers: snapshot
                        .records
                        .values()
                        .map(|(ann, _)| ann.clone())
                        .collect(),
                    signed_records: snapshot
                        .records
                        .values()
                        .map(|(_, record)| record.clone())
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
        Ok(snapshot.all.as_ref().unwrap().clone())
    }

    fn refresh(&self) -> Result<()> {
        let nodes = self.nodes();
        let mut snapshot = self.snapshots.write().unwrap();
        for node in &nodes {
            self.update_record(node, &mut snapshot)?;
        }
        Ok(())
    }

    fn register(&self, node: Arc<Node>) -> Result<()> {
        self.update_record(&node, &mut self.snapshots.write().unwrap())?;
        self.nodes.write().unwrap().push(node);
        Ok(())
    }

    fn update_record(&self, node: &Node, snapshot: &mut Snapshots) -> Result<()> {
        let now = discovery::now_ms();
        let ann = advertisements::announcement(
            &node.key,
            &node.endpoint.addr(),
            &node.profile,
            &self.mesh_id,
            self.port,
        )?;
        let record = advertisements::signed_record(&node.key, &ann, now)?;
        let own = GossipFrame {
            r#gen: NODE_PROTOCOL_GENERATION,
            sender_id: ann.endpoint_id.clone(),
            peers: vec![ann.clone()],
            signed_records: vec![record.clone()],
            ..Default::default()
        }
        .encode_to_vec();
        snapshot.own.insert(node.index, own);
        snapshot.records.insert(node.index, (ann, record));
        snapshot.all = None;
        Ok(())
    }
}

pub(crate) async fn run(options: Options) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(options.listen).await?;
    let local_addr = listener.local_addr()?;
    let bootstrap = if options.isolated {
        discovery::isolated_bootstrap(options.join_file.as_deref(), options.mesh_id.as_deref())?
    } else {
        discovery::discover(
            &options.nostr_relay,
            options.mesh_name.as_deref(),
            options.mesh_id.as_deref(),
        )
        .await?
    };
    let relay = select_relay(&options, &bootstrap)?;
    let shared = Arc::new(Shared {
        nodes: RwLock::new(Vec::with_capacity(options.nodes as usize)),
        target_nodes: usize::from(options.nodes),
        mesh_id: bootstrap.mesh_id,
        isolated: options.isolated,
        max_output_tokens: options.max_output_tokens,
        requests: AtomicU64::new(0),
        gossip_exchanges: AtomicU64::new(0),
        stream_slots: Arc::new(Semaphore::new(128)),
        snapshots: RwLock::new(Snapshots::default()),
        port: local_addr.port(),
    });
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(crate::http::listener(listener, shared.clone()));
    tracing::info!(nodes = shared.target_nodes, listen = %local_addr, mesh_id = %shared.mesh_id, "node swarm starting; status endpoint ready");
    let result = lifecycle(shared.clone(), &options, relay, bootstrap.addresses).await;
    let nodes = shared.nodes();
    let leaving = stream::iter(&nodes)
        .map(|node| wire::leaving(node))
        .buffer_unordered(8)
        .collect::<Vec<_>>();
    let _ = tokio::time::timeout(Duration::from_secs(3), leaving).await;
    close_nodes(&nodes).await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    result
}

fn select_relay(options: &Options, bootstrap: &Bootstrap) -> Result<Option<iroh::RelayUrl>> {
    if options.isolated {
        return Ok(None);
    }
    if let Some(url) = &options.relay {
        return Ok(Some(url.parse()?));
    }
    Ok(Some(
        bootstrap
            .addresses
            .iter()
            .find_map(|addr| addr.relay_urls().next())
            .cloned()
            .unwrap_or("https://euc1-1.relay.michaelneale.mesh-llm.iroh.link./".parse()?),
    ))
}

async fn bind_node(index: usize, options: &Options, relay: Option<iroh::RelayUrl>) -> Result<Node> {
    let key = SecretKey::generate();
    let mut builder = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(key.clone())
        .alpns(vec![ALPN_V1.to_vec()]);
    builder = match relay {
        Some(url) => builder.relay_mode(RelayMode::Custom(iroh::RelayMap::from_iter([url]))),
        None => builder.relay_mode(RelayMode::Disabled),
    };
    if options.isolated {
        builder = builder
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0".parse::<std::net::SocketAddr>()?)?;
    } else if !options.direct {
        builder = builder.clear_ip_transports();
    }
    let endpoint = builder.bind().await?;
    if !options.isolated
        && tokio::time::timeout(Duration::from_secs(20), endpoint.online())
            .await
            .is_err()
    {
        endpoint.close().await;
        anyhow::bail!("node {index} could not reach its relay");
    }
    Ok(Node {
        index,
        key,
        endpoint,
        profile: profiles::profile(index),
        connections: Mutex::new(HashMap::new()),
    })
}

async fn accept(node: Arc<Node>, shared: Arc<Shared>) {
    while let Some(incoming) = node.endpoint.accept().await {
        let node = node.clone();
        let shared = shared.clone();
        tokio::spawn(async move {
            match tokio::time::timeout(Duration::from_secs(10), incoming).await {
                Ok(Ok(connection)) => {
                    install_connection(node, shared, connection);
                }
                _ => tracing::debug!("inbound handshake failed"),
            }
        });
    }
}

fn install_connection(node: Arc<Node>, shared: Arc<Shared>, connection: Connection) -> bool {
    let remote = connection.remote_id();
    // No internal all-to-all graph; every simulated identity is already local.
    if shared.nodes().iter().any(|n| n.endpoint.id() == remote) {
        connection.close(0u32.into(), b"local-swarm-peer");
        return false;
    }
    {
        let mut peers = node.connections.lock().unwrap();
        if !peers.contains_key(&remote) && peers.len() >= 64 {
            connection.close(1u32.into(), b"connection-capacity");
            return false;
        }
        if let Some(old) = peers.insert(remote, connection.clone())
            && old.stable_id() != connection.stable_id()
        {
            old.close(0u32.into(), b"connection-replaced");
        }
    }
    tokio::spawn(wire::dispatch(node, shared, connection));
    true
}

async fn join(node: Arc<Node>, shared: Arc<Shared>, addresses: &[EndpointAddr]) -> Result<()> {
    if !node.connections.lock().unwrap().is_empty() {
        return Ok(());
    }
    let mut last_error = anyhow::anyhow!("no bootstrap addresses");
    for offset in 0..addresses.len() {
        let addr = addresses[(node.index + offset) % addresses.len()].clone();
        let attempt = async {
            let connection = node.endpoint.connect(addr, ALPN_V1).await?;
            if let Err(error) = wire::gossip(&node, &shared, &connection, node.index == 0).await {
                connection.close(1u32.into(), b"gossip-failed");
                return Err(error);
            }
            ensure!(
                install_connection(node.clone(), shared.clone(), connection),
                "connection rejected"
            );
            anyhow::Ok(())
        };
        match tokio::time::timeout(Duration::from_secs(15), attempt).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => last_error = error,
            Err(error) => last_error = error.into(),
        }
    }
    Err(last_error).with_context(|| format!("node {} has no bootstrap connection", node.index))
}

async fn lifecycle(
    shared: Arc<Shared>,
    options: &Options,
    relay: Option<iroh::RelayUrl>,
    addresses: Vec<EndpointAddr>,
) -> Result<()> {
    let maintenance = async {
        start_nodes(&shared, options, relay, &addresses).await?;
        maintenance(shared.clone(), addresses).await
    };
    tokio::select! {
        result = maintenance => result,
        result = shutdown() => result.context("wait for shutdown"),
    }
}

async fn start_nodes(
    shared: &Arc<Shared>,
    options: &Options,
    relay: Option<iroh::RelayUrl>,
    addresses: &[EndpointAddr],
) -> Result<()> {
    let started = tokio::time::Instant::now();
    // Each slot covers relay registration through advertisement, not just binding.
    let mut starting = stream::iter(0..shared.target_nodes)
        .map(|index| {
            let relay = relay.clone();
            async move {
                let node = Arc::new(bind_node(index, options, relay).await?);
                shared.register(node.clone())?;
                tokio::spawn(accept(node.clone(), shared.clone()));
                if !addresses.is_empty()
                    && let Err(error) = join(node, shared.clone(), addresses).await
                {
                    tracing::warn!(index, %error, "initial join will retry on heartbeat");
                }
                anyhow::Ok(())
            }
        })
        .buffer_unordered(32);
    let mut completed = 0;
    while let Some(result) = starting.next().await {
        result?;
        completed += 1;
        if completed == 1 || completed % 100 == 0 || completed == shared.target_nodes {
            tracing::info!(
                completed,
                target = shared.target_nodes,
                elapsed_secs = started.elapsed().as_secs_f64(),
                "node startup progress"
            );
        }
    }
    tracing::info!(nodes = completed, "single-process node swarm ready");
    Ok(())
}

async fn maintenance(shared: Arc<Shared>, addresses: Vec<EndpointAddr>) -> Result<()> {
    let mut heartbeat = tokio::time::interval(Duration::from_secs(60));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut refreshed_at = tokio::time::Instant::now();
    loop {
        heartbeat.tick().await;
        if refreshed_at.elapsed() >= Duration::from_secs(15 * 60) {
            shared.refresh()?;
            refreshed_at = tokio::time::Instant::now();
        }
        maintain_nodes(&shared, &addresses).await;
    }
}

async fn maintain_nodes(shared: &Arc<Shared>, addresses: &[EndpointAddr]) {
    let nodes = shared.nodes();
    stream::iter(&nodes).for_each_concurrent(4, |node| async {
        if !addresses.is_empty() && let Err(error) = join(node.clone(), shared.clone(), addresses).await {
            tracing::warn!(index = node.index, %error, "bootstrap join will retry on next heartbeat");
        }
        let peer = node.connections.lock().unwrap().values().next().cloned();
        if let Some(connection) = peer {
            let _ = tokio::time::timeout(Duration::from_secs(10), wire::gossip(node, shared, &connection, node.index == 0)).await;
        }
    }).await;
    let connected = nodes
        .iter()
        .filter(|n| !n.connections.lock().unwrap().is_empty())
        .count();
    tracing::info!(
        connected_nodes = connected,
        requests = shared.requests.load(Ordering::Relaxed),
        "swarm heartbeat"
    );
}

async fn shutdown() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! { result = tokio::signal::ctrl_c() => result, _ = terminate.recv() => Ok(()) }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

async fn close_nodes(nodes: &[Arc<Node>]) {
    let closing = stream::iter(nodes).for_each_concurrent(16, |node| node.endpoint.close());
    if tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .is_err()
    {
        tracing::warn!("endpoint shutdown deadline reached after departure announcements");
    }
}

#[cfg(test)]
mod tests;

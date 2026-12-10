use crate::{
    http,
    swarm::{Node, Shared},
};
use anyhow::{Context, Result, ensure};
use iroh::endpoint::{Connection, RecvStream, SendStream};
use mesh_llm_protocol::{proto::node as proto, protocol::*};
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;

pub(crate) async fn read_frame(recv: &mut RecvStream) -> Result<Vec<u8>> {
    let mut prefix = [0; 4];
    recv.read_exact(&mut prefix).await?;
    let length = u32::from_le_bytes(prefix) as usize;
    ensure!(length <= MAX_CONTROL_FRAME_BYTES, "oversized frame");
    let mut bytes = Vec::new();
    tokio::io::AsyncReadExt::take(recv, length as u64)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(bytes.len() == length, "truncated frame");
    Ok(bytes)
}

pub(crate) fn validate_gossip(bytes: &[u8], connection: &Connection) -> Result<proto::GossipFrame> {
    let frame = proto::GossipFrame::decode(bytes)?;
    frame.validate_frame()?;
    ensure!(
        frame.sender_id.as_slice() == connection.remote_id().as_bytes(),
        "forged gossip sender"
    );
    Ok(frame)
}

pub(crate) async fn gossip(
    node: &Node,
    shared: &Shared,
    connection: &Connection,
    all: bool,
) -> Result<()> {
    let (mut send, mut recv) = connection.open_bi().await?;
    send.write_all(&[STREAM_GOSSIP]).await?;
    let bytes = shared.gossip(node.index, all)?;
    write_len_prefixed(&mut send, &bytes).await?;
    send.finish()?;
    let frame = validate_gossip(&read_frame(&mut recv).await?, connection)?;
    if let Some(peer) = frame
        .peers
        .iter()
        .find(|peer| peer.endpoint_id.as_slice() == connection.remote_id().as_bytes())
    {
        ensure!(
            peer.mesh_id
                .as_ref()
                .is_none_or(|id| id.is_empty() || id == &shared.mesh_id),
            "bootstrap belongs to another mesh"
        );
    }
    shared
        .gossip_exchanges
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

pub(crate) async fn dispatch(node: Arc<Node>, shared: Arc<Shared>, connection: Connection) {
    let remote = connection.remote_id();
    loop {
        let Ok((send, recv)) = connection.accept_bi().await else {
            break;
        };
        let Ok(permit) = shared.stream_slots.clone().try_acquire_owned() else {
            drop((send, recv));
            continue;
        };
        let node = node.clone();
        let shared = shared.clone();
        let connection = connection.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(error) = tokio::time::timeout(
                Duration::from_secs(15),
                handle(&node, &shared, &connection, send, recv),
            )
            .await
            .context("stream deadline")
            .and_then(|r| r)
            {
                tracing::debug!(%remote, %error, "mesh stream ended");
            }
        });
    }
    let mut connections = node.connections.lock().unwrap();
    if connections
        .get(&remote)
        .is_some_and(|current| current.stable_id() == connection.stable_id())
    {
        connections.remove(&remote);
    }
}

async fn handle(
    node: &Node,
    shared: &Shared,
    connection: &Connection,
    mut send: SendStream,
    mut recv: RecvStream,
) -> Result<()> {
    let mut tag = [0];
    recv.read_exact(&mut tag).await?;
    match tag[0] {
        STREAM_GOSSIP => {
            validate_gossip(&read_frame(&mut recv).await?, connection)?;
            let bytes = shared.gossip(node.index, node.index == 0)?;
            write_len_prefixed(&mut send, &bytes).await?;
            shared
                .gossip_exchanges
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        STREAM_TUNNEL_HTTP => {
            http::serve(&mut recv, &mut send, shared, Some(node.index)).await?;
        }
        STREAM_ROUTE_REQUEST => {
            let request =
                proto::RouteTableRequest::decode(read_frame(&mut recv).await?.as_slice())?;
            request.validate_frame()?;
            let routes = shared
                .nodes()
                .iter()
                .flat_map(|n| {
                    n.profile.models.iter().map(move |model| proto::RouteEntry {
                        endpoint_id: n.key.public().as_bytes().to_vec(),
                        model: model.id.into(),
                    })
                })
                .collect();
            let table = proto::RouteTable {
                entries: routes,
                mesh_id: Some(shared.mesh_id.clone()),
                r#gen: NODE_PROTOCOL_GENERATION,
            };
            write_len_prefixed(&mut send, &table.encode_to_vec()).await?;
        }
        STREAM_PEER_DOWN | STREAM_PEER_LEAVING => {
            let _ = read_frame(&mut recv).await?;
        }
        _ => {
            anyhow::bail!("unsupported stream {}", tag[0]);
        }
    }
    send.finish()?;
    Ok(())
}

pub(crate) async fn leaving(node: &Node) {
    let peers: Vec<_> = node.connections.lock().unwrap().values().cloned().collect();
    let bytes = proto::PeerLeaving {
        peer_id: node.key.public().as_bytes().to_vec(),
        r#gen: NODE_PROTOCOL_GENERATION,
    }
    .encode_to_vec();
    for peer in peers {
        let message = async {
            let (mut send, _) = peer.open_bi().await?;
            send.write_all(&[STREAM_PEER_LEAVING]).await?;
            write_len_prefixed(&mut send, &bytes).await?;
            send.finish()?;
            anyhow::Ok(())
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), message).await;
    }
}

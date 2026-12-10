use super::*;
use crate::wire;
use clap::Parser;
use mesh_llm_protocol::{proto::node as proto, protocol::*};
use serde_json::Value;

async fn isolated_swarm(count: usize) -> Arc<Shared> {
    let options = Options::parse_from(["mesh-node-swarm", "--isolated"]);
    let mut nodes = Vec::new();
    for index in 0..count {
        nodes.push(Arc::new(bind_node(index, &options, None).await.unwrap()));
    }
    let shared = Arc::new(Shared {
        nodes: RwLock::new(nodes),
        target_nodes: count,
        mesh_id: "0123456789abcdef0123456789abcdef".into(),
        isolated: true,
        max_output_tokens: 8,
        requests: AtomicU64::new(0),
        gossip_exchanges: AtomicU64::new(0),
        stream_slots: Arc::new(Semaphore::new(128)),
        snapshots: RwLock::new(Snapshots::default()),
        port: 19438,
    });
    shared.refresh().unwrap();
    shared
}

async fn exchange(connection: &Connection, tag: u8, bytes: &[u8]) -> Vec<u8> {
    let (mut send, mut recv) = connection.open_bi().await.unwrap();
    send.write_all(&[tag]).await.unwrap();
    if tag == STREAM_TUNNEL_HTTP {
        send.write_all(bytes).await.unwrap();
    } else {
        write_len_prefixed(&mut send, bytes).await.unwrap();
    }
    send.finish().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        if tag == STREAM_TUNNEL_HTTP {
            recv.read_to_end(1024 * 1024).await.unwrap()
        } else {
            wire::read_frame(&mut recv).await.unwrap()
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn partial_startup_serves_early_nodes_and_updates_cached_inventory() {
    let shared = isolated_swarm(0).await;
    let options = Options::parse_from(["mesh-node-swarm", "--isolated"]);
    let later_index = Arc::new(bind_node(7, &options, None).await.unwrap());
    shared.register(later_index.clone()).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(accept(later_index.clone(), shared.clone()));
    let client = bind_node(100, &options, None).await.unwrap();
    let connection = client
        .endpoint
        .connect(later_index.endpoint.addr(), ALPN_V1)
        .await
        .unwrap();
    let body = serde_json::json!({"model":later_index.profile.models[0].id,
        "messages":[{"role":"user","content":"hello"}]})
    .to_string();
    let request = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let response = exchange(&connection, STREAM_TUNNEL_HTTP, request.as_bytes()).await;
    let text = std::str::from_utf8(&response).unwrap();
    assert!(text.starts_with("HTTP/1.1 200"));
    assert!(text.contains(later_index.profile.models[0].id));
    assert!(shared.gossip(0, true).is_err());

    let coordinator = Arc::new(bind_node(0, &options, None).await.unwrap());
    shared.register(coordinator).unwrap();
    let first = proto::GossipFrame::decode(shared.gossip(0, true).unwrap().as_slice()).unwrap();
    assert_eq!(first.peers.len(), 2);
    assert_eq!(first.signed_records.len(), 2);
    let final_node = Arc::new(bind_node(1, &options, None).await.unwrap());
    shared.register(final_node).unwrap();
    let updated = proto::GossipFrame::decode(shared.gossip(0, true).unwrap().as_slice()).unwrap();
    assert_eq!(updated.peers.len(), 3);
    assert_eq!(updated.signed_records.len(), 3);
    assert_eq!(updated.sender_id, first.sender_id);
    assert_eq!(shared.requests.load(Ordering::Relaxed), 1);
    client.endpoint.close().await;
    close_nodes(&shared.nodes()).await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

#[tokio::test]
async fn fifty_distinct_nodes_gossip_signed_profiles_and_execute_assigned_inference() {
    let shared = isolated_swarm(50).await;
    let mut tasks = tokio::task::JoinSet::new();
    for node in shared.nodes() {
        tasks.spawn(accept(node.clone(), shared.clone()));
    }
    let client = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
        .unwrap()
        .bind()
        .await
        .unwrap();
    let query = proto::GossipFrame {
        r#gen: NODE_PROTOCOL_GENERATION,
        sender_id: client.id().as_bytes().to_vec(),
        ..Default::default()
    }
    .encode_to_vec();
    let mut ids = std::collections::HashSet::new();
    for node in shared.nodes() {
        let connection = tokio::time::timeout(
            Duration::from_secs(30),
            client.connect(node.endpoint.addr(), ALPN_V1),
        )
        .await
        .unwrap()
        .unwrap();
        let bytes = exchange(&connection, STREAM_GOSSIP, &query).await;
        let frame = wire::validate_gossip(&bytes, &connection).unwrap();
        assert_eq!(connection.remote_id(), node.endpoint.id());
        assert!(ids.insert(connection.remote_id()));
        assert_eq!(frame.peers.len(), if node.index == 0 { 50 } else { 1 });
        assert!(frame.peers.iter().all(|p| p.vram_bytes > 0));
        if node.index == 0 {
            assert_eq!(frame.signed_records.len(), 50);
        }
        let model = node.profile.models[0].id;
        let body = serde_json::json!({"model":model,"messages":[{"role":"user","content":"test"}],"max_tokens":1000}).to_string();
        let request = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let response = exchange(&connection, STREAM_TUNNEL_HTTP, request.as_bytes()).await;
        let text = std::str::from_utf8(&response).unwrap();
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        let body: Value = serde_json::from_str(text.split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["model"], model);
        assert_eq!(body["usage"]["completion_tokens"], 8);
        let request = b"POST /v1/chat/completions HTTP/1.1\r\nContent-Length: 19\r\n\r\n{\"model\":\"missing\"}";
        let response = exchange(&connection, STREAM_TUNNEL_HTTP, request).await;
        assert!(response.starts_with(b"HTTP/1.1 404"));
        connection.close(0u32.into(), b"test-complete");
    }
    assert_eq!(shared.requests.load(Ordering::Relaxed), 50);
    client.close().await;
    close_nodes(&shared.nodes()).await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

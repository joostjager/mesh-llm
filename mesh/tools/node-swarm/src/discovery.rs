use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{SinkExt, StreamExt, stream};
use iroh::{EndpointAddr, TransportAddr};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_tungstenite::tungstenite::Message;

const RELAYS: &[&str] = &[
    "wss://relay.ditto.pub",
    "wss://relay.primal.net",
    "wss://relay.nostr.net",
];

#[derive(Clone, Deserialize)]
struct Listing {
    invite_token: String,
    mesh_id: Option<String>,
    name: Option<String>,
    node_count: usize,
}

pub(crate) struct Bootstrap {
    pub mesh_id: String,
    pub addresses: Vec<EndpointAddr>,
}

pub(crate) fn isolated_bootstrap(
    join_file: Option<&Path>,
    mesh_id: Option<&str>,
) -> Result<Bootstrap> {
    let Some(path) = join_file else {
        ensure!(
            mesh_id.is_none(),
            "--isolated --mesh-id requires --join-file"
        );
        return Ok(Bootstrap {
            mesh_id: hex::encode(rand::random::<[u8; 16]>()),
            addresses: Vec::new(),
        });
    };
    let mesh_id = mesh_id
        .filter(|id| !id.is_empty())
        .context("an isolated join requires a nonempty mesh ID")?;
    let token = std::fs::read_to_string(path).context("read isolated bootstrap file")?;
    let address = decode_token(token.trim())?;
    ensure!(
        address
            .addrs
            .iter()
            .all(|addr| matches!(addr, TransportAddr::Ip(ip) if ip.ip().is_loopback())),
        "isolated bootstrap must contain only loopback IP addresses and no relays"
    );
    Ok(Bootstrap {
        mesh_id: mesh_id.into(),
        addresses: vec![address],
    })
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) async fn discover(
    relays: &[String],
    name: Option<&str>,
    mesh_id: Option<&str>,
) -> Result<Bootstrap> {
    let urls: Vec<_> = if relays.is_empty() {
        RELAYS.iter().map(|r| (*r).to_owned()).collect()
    } else {
        relays.to_vec()
    };
    let mut listings: Vec<_> = stream::iter(urls)
        .map(|url| async move {
            match tokio::time::timeout(Duration::from_secs(8), fetch(&url)).await {
                Ok(Ok(listings)) => {
                    tracing::debug!(%url, listings = listings.len(), "discovery relay queried");
                    listings
                }
                Ok(Err(error)) => {
                    tracing::debug!(%url, %error, "discovery relay unavailable");
                    Vec::new()
                }
                Err(error) => {
                    tracing::debug!(%url, %error, "discovery relay timed out");
                    Vec::new()
                }
            }
        })
        .buffer_unordered(5)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect();
    listings.retain(|l| {
        name.is_none_or(|name| {
            l.name
                .as_deref()
                .is_some_and(|n| n.eq_ignore_ascii_case(name))
        })
    });
    listings.retain(|listing| mesh_id.is_none_or(|id| listing.mesh_id.as_deref() == Some(id)));
    listings.sort_by_key(|l| std::cmp::Reverse(l.node_count));
    let mut selected = None;
    let mut addresses = Vec::new();
    for listing in listings {
        let Some(id) = listing.mesh_id.filter(|id| !id.is_empty()) else {
            continue;
        };
        if selected.as_ref().is_some_and(|current| current != &id) {
            continue;
        }
        let Ok(addr) = decode_token(&listing.invite_token) else {
            continue;
        };
        selected.get_or_insert(id);
        if !addresses.iter().any(|a: &EndpointAddr| a.id == addr.id) {
            addresses.push(addr);
        }
        if addresses.len() == 4 {
            break;
        }
    }
    let Some(mesh_id) = selected else {
        bail!(
            "no unrestricted published mesh found; use --nostr-relay or --mesh-name to select the test mesh"
        )
    };
    tracing::info!(%mesh_id, bootstrap_nodes = addresses.len(), "discovered community mesh");
    Ok(Bootstrap { mesh_id, addresses })
}

fn decode_token(token: &str) -> Result<EndpointAddr> {
    let bytes = URL_SAFE_NO_PAD
        .decode(token)
        .context("decode published endpoint")?;
    let addr: EndpointAddr = serde_json::from_slice(&bytes)
        .context("this simulator requires an unrestricted mesh endpoint")?;
    ensure!(!addr.addrs.is_empty(), "endpoint has no addresses");
    Ok(addr)
}

async fn fetch(url: &str) -> Result<Vec<Listing>> {
    fetch_with_window(url, Duration::from_secs(7)).await
}

async fn fetch_with_window(url: &str, window: Duration) -> Result<Vec<Listing>> {
    let deadline = tokio::time::Instant::now() + window;
    let (mut socket, _) =
        tokio::time::timeout_at(deadline, tokio_tungstenite::connect_async(url)).await??;
    let now = now_ms() / 1000;
    let request = json!(["REQ", "node-swarm", {"kinds":[31990],"#k":["mesh-llm"],"since":now.saturating_sub(900),"limit":64}]);
    socket
        .send(Message::Text(request.to_string().into()))
        .await?;
    let mut listings = Vec::new();
    // Some relays deliver listings but never EOSE. Keep those verified results
    // when the discovery window ends instead of losing the entire relay batch.
    while let Ok(Some(message)) = tokio::time::timeout_at(deadline, socket.next()).await {
        let message = message?;
        if let Message::Ping(data) = message {
            socket.send(Message::Pong(data)).await?;
            continue;
        }
        let Message::Text(text) = message else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        if value[0] == "EOSE" {
            break;
        }
        if value[0] != "EVENT" || value[1] != "node-swarm" {
            continue;
        }
        if let Some(listing) = parse_listing(&value[2], now) {
            listings.push(listing);
        }
        if listings.len() == 64 {
            break;
        }
    }
    drop(socket);
    Ok(listings)
}

fn parse_listing(value: &Value, now: u64) -> Option<Listing> {
    let event: nostr::event::Event = serde_json::from_value(value.clone()).ok()?;
    if event.kind.as_u16() != 31990 || event.verify().is_err() {
        return None;
    }
    let created = event.created_at.as_secs();
    if created > now + 120 || now.saturating_sub(created) > 900 {
        return None;
    }
    if event.tags.iter().any(|tag| {
        let fields = tag.as_slice();
        fields.first().is_some_and(|v| v == "expiration")
            && fields
                .get(1)
                .and_then(|v| v.parse::<u64>().ok())
                .is_none_or(|expires| expires <= now)
    }) {
        return None;
    }
    serde_json::from_str(&event.content).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn isolated_joins_reject_external_transports_and_require_mesh_identity() {
        assert!(isolated_bootstrap(None, Some("test")).is_err());
        assert!(isolated_bootstrap(Some(Path::new("unused")), None).is_err());
        let key = iroh::SecretKey::generate();
        let loopback =
            EndpointAddr::new(key.public()).with_ip_addr("127.0.0.1:1234".parse().unwrap());
        let lan = EndpointAddr::new(key.public()).with_ip_addr("192.168.1.2:1234".parse().unwrap());
        let relayed = loopback
            .clone()
            .with_relay_url("https://relay.invalid/".parse().unwrap());
        let path = std::env::temp_dir().join(format!(
            "mesh-swarm-bootstrap-{:016x}",
            rand::random::<u64>()
        ));
        for (address, allowed) in [(loopback, true), (lan, false), (relayed, false)] {
            let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&address).unwrap());
            std::fs::write(&path, token).unwrap();
            let bootstrap = isolated_bootstrap(Some(&path), Some("test"));
            assert_eq!(bootstrap.is_ok(), allowed);
            if let Ok(bootstrap) = bootstrap {
                assert_eq!(bootstrap.mesh_id, "test");
                assert_eq!(bootstrap.addresses, vec![address]);
            }
        }
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn malformed_and_unsigned_discovery_events_are_ignored() {
        assert!(parse_listing(&json!({"content":"{}"}), 1000).is_none());
        assert!(decode_token("not a token").is_err());
    }
    #[test]
    fn endpoint_tokens_round_trip() {
        let key = iroh::SecretKey::generate();
        let addr = EndpointAddr::new(key.public()).with_ip_addr("127.0.0.1:1234".parse().unwrap());
        let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&addr).unwrap());
        assert_eq!(decode_token(&token).unwrap(), addr);
    }

    #[tokio::test]
    async fn discovery_keeps_verified_events_when_relay_omits_eose() {
        use nostr::event::FinalizeEvent;
        use nostr::prelude::{EventBuilder, Keys, Kind};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let event = EventBuilder::new(
            Kind::Custom(31990),
            json!({
                "invite_token":"fixture", "mesh_id":"test", "node_count":1
            })
            .to_string(),
        )
        .finalize(&Keys::generate())
        .unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
            let _ = socket.next().await;
            socket
                .send(Message::Text(
                    json!(["EVENT", "node-swarm", event]).to_string().into(),
                ))
                .await
                .unwrap();
            while socket.next().await.is_some() {}
        });
        let listings = tokio::time::timeout(
            Duration::from_secs(10),
            fetch_with_window(&url, Duration::from_secs(1)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(listings.len(), 1);
        server.abort();
        let _ = server.await;
    }
}

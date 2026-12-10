use crate::{discovery::now_ms, swarm::Shared};
use anyhow::{Result, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::Rng;
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAX_HEADER: usize = 64 * 1024;
const MAX_BODY: usize = 1024 * 1024;
const WORDS: &[&str] = &[
    "river", "amber", "cloud", "signal", "orbit", "green", "stone", "light", "vector", "forest",
    "silver", "window", "island", "winter", "field", "ocean",
];

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
}
struct Response {
    status: u16,
    content_type: &'static str,
    body: String,
}

pub(crate) async fn listener(listener: tokio::net::TcpListener, shared: Arc<Shared>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            break;
        };
        let Ok(permit) = shared.stream_slots.clone().try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let shared = shared.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let (mut read, mut write) = stream.into_split();
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(15),
                serve(&mut read, &mut write, &shared, None),
            )
            .await;
        });
    }
}

pub(crate) async fn serve<R, W>(
    read: &mut R,
    write: &mut W,
    shared: &Shared,
    assigned_node: Option<usize>,
) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let response = match read_request(read).await {
        Ok(request) => route(request, shared, assigned_node),
        Err(error) => error_response(400, &error.to_string()),
    };
    let reason = match response.status {
        200 => "OK",
        404 => "Not Found",
        _ => "Bad Request",
    };
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\nX-Mesh-Synthetic: true\r\n\r\n",
        response.status,
        reason,
        response.content_type,
        response.body.len()
    );
    write.write_all(header.as_bytes()).await?;
    write.write_all(response.body.as_bytes()).await?;
    write.flush().await?;
    Ok(())
}

async fn read_request<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Request> {
    let mut bytes = Vec::with_capacity(4096);
    let end = loop {
        if let Some(offset) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
            break offset + 4;
        }
        ensure!(bytes.len() < MAX_HEADER, "HTTP header exceeds limit");
        let mut buffer = [0; 4096];
        let count = reader.read(&mut buffer).await?;
        ensure!(count > 0, "incomplete HTTP header");
        bytes.extend_from_slice(&buffer[..count]);
    };
    ensure!(end <= MAX_HEADER, "HTTP header exceeds limit");
    let head = std::str::from_utf8(&bytes[..end])?;
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split_whitespace();
    let method = request_line.next().unwrap_or_default().to_owned();
    let path = request_line
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default()
        .to_owned();
    ensure!(
        request_line.next() == Some("HTTP/1.1") && request_line.next().is_none(),
        "expected HTTP/1.1"
    );
    let mut length = None;
    for line in lines.filter(|line| !line.is_empty()) {
        let Some((name, value)) = line.split_once(':') else {
            bail!("invalid HTTP header")
        };
        ensure!(
            !name.eq_ignore_ascii_case("transfer-encoding"),
            "transfer encoding is unsupported; send Content-Length"
        );
        if name.eq_ignore_ascii_case("content-length") {
            ensure!(length.is_none(), "duplicate Content-Length");
            length = Some(value.trim().parse::<usize>()?);
        }
    }
    let length = length.unwrap_or(0);
    ensure!(length <= MAX_BODY, "request body exceeds limit");
    let mut body = bytes.split_off(end);
    ensure!(body.len() <= length, "unexpected trailing request bytes");
    let remaining = length - body.len();
    reader.take(remaining as u64).read_to_end(&mut body).await?;
    ensure!(body.len() == length, "incomplete HTTP body");
    Ok(Request { method, path, body })
}

fn route(mut request: Request, shared: &Shared, assigned_node: Option<usize>) -> Response {
    let nodes = shared.nodes();
    let mut node = assigned_node;
    if assigned_node.is_none()
        && let Some(rest) = request.path.strip_prefix("/nodes/")
    {
        let Some((index, path)) = rest.split_once('/') else {
            return error_response(404, "unknown node path");
        };
        node = index.parse::<usize>().ok();
        if node.is_none_or(|i| !nodes.iter().any(|n| n.index == i)) {
            return error_response(404, "unknown node");
        }
        request.path = format!("/{path}");
    }
    if request.method == "GET" && matches!(request.path.as_str(), "/health" | "/healthz") {
        return json_response(json!({"status":"ok"}));
    }
    if assigned_node.is_none() && request.method == "GET" && request.path == "/status" {
        return status(shared);
    }
    let models: std::collections::BTreeSet<_> = nodes
        .iter()
        .filter(|n| node.is_none_or(|index| n.index == index))
        .flat_map(|n| n.profile.models.iter().map(|m| m.id))
        .collect();
    if request.method == "GET" && request.path == "/v1/models" {
        return json_response(
            json!({"object":"list","data":models.iter().map(|id|json!({"id":id,"object":"model","created":0,"owned_by":"mesh"})).collect::<Vec<_>>()}),
        );
    }
    if request.method != "POST" {
        return error_response(404, "unknown endpoint");
    }
    let Ok(body) = serde_json::from_slice::<Value>(&request.body) else {
        return error_response(400, "invalid JSON");
    };
    let model = body["model"].as_str().unwrap_or("auto");
    let model = if model == "auto" {
        models.first().copied().unwrap_or_default()
    } else {
        model
    };
    if !models.contains(model) {
        return error_response(404, "model is not served by the assigned node");
    }
    shared.requests.fetch_add(1, Ordering::Relaxed);
    match request.path.as_str() {
        "/v1/chat/completions" | "/v1/completions" => completion(
            &body,
            model,
            shared.max_output_tokens,
            request.path.contains("/chat/"),
        ),
        "/v1/embeddings" => embeddings(&body, model),
        _ => error_response(404, "unknown endpoint"),
    }
}

fn completion(body: &Value, model: &str, limit: u16, chat: bool) -> Response {
    if body
        .get("n")
        .and_then(Value::as_u64)
        .is_some_and(|n| n != 1)
    {
        return error_response(400, "only n=1 is supported");
    }
    let requested = body["max_completion_tokens"]
        .as_u64()
        .or_else(|| body["max_tokens"].as_u64())
        .unwrap_or(u64::from(limit));
    let tokens = requested.min(u64::from(limit)) as usize;
    let text = random_text(tokens);
    let id = format!("chatcmpl-{:016x}", rand::random::<u64>());
    let created = now_ms() / 1000;
    let usage = json!({"prompt_tokens":0,"completion_tokens":tokens,"total_tokens":tokens});
    if body["stream"] == true {
        let object = if chat {
            "chat.completion.chunk"
        } else {
            "text_completion"
        };
        let choice = if chat {
            json!({"index":0,"delta":{"role":"assistant","content":text},"finish_reason":null})
        } else {
            json!({"index":0,"text":text,"finish_reason":null})
        };
        let final_choice = if chat {
            json!({"index":0,"delta":{},"finish_reason":"stop"})
        } else {
            json!({"index":0,"text":"","finish_reason":"stop"})
        };
        let first =
            json!({"id":id,"object":object,"created":created,"model":model,"choices":[choice]});
        let last = json!({"id":id,"object":object,"created":created,"model":model,"choices":[final_choice]});
        let mut data = format!("data: {first}\n\ndata: {last}\n\n");
        if body["stream_options"]["include_usage"] == true {
            data.push_str(&format!("data: {}\n\n", json!({"id":id,"object":object,"created":created,"model":model,"choices":[],"usage":usage})));
        }
        data.push_str("data: [DONE]\n\n");
        return Response {
            status: 200,
            content_type: "text/event-stream",
            body: data,
        };
    }
    let choice = if chat {
        json!({"index":0,"message":{"role":"assistant","content":text},"finish_reason":"stop"})
    } else {
        json!({"index":0,"text":text,"finish_reason":"stop"})
    };
    json_response(
        json!({"id":id,"object":if chat {"chat.completion"}else{"text_completion"},"created":created,"model":model,"choices":[choice],"usage":usage}),
    )
}

fn random_text(tokens: usize) -> String {
    let mut rng = rand::rng();
    (0..tokens)
        .map(|_| WORDS[rng.random_range(0..WORDS.len())])
        .collect::<Vec<_>>()
        .join(" ")
}

fn embeddings(body: &Value, model: &str) -> Response {
    let dimensions = body["dimensions"].as_u64().unwrap_or(1536);
    if dimensions == 0 || dimensions > 3072 {
        return error_response(400, "dimensions must be between 1 and 3072");
    }
    if body["encoding_format"]
        .as_str()
        .is_some_and(|s| s != "float")
    {
        return error_response(400, "only float embeddings are supported");
    }
    let count = match &body["input"] {
        Value::String(_) => 1,
        Value::Array(inputs) if inputs.len() <= 16 && inputs.iter().all(Value::is_string) => {
            inputs.len()
        }
        _ => return error_response(400, "input must be text or up to 16 texts"),
    };
    let mut rng = rand::rng();
    let data: Vec<_> = (0..count)
        .map(|index| {
            let embedding: Vec<f32> = (0..dimensions)
                .map(|_| rng.random_range(-1.0..1.0))
                .collect();
            json!({"object":"embedding","index":index,"embedding":embedding})
        })
        .collect();
    json_response(
        json!({"object":"list","model":model,"data":data,"usage":{"prompt_tokens":0,"total_tokens":0}}),
    )
}

fn status(shared: &Shared) -> Response {
    let nodes = shared.nodes();
    json_response(json!({
        "synthetic":true,"mesh_id":shared.mesh_id,"node_count":shared.target_nodes,
        "ready_nodes":nodes.len(),
        "requests":shared.requests.load(Ordering::Relaxed),"gossip_exchanges":shared.gossip_exchanges.load(Ordering::Relaxed),
        "nodes":nodes.iter().map(|node| json!({
            "id":node.endpoint.id().to_string(),"index":node.index,"profile":node.profile,
            "connections":node.connections.lock().unwrap().len(),
            "bootstrap":if shared.isolated { Some(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&node.endpoint.addr()).unwrap())) } else { None },
        })).collect::<Vec<_>>()
    }))
}

fn json_response(body: Value) -> Response {
    Response {
        status: 200,
        content_type: "application/json",
        body: body.to_string(),
    }
}
fn error_response(status: u16, message: &str) -> Response {
    Response {
        status,
        content_type: "application/json",
        body: json!({"error":{"message":message,"type":"invalid_request_error"}}).to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn completion_output_is_bounded_and_stream_terminates() {
        let response = completion(&json!({"max_tokens":1000000}), "model", 4, true);
        let body: Value = serde_json::from_str(&response.body).unwrap();
        assert_eq!(
            body["choices"][0]["message"]["content"]
                .as_str()
                .unwrap()
                .split_whitespace()
                .count(),
            4
        );
        let response = completion(
            &json!({"stream":true,"stream_options":{"include_usage":true}}),
            "model",
            4,
            true,
        );
        assert!(response.body.ends_with("data: [DONE]\n\n"));
        assert!(response.body.contains("chat.completion.chunk"));
        assert!(response.body.contains("\"completion_tokens\":4"));
    }
    #[tokio::test]
    async fn request_parser_rejects_unbounded_or_ambiguous_bodies() {
        for bytes in [
            "POST /v1/chat/completions HTTP/1.1\r\nContent-Length: 99999999\r\n\r\n",
            "POST /v1/chat/completions HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
            "POST /v1/chat/completions HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
        ] {
            assert!(read_request(&mut bytes.as_bytes()).await.is_err());
        }
    }
}

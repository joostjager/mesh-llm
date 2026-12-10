# Single-process node swarm

`mesh-node-swarm` creates 50 synthetic MeshLLM hosts in one native process. Each has an independent Ed25519/QUIC identity, a realistic hostname, a varied GPU and RAM profile, and a model list sized for that hardware. All requests execute through one in-process dummy inference implementation. This is for the controlled community-mesh test described in this chat; generated text and embeddings are random.

This directory is an independent Cargo workspace. It uses the repository's wire-protocol crate, but does not link the Mesh host runtime, Skippy, model backends, plugins, telemetry, or UI. It does not modify the product workspace or the existing Docker swarm. No Docker image, model download, external inference endpoint, child process, or invite-token configuration is needed.

## Build and run

From this directory, using the native Rust toolchain and `just`:

```sh
just build
./target/release/mesh-node-swarm
```

Or from the repository root:

```sh
just --justfile mesh/tools/node-swarm/justfile run --nodes 50
```

The default performs one authenticated Nostr discovery pass, selects the largest unrestricted published mesh, closes the discovery sockets, and joins it. `--mesh-name NAME` selects a particular published test mesh; repeat `--nostr-relay URL` to override discovery relays. The process never publishes a new mesh listing. A failed discovery is an error; it does not silently create a different public mesh. Signed-bootstrap/owner-admission meshes are deliberately unsupported.

The default transport is relay-only. That avoids the repetitive STUN, direct-address discovery, and NAT hole punching observed in the full-host swarm. It still creates one minimal Iroh endpoint per identity, because peers authenticate and route by that identity. All endpoints share one current-thread Tokio runtime and one scheduler. `--relay URL` chooses their relay; otherwise they use a relay from the discovered bootstrap. `--direct` enables normal direct UDP paths when testing those paths matters more than minimum idle work.

Startup pipelines up to 32 nodes concurrently through relay registration, advertisement, and bootstrap join. Each reachable node immediately advertises and accepts inference while the remaining nodes are still starting. The status endpoint is available after discovery and reports `node_count` as the requested total, `ready_nodes` as the number with registered relays, and each ready node's current connections. Node indices remain stable even when relay connections finish out of order. Nodes still waiting for a relay are not advertised.

There is no simulated-to-simulated connection graph. Nodes keep bootstrap connections and accept real peers. One node gossips the currently ready signed inventory; the others normally send only their own records. Startup signs each new record once and rebuilds the combined inventory lazily when requested. One 60-second scheduler maintains membership; signed records and pre-encoded gossip snapshots refresh every 15 minutes. Endpoint transport timers and network-change watchers remain owned by Iroh. Real peers' traffic still costs resources; one process does not imply zero networking overhead.

Identities are ephemeral and never read or replace `~/.mesh-llm/key` or other normal Mesh state. Ctrl-C or SIGTERM sends departure announcements and closes the endpoints.

## Local inspection and dummy inference

The shared HTTP listener defaults to `127.0.0.1:19438`. Use `--listen HOST:PORT` to change it.

```sh
curl -s http://127.0.0.1:19438/status
curl -s http://127.0.0.1:19438/v1/models
curl -s http://127.0.0.1:19438/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"Qwen/Qwen3-8B","messages":[{"role":"user","content":"hello"}]}'
```

`/nodes/0/v1/models` and `/nodes/0/v1/chat/completions` address one specific identity through the same listener. Incoming mesh HTTP tunnels use exactly that identity's advertised models and the same handler, without routing to another peer.

Supported surfaces are `/health`, `/healthz`, `/v1/models`, `/v1/chat/completions`, `/v1/completions`, and `/v1/embeddings`. Chat and text completions support SSE, including `[DONE]` and optional usage. Responses include `X-Mesh-Synthetic: true`; local status also identifies the simulator. This does not emulate reasoning, vision, tools, a tokenizer, real embeddings, or model quality. Token usage is approximate. Model names and hardware are fictitious advertisements, not loaded models.

For bounded resource use, output defaults to at most 32 words; `--max-output-tokens` can raise that cap up to 4096. Requests have bounded headers/body size and deadlines; streams share a process-wide concurrency limit. Float embeddings support up to 16 strings and 3072 dimensions. HTTP/1.1 with Content-Length is supported; chunked requests are rejected.

## Offline verification

```sh
just check
just run --isolated --nodes 50
```

`--isolated` binds only loopback UDP and disables relay/discovery services. Its `/status` includes per-node bootstrap tokens for a separate local interoperability client. This option does not configure an invite for the community run. The test suite uses real loopback QUIC to check 50 independently authenticated identities, signed gossip, hardware advertisements, assigned-node inference, and missing-model rejection.

To introduce new nodes into an already running isolated mesh, use `--isolated --join-file PATH --mesh-id ID --nodes 1000`. The file must hold an endpoint bootstrap address from that test mesh. Every advertised transport in that address must be a loopback IP; relay URLs and non-loopback addresses are rejected. This lets an observer finish joining a small test mesh before the larger simulator batch starts.

Build outputs stay in this directory's ignored `target/`. `just lock` deliberately refreshes this tool's own lockfile from the local Cargo cache. No runtime caches, identities, or settings are written into the main Mesh state.

## Native ARM64 Docker image

The image runs the same standalone binary as its only process. Its runtime contains the binary and CA bundle on Debian slim, runs as an unprivileged user, and needs no model files or volume. Build from the repository root:

```sh
just --justfile mesh/tools/node-swarm/justfile image
```

The Dockerfile-specific ignore file sends only this tool, its protocol dependency, and the root manifest as build context. The image recipe explicitly selects `linux/arm64`, avoiding amd64 emulation on Apple Silicon.

```sh
docker run -d --name mesh-node-swarm --platform linux/arm64 \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1:19438:19438 mesh-node-swarm:arm64
```

The local status and dummy API remain at `http://127.0.0.1:19438`. Use `docker logs mesh-node-swarm` to inspect startup and `docker stop mesh-node-swarm` for graceful departure. Do not run the native swarm simultaneously unless you intentionally want another 50 identities.

When several public meshes are discoverable, add `--mesh-id ID` to select the observer client's mesh explicitly, without configuring an invite token. Docker arguments replace the image's defaults, so retain the listener and count:

```sh
docker run -d --name mesh-node-swarm --platform linux/arm64 \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1:19438:19438 mesh-node-swarm:arm64 \
  --listen 0.0.0.0:19438 --nodes 50 --mesh-id ID
```

A regular local observer can use `mesh-llm client --auto --console 3131 --port 9337`; its web console is `http://127.0.0.1:3131`. If its release has older discovery defaults, pass the same current `--nostr-relay` URLs listed in this tool's `src/discovery.rs`. Check that the observer and swarm report the same mesh ID before comparing their node lists.


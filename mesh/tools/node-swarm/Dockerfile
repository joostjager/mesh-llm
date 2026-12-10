# syntax=docker/dockerfile:1.7
FROM rust:1.99.0-slim-trixie AS builder
ARG TARGETARCH
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources && \
    apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates cmake g++ just make pkg-config && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml ./Cargo.toml
COPY mesh/crates/mesh-llm-protocol/ mesh/crates/mesh-llm-protocol/
COPY mesh/tools/node-swarm/ mesh/tools/node-swarm/
RUN --mount=type=cache,id=node-swarm-registry-${TARGETARCH},target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=node-swarm-target-${TARGETARCH},target=/src/mesh/tools/node-swarm/target,sharing=locked \
    just --justfile mesh/tools/node-swarm/justfile build && \
    install -Dm755 mesh/tools/node-swarm/target/release/mesh-node-swarm /out/mesh-node-swarm

FROM debian:trixie-slim AS runtime
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /out/mesh-node-swarm /usr/local/bin/mesh-node-swarm
USER 65532:65532
EXPOSE 19438
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/mesh-node-swarm"]
CMD ["--listen", "0.0.0.0:19438", "--nodes", "50"]

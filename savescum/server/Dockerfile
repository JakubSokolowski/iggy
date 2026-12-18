# syntax=docker/dockerfile:1
ARG RUST_VERSION=1.100
FROM rust:${RUST_VERSION}-slim-trixie AS builder

WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    pkg-config \
    libssl-dev \
    libhwloc-dev \
    libudev-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY core/ core/
COPY examples/rust/ examples/rust/
COPY gateways/kafka/ gateways/kafka/

ENV CARGO_PROFILE_RELEASE_LTO=false
ENV CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
ENV CARGO_PROFILE_RELEASE_DEBUG=1

RUN --mount=type=cache,target=/usr/local/cargo/registry,id=iggy-cargo-registry \
    --mount=type=cache,target=/usr/local/cargo/git,id=iggy-cargo-git \
    --mount=type=cache,target=/build/target,id=iggy-cargo-target,sharing=locked \
    cargo build --release --locked --package server --bin iggy-server --no-default-features --features mimalloc && \
    cp /build/target/release/iggy-server /usr/local/bin/iggy-server

FROM debian:trixie-slim AS runtime
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libhwloc15 \
    libudev1 \
    liblzma5 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/bin/iggy-server /usr/local/bin/iggy-server

ENV IGGY_HTTP_ADDRESS=0.0.0.0:3000
ENV IGGY_QUIC_ADDRESS=0.0.0.0:8080
ENV IGGY_TCP_ADDRESS=0.0.0.0:8090
ENV IGGY_WEBSOCKET_ADDRESS=0.0.0.0:8092
ENV IGGY_NODE_ADVERTISED_ADDRESS=localhost
ENV RUST_BACKTRACE=1

ENTRYPOINT ["iggy-server"]

# syntax=docker/dockerfile:1

FROM rust:1.96-slim-bookworm AS build
ARG TARGETARCH
ARG TARGETVARIANT
WORKDIR /build

COPY Cargo.toml Cargo.lock build.rs ./
COPY .cargo/config.toml .cargo/config.toml
COPY proto/ proto/
COPY src/ src/

# Always rebuild the agent after a context change, even if source timestamps are older than the cache.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargowatch-agent-rust-1.96-${TARGETARCH}${TARGETVARIANT},target=/build/target,sharing=locked \
    cargo clean --release --package cargowatch-agent \
    && cargo build --locked --release \
    && install -D -s target/release/cargowatch-agent /out/cargowatch-agent

FROM debian:bookworm-slim AS debian
COPY --link --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --link --from=build /out/cargowatch-agent /usr/local/bin/cargowatch-agent
ENTRYPOINT ["/usr/local/bin/cargowatch-agent"]

FROM gcr.io/distroless/cc-debian12 AS distroless
COPY --link --from=build /out/cargowatch-agent /usr/local/bin/cargowatch-agent
ENTRYPOINT ["/usr/local/bin/cargowatch-agent"]

# syntax=docker/dockerfile:1.7
#
# The context is the folder that holds arbitro/, arbitro-kit/ and arbitro-raft/
# side by side. What it leaves out is in Dockerfile.dockerignore.
#
#   docker build -f arbitro/Dockerfile -t arbitro-server .
FROM rust:1.92-slim AS builder

# musl-gcc links the binary statically, and builds the C of the TLS library.
RUN apt-get update && \
    apt-get install -y --no-install-recommends musl-tools && \
    rm -rf /var/lib/apt/lists/*

# The one that is here, and not another copy because of rust-toolchain.toml.
ENV RUSTUP_TOOLCHAIN=$RUST_VERSION
RUN rustup target add "$(uname -m)-unknown-linux-musl"

WORKDIR /build
COPY arbitro/ ./arbitro/
COPY arbitro-kit/ ./arbitro-kit/
COPY arbitro-raft/ ./arbitro-raft/

WORKDIR /build/arbitro
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/arbitro/target \
    target="$(uname -m)-unknown-linux-musl" && \
    cargo build --locked --release --target "$target" -p arbitro-server --features tls && \
    cp "target/$target/release/arbitro-server" /tmp/arbitro-server && \
    mkdir /tmp/empty-data

FROM scratch
COPY --from=builder /tmp/arbitro-server /arbitro-server
# `scratch` has no mkdir. Whoever runs the broker has to own it.
COPY --from=builder --chown=65532:65532 /tmp/empty-data /data
ENV ARBITRO_DATA_DIR=/data
ENV ARBITRO_HEALTH_LISTEN=0.0.0.0:9090
EXPOSE 9898 9090
HEALTHCHECK --interval=10s --timeout=6s --start-period=30s CMD ["/arbitro-server", "--healthcheck"]
# M26: a number, because `scratch` has no /etc/passwd. It is the "nonroot" of
# distroless, and `runAsNonRoot` of Kubernetes asks for a number.
USER 65532:65532
STOPSIGNAL SIGTERM
ENTRYPOINT ["/arbitro-server"]

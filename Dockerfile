# syntax=docker/dockerfile:1.7
#
# The context is the folder that holds arbitro/, arbitro-kit/ and arbitro-raft/
# side by side. What it leaves out is in Dockerfile.dockerignore.
#
#   docker build -f arbitro/Dockerfile -t arbitro-server .
FROM rust:1.92-slim AS builder

# The one that is here, and not another copy because of rust-toolchain.toml.
ENV RUSTUP_TOOLCHAIN=$RUST_VERSION

WORKDIR /build
COPY arbitro/ ./arbitro/
COPY arbitro-kit/ ./arbitro-kit/
COPY arbitro-raft/ ./arbitro-raft/

# With glibc and the few files it needs. A static binary has the malloc of musl:
# four connections that publish get about half as much through.
WORKDIR /build/arbitro
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/arbitro/target \
    cargo build --locked --release -p arbitro-server --features tls && \
    mkdir -p /tmp/image /tmp/empty-data && \
    cp target/release/arbitro-server /tmp/image/ && \
    cp -L --parents $(ldd target/release/arbitro-server | grep -o '/[^ ]*') /tmp/image/

FROM scratch
COPY --from=builder /tmp/image/ /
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

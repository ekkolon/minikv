# minikv multi-stage Dockerfile
#
# Build stages:
#   1. chef     - installs cargo-chef for dependency layer caching
#   2. planner  - computes the dependency recipe
#   3. builder  - compiles dependencies (cached) and the binary
#   4. runtime  - minimal distroless image containing only the binary
#
# BLAKE3 and rusty-leveldb are pure Rust implementations.
# No external C libraries are required at runtime.
# The final image contains no shell and no package manager.

# -----------------------------------------------------------------------------
# Stage 1: chef
# Installs cargo-chef for reproducible dependency caching.
# -----------------------------------------------------------------------------
FROM rust:1.88-slim-bookworm AS chef

RUN cargo install cargo-chef --locked

WORKDIR /build

# -----------------------------------------------------------------------------
# Stage 2: planner
# Generates the dependency recipe from Cargo manifests.
# This layer changes only when dependency definitions change.
# -----------------------------------------------------------------------------
FROM chef AS planner

COPY Cargo.toml Cargo.lock ./
COPY minikv ./minikv
COPY minikv-core ./minikv-core

RUN cargo chef prepare --recipe-path recipe.json

# -----------------------------------------------------------------------------
# Stage 3: builder
# Compiles dependencies first (cached), then the application.
# -----------------------------------------------------------------------------
FROM chef AS builder

# Build-time dependencies only.
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY --from=planner /build/recipe.json recipe.json

RUN cargo chef cook --release --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY minikv ./minikv
COPY minikv-core ./minikv-core
COPY config ./config

# Enforce strict compilation rules.
ENV RUSTFLAGS="-D warnings -D unsafe_code"

# Build release binary and strip symbols.
RUN cargo build --release --locked \
    && strip target/release/minikv

# -----------------------------------------------------------------------------
# Stage 4: runtime
# Distroless base image containing only required runtime components.
# -----------------------------------------------------------------------------
FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

LABEL org.opencontainers.image.title="minikv"
LABEL org.opencontainers.image.description="Distributed key value store in Rust"
LABEL org.opencontainers.image.source="https://github.com/ekkolon/minikv"
LABEL org.opencontainers.image.licenses="MIT"

# Copy compiled binary.
COPY --from=builder /build/target/release/minikv /usr/local/bin/minikv

# Copy nginx reference configuration (for operators).
COPY --from=builder /build/config/nginx-volume.conf /etc/minikv/nginx-volume.conf

# Working directory for the metadata database.
# This path must be mounted as a volume in production.
WORKDIR /data

# Default server port. Can be overridden via CLI flag.
EXPOSE 3000

# Run as non-root user (UID 65532).
USER nonroot

# Entry point. Subcommand must be provided at runtime, for example:
#   docker run minikv server --port 3000 --db /data --volumes ...
#   docker run minikv rebuild ...
#   docker run minikv rebalance ...
ENTRYPOINT ["/usr/local/bin/minikv"]

# No default CMD. A subcommand must be specified explicitly.
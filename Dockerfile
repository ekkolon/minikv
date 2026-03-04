# =============================================================================
# minikv - Multi-Stage Dockerfile
#
# Stages:
#   1. chef      - installs cargo-chef for dependency caching
#   2. planner   - computes the dependency recipe
#   3. builder   - compiles dependencies (cached), then the binary
#   4. runtime   - minimal distroless image with only the binary
#
# BLAKE3 hashing requires no external C libs - fully pure Rust.
# rusty-leveldb is pure Rust - no libleveldb.so dependency.
# Final image has zero shell, zero package manager, zero attack surface.
# =============================================================================

# -----------------------------------------------------------------------------
# Stage 1: chef
# Installs cargo-chef for layer-cached dependency compilation.
# -----------------------------------------------------------------------------
FROM rust:1.88-slim-bookworm AS chef

# Install cargo-chef for reproducible dependency caching
RUN cargo install cargo-chef --locked

WORKDIR /build

# -----------------------------------------------------------------------------
# Stage 2: planner
# Computes the dependency recipe from Cargo.toml + Cargo.lock.
# This layer only re-runs when dependencies change.
# -----------------------------------------------------------------------------
FROM chef AS planner

COPY Cargo.toml Cargo.lock ./
COPY minikv ./minikv
COPY minikv-core ./minikv-core

RUN cargo chef prepare --recipe-path recipe.json

# -----------------------------------------------------------------------------
# Stage 3: builder
# Compiles dependencies first (cached layer), then the application.
# -----------------------------------------------------------------------------
FROM chef AS builder

# Build-time dependencies only - no runtime C libs needed.
# rusty-leveldb and blake3 are both pure Rust.
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY --from=planner /build/recipe.json recipe.json

# Compile dependencies - this layer is cached unless Cargo.toml/lock changes
RUN cargo chef cook --release --recipe-path recipe.json

# Copy full source and compile the application binary
COPY Cargo.toml Cargo.lock ./
COPY minikv ./minikv
COPY minikv-core ./minikv-core
COPY config ./config

# Build release binary
# RUSTFLAGS for correctness: deny unused, warn on unsafe
ENV RUSTFLAGS="-D warnings -D unsafe_code"

RUN cargo build --release --locked \
    && strip target/release/minikv

# -----------------------------------------------------------------------------
# Stage 4: Distroless image runtime
# -----------------------------------------------------------------------------
FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

# Metadata
LABEL org.opencontainers.image.title="minikv"
LABEL org.opencontainers.image.description="Tiny distributed key value store in pure Rust"
LABEL org.opencontainers.image.source="https://github.com/ekkolon/minikv"
LABEL org.opencontainers.image.licenses="MIT"

# Copy the stripped binary from builder
COPY --from=builder /build/target/release/minikv /usr/local/bin/minikv

# Copy nginx config (used by operators, not the binary itself)
COPY --from=builder /build/config/nginx-volume.conf /etc/minikv/nginx-volume.conf

# Data directory for LevelDB - must be mounted as a volume in production
# The nonroot user (uid=65532) must own this path
WORKDIR /data

# Expose the default server port
# Override with: minikv server --port <port>
EXPOSE 3000

# Run as nonroot (distroless nonroot image sets this by default)
# UID 65532 - no shell, no sudo, no privilege escalation possible
USER nonroot

# Default entrypoint - subcommand must be passed at runtime:
#   docker run minikv server --port 3000 --db /data --volumes ...
#   docker run minikv rebuild ...
#   docker run minikv rebalance ...
ENTRYPOINT ["/usr/local/bin/minikv"]

# No default CMD - operator must provide subcommand explicitly.
# This prevents accidental runs with wrong configuration.
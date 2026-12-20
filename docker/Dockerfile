FROM rust:1.100.1-slim-bookworm AS builder
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends cmake make \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock README.md ./
COPY crates ./crates
COPY nginx ./nginx
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --locked --release --bin minikv && strip -o /build/minikv target/release/minikv

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
LABEL org.opencontainers.image.title="minikv" \
      org.opencontainers.image.description="Replicated object store" \
      org.opencontainers.image.source="https://github.com/ekkolon/minikv" \
      org.opencontainers.image.licenses="GPL-2.0-only"
COPY --from=builder /build/minikv /usr/local/bin/minikv
COPY nginx/nginx-volume.conf /etc/minikv/nginx-volume.conf
WORKDIR /data
EXPOSE 3000
USER nonroot
ENTRYPOINT ["/usr/local/bin/minikv"]

# syntax=docker/dockerfile:1

# --- Builder stage ---
FROM rust:1-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --locked --release -p dcs-cli --bin dcs

# --- Runtime stage ---
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 dcs \
    && useradd --system --uid 10001 --gid dcs --home-dir /nonexistent --shell /usr/sbin/nologin dcs \
    && mkdir -p /data \
    && chown dcs:dcs /data

COPY --from=builder /app/target/release/dcs /usr/local/bin/dcs

WORKDIR /data
USER dcs:dcs

ENTRYPOINT ["/usr/local/bin/dcs"]
CMD ["--help"]

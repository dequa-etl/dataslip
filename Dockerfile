# syntax=docker/dockerfile:1

# --- Builder stage ---
FROM rust:1-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --locked --release -p dataslip-cli --bin dataslip

# --- Runtime stage ---
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 dataslip \
    && useradd --system --uid 10001 --gid dataslip --home-dir /nonexistent --shell /usr/sbin/nologin dataslip \
    && mkdir -p /data \
    && chown dataslip:dataslip /data

COPY --from=builder /app/target/release/dataslip /usr/local/bin/dataslip

WORKDIR /data
USER dataslip:dataslip

ENTRYPOINT ["/usr/local/bin/dataslip"]
CMD ["--help"]

# syntax=docker/dockerfile:1.7

FROM rust:1-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
# The cache mounts keep the compiled dependencies while the build server stays the same. Our own code
# always compiles again. Cargo compares file times only, and after a revert Docker reuses files that are
# older than the cached program. Without the touch the image would contain the reverted code.
# The lock keeps two builds side by side from swapping their programs.
RUN --mount=type=cache,id=umamoe-statistics-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=umamoe-statistics-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=umamoe-statistics-target,target=/app/target,sharing=locked \
    find src -type f -exec touch {} + \
    && cargo build --release --locked \
    && install -D -t /app/bin \
        target/release/umamoe-statistics-generator \
        target/release/umamoe-simdata-api \
        target/release/umamoe-community-stats

FROM debian:bookworm-slim AS runtime
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/bin/umamoe-statistics-generator /usr/local/bin/umamoe-statistics-generator
COPY --from=builder /app/bin/umamoe-simdata-api /usr/local/bin/umamoe-simdata-api
COPY --from=builder /app/bin/umamoe-community-stats /usr/local/bin/umamoe-community-stats
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]

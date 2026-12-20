# Self-contained image for main/tag publishing (BRO-195). The stack
# docker/go-carbon-rs.Dockerfile remains the pinned local-Compose build file.
FROM docker.io/library/rust:1.100.1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates
RUN cargo build --locked --release --bin go-carbon-rs

FROM docker.io/library/debian:bookworm-slim
LABEL org.opencontainers.image.source="https://github.com/zerosoul13/go-carbon-rs"
RUN apt-get -o APT::Sandbox::User=root update \
 && apt-get -o APT::Sandbox::User=root install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --no-create-home ingest
COPY --from=builder /src/target/release/go-carbon-rs /usr/local/bin/go-carbon-rs
USER ingest
EXPOSE 2003/tcp 2003/udp 2004/tcp 9100/tcp
ENTRYPOINT ["/usr/local/bin/go-carbon-rs"]
CMD ["-config", "/etc/go-carbon/go-carbon.conf"]

FROM rust:1.94.1-bookworm AS build
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY bin/roboperp-bot/ bin/roboperp-bot/
COPY bin/roboperp-controller/ bin/roboperp-controller/
COPY bin/roboperp-mcp/ bin/roboperp-mcp/
COPY xtask/ xtask/
RUN cargo build --locked --release -p roboperp-bot --bin roboperp-bot \
    -p roboperp-controller --bin roboperp-controller

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 10001 -g 10001 -m 0700 /var/lib/roboperp /var/lib/roboperp-locks
COPY --from=build /src/target/release/roboperp-bot /src/target/release/roboperp-controller /usr/local/bin/
WORKDIR /var/lib/roboperp
USER 10001:10001
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/roboperp-bot"]
CMD ["--mode", "replay"]

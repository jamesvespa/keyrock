# Build stage
FROM rust:1.97-slim AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cargo build --release --bin server

# Runtime stage: TLS roots are compiled in (webpki-roots), so no ca-certificates needed
FROM debian:bookworm-slim
COPY --from=builder /app/target/release/server /usr/local/bin/server
EXPOSE 50051
ENTRYPOINT ["server"]
CMD ["--symbol", "ethbtc", "--listen", "0.0.0.0:50051"]

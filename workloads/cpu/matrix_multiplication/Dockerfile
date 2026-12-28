FROM rust:1.83-slim AS builder
WORKDIR /app
COPY src/main.rs .
RUN rustc -O main.rs -o matrix_multiplication

FROM debian:bookworm-slim
RUN useradd -m -u 1000 nexus \
    && mkdir -p /nexus/input /nexus/output \
    && chown -R nexus:nexus /nexus
COPY --from=builder /app/matrix_multiplication /usr/local/bin/matrix_multiplication
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/matrix_multiplication"]

# Infra builds start here. The same Dockerfile is the build on a laptop, in CI, and on a Pi.
# linux/amd64 and linux/arm64 both use this file:
#   docker buildx build --platform linux/amd64,linux/arm64 -t hearthbeat:dev .
FROM rust:1.88-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY static ./static
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl adduser \
    && rm -rf /var/lib/apt/lists/* \
    && adduser --system --group --no-create-home --home /nonexistent hearth
COPY --from=build /src/target/release/hearthbeat /usr/local/bin/hearthbeat
COPY docker/entrypoint.sh /entrypoint.sh
RUN chmod 755 /entrypoint.sh
ENV HEARTH_BIND=0.0.0.0 \
    HEARTH_PORT=9471 \
    HEARTH_DATA=/data
EXPOSE 9471
VOLUME /data
HEALTHCHECK --interval=5s --timeout=3s --start-period=15s --retries=12 \
    CMD curl -fsS "http://127.0.0.1:${HEARTH_PORT}/api/v1/health" || exit 1
ENTRYPOINT ["/entrypoint.sh"]

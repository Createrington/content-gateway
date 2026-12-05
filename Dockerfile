# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
FROM rust:1.99.1-alpine@sha256:44819b27be4c97b0e4d7203bd2e02c4820f97700211b6a37fb4c246a2de59383 AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
ARG CONTENT_GATEWAY_COMMIT
ARG CONTENT_GATEWAY_BUILT_AT
# Every build on one daemon shares these caches: locked, or one build can copy another's binary.
RUN --mount=type=cache,id=content-gateway-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=content-gateway-target,target=/src/target,sharing=locked \
    cargo build --release --locked --bin content-gateway \
    && cp target/release/content-gateway /content-gateway

FROM scratch AS binary
COPY --from=build /content-gateway /content-gateway

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /content-gateway /usr/local/bin/content-gateway
ENV CONTENT_GATEWAY_HOST=0.0.0.0 \
    CONTENT_GATEWAY_PORT=5005
EXPOSE 5005
USER nonroot
ENTRYPOINT ["/usr/local/bin/content-gateway"]

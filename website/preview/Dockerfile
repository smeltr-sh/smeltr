# syntax=docker/dockerfile:1
# The demo's preview service, `smeltr-demo`, with the demo's lookup tables. Built from the repository root
# (`image_build_context` in wrangler.jsonc), so the root's .dockerignore decides what it sees.

# The root Dockerfile's builder and image roots, from the same script, so the service builds with the tools and
# flags the released binary builds with.
FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2 AS wolfi
ADD --checksum=sha256:f0031424cf46f7db780ce63a45f0fd6aa6f85f601e6bb3b7a91fe3d4d5b7d2cc \
    https://packages.wolfi.dev/os/wolfi-signing.rsa.pub /etc/apk/keys/wolfi-signing.rsa.pub
COPY tools/release/wolfi-root.sh /wolfi-root.sh
RUN sh /wolfi-root.sh builder /builder && sh /wolfi-root.sh image /rootfs

# The docs the service answers the demo's docs panel from.
FROM node:26.14.0-bookworm-slim@sha256:c54438ba7af5c051f986abcbd084d07111a0c442343f3c27941806a4dddcb57c AS docs
WORKDIR /src
COPY website/package.json website/package-lock.json website/
RUN npm --prefix website ci
COPY website/ website/
# The site's license page shows it.
COPY COMMERCIAL-LICENSE.md ./
# The build checks the GUI's links to the docs.
COPY gui-frontend/src/ gui-frontend/src/
RUN npm --prefix website run build

FROM scratch AS builder
COPY --from=wolfi /builder /
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --profile minimal --default-toolchain stable
ENV PATH="/root/.cargo/bin:${PATH}"
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src/ src/
COPY tools/citations/ tools/citations/
COPY tools/check-scope/ tools/check-scope/
COPY tools/frontends.json tools/
COPY gui-frontend/not-built/ gui-frontend/not-built/
COPY .git/ .git/
COPY --from=docs /src/website/leader-docs website/leader-docs
# Cargo's own git client fails on a 103 Early Hints answer from GitHub; the git CLI handles it.
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true
# The flags are the root Dockerfile's, for the reasons it gives.
RUN --mount=type=cache,target=/root/.cargo/registry \
    --mount=type=cache,target=/root/.cargo/git \
    --mount=type=cache,id=wolfi-target,target=/src/target \
    CFLAGS=-std=gnu17 WARN_CFLAGS=-Wall cargo build --locked --profile optimized --bin smeltr-demo \
    && strip target/optimized/smeltr-demo \
    && cp target/optimized/smeltr-demo /smeltr-demo

FROM scratch
COPY --from=wolfi /rootfs /
COPY --from=builder /smeltr-demo /usr/local/bin/smeltr-demo
# The tables the recorded fleet's pipelines look up; the service reads them from `$SMELTR_DEMO_BUNDLE/lookups`.
COPY gui-frontend/src/demo/lookups/ /demo/lookups/
USER 1000
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/smeltr-demo"]

# syntax=docker/dockerfile:1.7
FROM --platform=$TARGETPLATFORM docker.io/clux/muslrust@sha256:e05165ef545e95372db6a7681574010667c8832c535db5501d8f865e216f1133 AS tools
SHELL ["/bin/sh", "-c"]
ARG CARGO_BUILD_JOBS=2
ENV CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS} RUSTUP_TOOLCHAIN=stable \
    SOURCE_DATE_EPOCH=0 TZ=UTC LC_ALL=C.UTF-8 \
    RUSTFLAGS="--remap-path-prefix=/build/connector=prokrust -C debuginfo=1 -C force-frame-pointers=yes -C force-unwind-tables=yes -C link-arg=-Wl,--build-id=sha1"
RUN test "$(rustc --version)" = 'rustc 1.97.1 (8bab26f4f 2026-07-14)' && \
    apt-get update && apt-get install --yes --no-install-recommends cmake perl && rm -rf /var/lib/apt/lists/*
WORKDIR /build/connector

# Normalize only the disposable package. Cache the locked dependency graph across tags.
FROM tools AS recipe
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
RUN sed -i '/^\[package\]$/,/^\[/ { s/^name = .*/name = "prokrust-deps"/; s/^version = .*/version = "0.0.0"/; /^repository = /d; }' Cargo.toml && \
    sed -i '/^name = "prokrust-connector-paimon"$/ { s/.*/name = "prokrust-deps"/; n; s/.*/version = "0.0.0"/; }' Cargo.lock

FROM tools AS dependencies
COPY --from=recipe /build/connector/ ./
RUN mkdir src && touch src/lib.rs && \
    cargo build --locked --release --lib && cargo clean --release --locked -p prokrust-deps

FROM dependencies AS build
COPY build-tools /opt/prokrust-build
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src src
COPY descriptor descriptor
ARG PROKRUST_SOURCE_DATE_EPOCH=0
ARG PROKRUST_BUILD_VERSION=1.0.0-dev
ENV SOURCE_DATE_EPOCH=${PROKRUST_SOURCE_DATE_EPOCH} PROKRUST_BUILD_VERSION=${PROKRUST_BUILD_VERSION}
RUN test -n "$PROKRUST_BUILD_VERSION" && \
    cargo build --locked --release --bin prokrust-connector-paimon && \
    sh /opt/prokrust-build/finalize-binary.sh \
        "target/$CARGO_BUILD_TARGET/release/prokrust-connector-paimon" /prokrust-connector-paimon static && \
    set -- "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/openssl-src-*/openssl/LICENSE.txt && \
    test "$#" -eq 1 && cp "$1" /openssl-LICENSE.txt

FROM scratch AS debug-symbols
COPY --from=build /build-symbols/ /

FROM scratch AS runtime
COPY LICENSE NOTICE /usr/share/licenses/connector-paimon/
LABEL org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /prokrust-connector-paimon /usr/local/bin/connector
COPY --from=build /openssl-LICENSE.txt /usr/share/licenses/openssl/LICENSE.txt
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/connector"]
CMD ["runtime"]

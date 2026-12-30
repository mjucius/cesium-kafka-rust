# syntax=docker/dockerfile:1
# Build:  docker build -t cesium-kafka-rust .
# Run:    docker run --rm -p 8081:8081 -v "$PWD/config/cesium-example.yaml:/etc/cesium/cesium.yaml:ro" cesium-kafka-rust
#
# Base images are pinned by digest. Dependabot proposes updates.

FROM rust:1-slim-trixie@sha256:80ef3a39857119e38e07dec5b547e64e0834a0454a94786fd3b4addf82d18f97 AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make pkg-config libssl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
# Builds the dependencies, librdkafka above all, in a layer of their own.
RUN mkdir src benches && echo 'fn main() {}' | tee src/main.rs > benches/compare.rs && touch src/lib.rs \
    && cargo build --release --locked --bin cesium-kafka && rm -r src benches/compare.rs
COPY src src
# Cargo wants every target that the manifest names to exist.
RUN touch benches/compare.rs src/main.rs src/lib.rs && cargo build --release --locked --bin cesium-kafka

# glibc, OpenSSL and CA certificates, without a shell or a package manager. Runs as uid 65532.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
COPY --from=build /src/target/release/cesium-kafka /usr/local/bin/cesium-kafka
COPY LICENSE /usr/share/doc/cesium-kafka/LICENSE
ENV CESIUM_CONFIG=/etc/cesium/cesium.yaml
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/cesium-kafka"]

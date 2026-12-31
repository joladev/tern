FROM rust:1.100.0-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make perl
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p server
RUN mkdir /data

FROM build AS build-mock
RUN cargo build --release --locked -p mock

FROM gcr.io/distroless/cc-debian13@sha256:d3060f1f46d2e4b2e11b5dfc1244df4402ec9f3e3cc2ecca5eae6bd1ee76890a AS mock
COPY --from=build-mock /src/target/release/mock /usr/local/bin/mock
COPY fixtures /fixtures

FROM gcr.io/distroless/cc-debian13@sha256:d3060f1f46d2e4b2e11b5dfc1244df4402ec9f3e3cc2ecca5eae6bd1ee76890a
COPY --from=build /src/target/release/server /usr/local/bin/tern
COPY --from=build --chown=65532:65532 /data /data
USER nonroot
CMD ["tern", "serve"]

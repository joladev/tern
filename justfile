default:
    @just --list

check *args:
    cargo check --workspace {{args}}

snapshot:
    cargo run -p server -- snapshot

test *args:
    cargo nextest run --workspace --exclude integration {{args}}

integration:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose down --volumes --remove-orphans' EXIT
    docker compose up --detach --build
    cargo nextest run -p integration --test-threads 1

lint:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets -- --deny warnings

fmt:
    cargo fmt --all

dev:
    RUST_LOG=info TERN_DATA_DIR=data cargo run -p server --release -- serve

replica:
    RUST_LOG=info TERN_DATA_DIR=replica-data TERN_BIND=127.0.0.1:3001 TERN_METRICS_BIND=127.0.0.1:9001 TERN_PRIMARY_URL=ws://127.0.0.1:3000 cargo run -p server --release -- serve

rebuild:
    TERN_DATA_DIR=data cargo run -p server --release -- rebuild

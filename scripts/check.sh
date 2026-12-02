#!/usr/bin/env bash
# All quality and security gates of opngw-database. There is deliberately no CI: run this before every push.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="/opt/homebrew/opt/rustup/bin:$HOME/.cargo/bin:$PATH"
export CARGO_INCREMENTAL=0

step() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }

step "Rust: formatting"
cargo fmt --all --check

step "Rust: Clippy"
cargo clippy --workspace --all-targets --locked -- -D warnings

step "Rust: tests"
cargo test --workspace --locked

step "Rust: cargo deny"
cargo deny --locked check

step "Rust: cargo audit"
cargo audit --deny warnings

step "Secret scan"
gitleaks dir --no-banner --redact --config .gitleaks.toml .

printf '\n\033[1;32mAll gates green.\033[0m\n'

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "==> [1/6] Checking the library with NO features (feature gating of remote/testing/chaos_test)..."
# Dev-dependencies enable `chaos_test` + `testing` only for tests/examples, so a plain
# `--lib` check proves the default build compiles without them.
cargo check --lib --no-default-features

echo "==> [2/6] Clippy with --all-targets --all-features (-D warnings)..."
cargo clippy --all-targets --all-features -- -D warnings

echo "==> [3/6] Running tests with default features (no remote)..."
cargo test "$@"

echo "==> [4/6] Running all targets with --all-features (lib, bins, tests, examples, benches)..."
cargo test --all-features --all-targets "$@"

echo "==> [5/6] Running doc-tests with --all-features..."
cargo test --all-features --doc "$@"

echo "==> [6/6] Building docs with --all-features (warnings are errors)..."
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps

echo "==> All tests and checks passed!"

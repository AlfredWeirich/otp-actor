#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "==> [1/3] Running tests with default features (no remote)..."
cargo test "$@"

echo "==> [2/3] Running all targets with --all-features (lib, bins, tests, examples, benches)..."
cargo test --all-features --all-targets "$@"

echo "==> [3/3] Running doc-tests with --all-features..."
cargo test --all-features --doc "$@"

echo "==> All tests and checks passed!"

#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "==> [1/3] Running tests with default features (no remote)..."
cargo test "$@"

echo "==> [2/3] Running all tests with --all-features (including remote & doctests)..."
cargo test --all-features "$@"

echo "==> [3/3] Checking all examples with --all-features..."
cargo check --all-features --examples

echo "==> All tests and checks passed!"

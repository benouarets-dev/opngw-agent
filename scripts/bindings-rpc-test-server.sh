#!/usr/bin/env bash
# Serves the bindings RPC (opngw ADR-0083) on a loopback port for the SDKs' contract tests
# (opngw-sdk: scripts/contract-tests.sh), against a real storage node and database node in a
# temporary directory. Test-only: the server is a test of the agent's test binary
# (bindings_rpc::e2e::serve_bindings_rpc_for_sdk_contract_tests, #[cfg(test)]); the agent binary
# has no such mode.
#
#   scripts/bindings-rpc-test-server.sh [127.0.0.1:7787]
#
# OPNGW_TEST_BINDINGS_RPC_SECONDS (default 1800) bounds how long it serves; Ctrl-C stops it.
# OPNGW_TEST_VECTORIZE_STORE_URL, a PostgreSQL database with pgvector of its own
# (postgres://user:password@host:port/database), adds the vector index `vectors` (opngw ADR-0126);
# the server drops the schema opngw_vectorize there when it starts.
# CARGO_TARGET_DIR is honoured (build elsewhere than target/ if you like).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="/opt/homebrew/opt/rustup/bin:$HOME/.cargo/bin:$PATH"

export OPNGW_TEST_BINDINGS_RPC_ADDR="${1:-127.0.0.1:7787}"
exec cargo test --locked -p opngw-agent --bin opngw-agent \
  bindings_rpc::e2e::serve_bindings_rpc_for_sdk_contract_tests -- --exact --nocapture

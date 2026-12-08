#!/usr/bin/env bash
# All quality and security gates of opngw-agent. There is deliberately no CI: run this before every push.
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

step "containerd: privileged e2e"
# The containerd engine against a real containerd in a privileged container (opngw ADR-0169
# addendum, requirements 6 and 7). The fast gate (OPNGW_GATE_FAST=1: opngw-gate, opngw-merge)
# runs it only when the change against origin/main touches a path in scripts/e2e-containerd.paths;
# the full gate (the nightly one) always does.
e2e=1
if [ "${OPNGW_GATE_FAST:-0}" = 1 ] && base="$(git merge-base HEAD origin/main 2>/dev/null)"; then
  changed="$( { git diff --name-only "$base" HEAD; git diff --name-only HEAD; git ls-files --others --exclude-standard; } 2>/dev/null | sort -u)"
  e2e=0
  while IFS= read -r prefix; do
    while IFS= read -r file; do
      [ -n "$file" ] && [[ "$file" == "$prefix"* ]] && e2e=1
    done <<<"$changed"
  done < <(grep -vE '^\s*(#|$)' scripts/e2e-containerd.paths)
fi
if [ "$e2e" = 1 ]; then
  bash scripts/e2e-containerd.sh
else
  echo "skipped: fast gate, no path of scripts/e2e-containerd.paths changed (runs nightly)"
fi

step "Rust: cargo deny"
cargo deny --locked check

step "Rust: cargo audit"
cargo audit --deny warnings

step "Secret scan"
gitleaks dir --no-banner --redact --config .gitleaks.toml .

printf '\n\033[1;32mAll gates green.\033[0m\n'

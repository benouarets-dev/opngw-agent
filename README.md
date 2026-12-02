# opngw-agent

Node agent of opngw: runs hosted applications on a host's Docker Engine (runner), and serves the object storage and SQLite database nodes; joins an installation with a setup key.

Part of [opngw](https://github.com/benouarets-dev/opngw), the open API gateway and hosting
platform. Design decisions are recorded as ADRs in the main repository (`docs/adr/`).

## Development

```sh
scripts/check.sh   # formatting, Clippy, tests, cargo deny, cargo audit, secret scan
```

Requires the Rust toolchain from `rust-toolchain.toml`, `cargo-deny`, `cargo-audit` and
`gitleaks`.

## License

[AGPL-3.0-only](LICENSE)

## Image

```sh
docker build -t opngw/agent .
```

The installer of opngw builds it from a tagged release of this repository; `opngw-agent run`,
`opngw-agent storage` and `opngw-agent database` are the roles (guide `docs/guides/runners.md` in
opngw).

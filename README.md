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

### workerd for isolates

```sh
docker build --target workerd -t opngw/workerd .
```

Runners host isolate components (opngw ADR-0086) in containers of this image: one workerd
process per tenant (`--isolate-sharing tenant`, the default) or one for all (`host`). The runner
takes isolates only with `--workerd-image` (pinned by digest); `--bindings-volume` names the Docker
volume at `--bindings-dir`, whose `sockets/<tenant>/` the hosts mount read-only for bindings.
workerd is Apache-2.0 (`NOTICE.workerd`); the Dockerfile pins its release by version and SHA-256.
Every isolate starts with a generated entry module (`opngw-entry.js`, a reserved bundle file name)
that passes the runner's cron fires and workflow calls (`POST /.opngw/v1/scheduled` and
`/.opngw/v1/workflow` with `OPNGW_INVOCATION_TOKEN`, opngw ADR-0087) to the main module's
`scheduled` and `workflow`, and every other request to its `fetch`.
An isolate of a sleeping environment (scale to zero) stays in the assignment marked `asleep` and
stays loaded in its warm host, so waking it needs no new process; a host whose isolates have all
slept for `--isolate-host-idle` (default `30m`, `0` = at once) is removed (opngw ADR-0086 addendum).

Tests with real workerd and Docker (skipped without the variables):

```sh
OPNGW_TEST_WORKERD=/path/to/workerd cargo test workerd_serves_the_generated_config
OPNGW_TEST_WORKERD=/path/to/workerd cargo test workerd_passes_invocations_through_the_entry_module
OPNGW_TEST_DOCKER_SOCKET=… OPNGW_TEST_WORKERD_IMAGE=… OPNGW_TEST_BUNDLE_IMAGE=… \
  OPNGW_TEST_PUBLISH=<docker host address> cargo test hosts_run_generations_on_docker
```

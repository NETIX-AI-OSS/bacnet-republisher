# AGENTS.md

Guidance for coding agents and people working in this repository.

## What this is
A native desktop app (iced GUI) that discovers BACnet/IP devices, polls point values and
republishes each one as a scalar JSON payload on MQTT, with TLS by default. It is a single crate.
The worst failures are a frozen poll loop, a silent change to the MQTT topic or payload that
subscribers ingest, and losing a saved config or writing MQTT secrets into it.

## Before you change anything
Read `REVIEWER.md`: it holds the rules a reviewer applies here. Treat every `INV-n` as a
constraint.
Read the "MQTT contract" section of `README.md` before touching `src/topic.rs` or a payload.

## Commands
- `cargo fmt --all -- --check`: formatting, as CI runs it.
- `cargo clippy --locked --all-targets -- -D warnings`: lint.
- `cargo test --locked`: all tests; the loopback tests bind localhost UDP.
- `cargo test --locked --lib config::`: config load, migration and secret handling.
- `cargo test --locked --test bacnet_loopback`: discovery, scan and poll against an in-process
  device.

## Delivery workflow

- Read `REVIEWER.md` before changing anything: it holds the rules a reviewer applies here.
- Every pull request body has three sections: Summary (what changed and why), Evidence (output
  from running something, not reasoning) and Merge danger (can it be undone by reverting, and
  who is affected if it is wrong).
- This repository is public. Put no customer name, host name, internal repository name or
  internal reasoning in code, commits, issues or pull requests.
- Automated agents never merge, enable auto-merge, push to the default branch or create
  release tags.

## Traps
- `swash` is held at 0.2.7 in `Cargo.lock` (see the comment in `Cargo.toml`). A blanket
  `cargo update` moves it and garbles all GUI text.
- `tests/discovery_smoke.rs`, `tests/poll_simulator_smoke.rs` and `tests/scan_simulator_smoke.rs`
  are `#[ignore]` and need a live simulator. CI does not run them.
- The app reads and writes `config.toml` in the per-user OS config directory, not in the repo.
  `config.example.toml` says `version = 2` on purpose; it is migrated on load.
- `vendor/bacnet-transport/` is a patched third-party crate. `[patch.crates-io]` is silently
  ignored when its version stops matching the requirement in `Cargo.toml`.
- Linux builds need the X11, Wayland and GL development packages listed in
  `.github/workflows/ci.yml`. CI does not run on pull requests from forks.

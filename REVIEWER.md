# Review guide: bacnet-republisher

## What this is
Public (Apache-2.0) native Rust desktop app with an iced GUI. It discovers BACnet/IP devices, polls point values and republishes each one as a scalar JSON payload on MQTT (TLS by default). A single crate: it does not use netix-protocol-core; it builds on the published `bacnet-*` 0.9 crates, with one patched copy vendored.
There is no tenant or user model. The user's settings live in `config.toml` in the OS config directory (`config_path`). The worst failures are a frozen or crashed poll loop, a silent change to the MQTT topic or payload that subscribers ingest, and losing a saved config or leaking MQTT secrets into it.

## Map
- `src/app.rs` iced `BacnetRepublisher` (state, `SettingsDraft`, pages), `src/ui.rs` widgets; `src/main.rs` entry, `src/bin/write_config.rs` dev helper
- `src/worker.rs` background threads: `spawn_discovery`, `spawn_scan_all_objects`, `spawn_object_scan`, `spawn_poll_and_publish`, `spawn_republisher`, `run_async`
- `src/bacnet.rs` client build, discovery, object scan, `poll_points_once_with_client` (RPM with per-point fallback); `src/value.rs` application-tag decode
- `src/mqtt.rs` `RumqttPublisher`, `publish_health`, TLS setup; `src/topic.rs` topic building and sanitising
- `src/config.rs` `AppConfig` (TOML), `migrate`, `validate`, `sanitized_for_save`; `src/model.rs` `PointConfig`, `PointIdentity`, outcomes
- `src/import.rs` `merge_imported_points`; `src/seed.rs` default points for the BACnet simulator; `src/network.rs` interface choice
- `tests/bacnet_loopback.rs` localhost loopback tests; `tests/*_smoke.rs` are `#[ignore]` and need a live simulator
- Never review line by line: `Cargo.lock`, `vendor/bacnet-transport/` except its diff against the noted fix, `assets/`

## Invariants
- INV-1 Bytes from a device must not panic: no `.unwrap()`, `.expect(`, `panic!` or unchecked `x[i]` / `x[a..b]` on them. Check length first as `application_payload` (`src/value.rs`) and `format_bip_mac` (`src/bacnet.rs`) do, and return a `DecodeError`. Why: one malformed reply kills the worker thread mid-cycle. Check: added non-test lines in `src/value.rs`, `src/bacnet.rs`; each index needs a `len()` guard or `.get(` above it.
- INV-2 Saved configs keep loading. A new field in `AppConfig`, `BacnetConfig`, `BbmdConfig`, `MqttConfig`, `UiPreferences` or `PointConfig` needs `#[serde(default)]` or `#[serde(default = "...")]`; a renamed field keeps the old name as `alias`. Changing what a stored value means bumps `CURRENT_CONFIG_VERSION` and adds a version-gated branch to `AppConfig::migrate` (see the `version < 3` port reset). Why: `load_or_default` falls back to defaults on a parse error, and the next Save overwrites the user's file, points included. Check: added `pub` fields in `src/config.rs`, `src/model.rs`; a test like `migrates_version_one_port_without_overwriting_custom_or_v3_ports`.
- INV-3 MQTT secrets are written to disk only when `remember_secrets` is true. A new secret field must be cleared in `AppConfig::sanitized_for_save` with a test beside `sanitized_for_save_respects_remember_secrets`, and no secret goes into a log line, status text or `WorkerEvent`. Why: `config.toml` is a plain file. Check: `rg -n "password|passphrase|secret" <changed file>`.
- INV-4 The MQTT output is a contract with subscribers. Topic is `telemetry_topic` (prefix through `normalize_prefix`, then `tag_path` or `default_tag_path`, each segment through `sanitize_segment`); payload is the bare JSON scalar from `TelemetryValue::as_json_value` (non-finite numbers become `null`); health keys are those in `publish_health`, always retained. Do not change these silently. Why: subscribers key data by topic, and the README documents the format. Check: any `-` line in `src/topic.rs`, `as_json_value`, `publish_health`; the PR description must say so and update the README section.
- INV-5 Publishing never awaits broker capacity. `RumqttPublisher` hands messages over with `try_publish` in `enqueue`, and the rumqttc event loop runs in its own spawned task. Why: driving the event loop from the publisher deadlocked the poll loop and wedged the UI in Stopping during a broker outage (PR #4). Check: no `.publish(` `.await` on `AsyncClient` and no `eventloop.poll()` outside the spawned task in `src/mqtt.rs`.
- INV-6 Stop stays responsive. Loops over devices or points check the stop flag or `is_cancelled` between reads, and BACnet client shutdown stays bounded by `CLIENT_STOP_TIMEOUT`. Why: each read can wait a full APDU timeout, so a dead device held Stop for minutes (PR #4). Check: new loops in `src/bacnet.rs`, `src/worker.rs` touch `stop` or `cancel`.
- INV-7 Every background worker runs its future through `run_async` and sends a final `WorkerEvent` (`Finished` or a `RepublisherLifecycle` state) on every exit path, including early `return`s. Why: the UI holds its own sender clone, so it cannot see a thread die and shows a stale state forever. Check: each early `return` in a `spawn_*` body sends `Failed` or `Finished` first.
- INV-8 One bad point or device never fails the cycle. Per-point errors go to `PollOutcome::failures`; an RPM failure falls back to `read_device_group_individual`; `?` is only for client setup. Unresolved devices are reported as stale failures, not skipped silently. Why: health would report ok while points are dead. Check: `?` inside the per-device closure in `poll_points_once_with_client`.
- INV-9 `PointIdentity::from_point` uses only `device_instance`, `object_type`, `object_instance`, `property` (normalised), never `tag_path` or `device_label`. Why: it keys point status and `merge_imported_points`; adding a label would duplicate points on every import. Check: edits to `impl PointIdentity` in `src/model.rs`.
- INV-10 The vendored `vendor/bacnet-transport/` keeps its `broadcast_port` fix (broadcasts go to 47808 when bound to port 0), and its version matches the `bacnet-transport` requirement in `Cargo.toml`. `default_bacnet_port` stays 0. Why: `[patch.crates-io]` is silently ignored if versions diverge, and Who-Is discovery from an ephemeral port breaks again. Check: a bump of any `bacnet-*` crate in `Cargo.toml` without a matching `vendor/bacnet-transport/Cargo.toml` change; a vendor change needs a `NOTICE` line.
- INV-11 `swash` stays at 0.2.7 in `Cargo.lock`. Why: 0.2.8 garbles all GUI text; see the comment in `Cargo.toml`. Check: `rg -n -A1 'name = "swash"' Cargo.lock` in any lockfile diff, Dependabot PRs included.

## Quality checks
- Q-1 No blocking work on the iced update path: network, BACnet and file I/O beyond config save go through a `spawn_*` worker. No `std::thread::sleep` or `block_on` inside an `async fn`.
- Q-2 A new numeric setting is bounded in `AppConfig::validate`, parsed in `SettingsDraft` with a checked conversion (`usize::try_from`, `u16::try_from`, never `as`), and listed in `config.example.toml`.
- Q-3 A new decode arm in `decode_scalar_value` has tests in `src/value.rs` for one valid and one truncated input. Changed read or scan behaviour gets a case in `tests/bacnet_loopback.rs`, which runs in CI; the `*_smoke.rs` tests do not.
- Q-4 Network readiness is checked by state, not sleeps: devices come from the I-Am cache via `refresh_device_table`, with retry on `DEVICE_RERESOLVE_INTERVAL`.
- Q-5 Comments are single-line `//` or `///` (PR #5 collapsed all multi-line comments).
- Q-6 `src/seed.rs` points match the BACnet simulator's `config.yaml` device ids and objects; the `seed` tests check the shape.

## Cross-repo contracts
- MQTT topic and payload (INV-4) feed NETIX scalar MQTT ingestion; a change needs a note in the PR description.
- `src/seed.rs` and `src/bin/write_config.rs` mirror the bacnet-simulator repo's default `config.yaml` and its `id_policy` formula; a change there needs a matching change here.
- `vendor/bacnet-transport/` is a patched copy of the upstream rusty-bacnet crate (MIT, credited in `NOTICE`). Prefer an upstream fix.

## Verify
Linux needs the X11/Wayland/GL dev packages listed in `.github/workflows/ci.yml`; macOS and Windows build as is. CI runs exactly these three on Linux, and the tests on Windows:
- `cargo fmt --all -- --check`
- `cargo clippy --locked --all-targets -- -D warnings`
- `cargo test --locked` (loopback tests bind localhost UDP; smoke tests stay ignored)
Focused runs:
- `cargo test --locked --lib value::` application-tag decode
- `cargo test --locked --lib config::` load, migrate, secrets
- `cargo test --locked --lib topic::` and `--lib mqtt::` topic and payload shape
- `cargo test --locked --lib worker::` backoff and refresh state
- `cargo test --locked --test bacnet_loopback`

## Do not flag
- `Cargo.lock` churn that accompanies a dependency change; formatting (CI checks it).
- `.unwrap()`, `.expect(` and indexing in `#[cfg(test)]` modules and `tests/`.
- `.ok()` on `sender.send(...)` in `src/worker.rs`: the UI may have gone away.
- `let _ = publish_health(...)` in `emit_poll_outcome`: health is best effort.
- `discover_all_interfaces` default differing between `BacnetConfig::default` (false) and the serde default (true): old files without the key keep their behaviour.
- `config.example.toml` saying `version = 2`: `migrate` upgrades it on load.
- The `windows_subsystem` attribute in `src/main.rs` and `+crt-static` in `.cargo/config.toml`: deliberate for the portable Windows build.
- Vendored code style in `vendor/bacnet-transport/`.

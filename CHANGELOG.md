# Changelog

Notable changes, newest first. This project follows [semantic versioning](https://semver.org/).

## 0.2.2 — 2026-12-12

- The prober removes obsolete Prometheus series when a configuration reload
  removes a target or changes its name, group or probe type.

## 0.2.1 — 2026-12-07

- Target history charts label the vertical axis “Latency (ms)”.

## 0.2.0 — 2026-12-05

- The prober and viewer images ship a single executable and run as UID/GID 65532.
  Compose and Helm default to read-only root filesystems, dropped capabilities and
  blocked privilege escalation. Operators can attach the separate `debug` image
  for on-demand DNS and HTTP diagnostics.
- Releases publish all three images for Linux amd64 and arm64. Helm accepts
  `viewer.image.digest` and `prober.image.digest` to pin the verified images.
- Upgrade the viewer before the probers for maintenance-aware target notifications.
- Optional SQLite-backed viewer alerts deliver outages, reminders and recoveries to multiple Telegram chats, with configurable silence periods, per-channel retries and maintenance-aware delivery.

- Helm can deploy one half of pulse: `prober.enabled: false` for a viewer fed by remote
  probers, or `viewer.enabled: false` with `prober.viewerUrl` for a prober that pushes to a
  viewer elsewhere. Both default to `true`, so existing releases render unchanged.
- Sample values in `deploy/helm/examples/`: HTTP + TCP probes, viewer-only and prober-only.

## 0.1.2 — 2026-11-27

- Idle probers send authenticated heartbeats so slow probe schedules keep accurate prober health without adding history samples.
- Upgrade the viewer before the probers. Earlier viewers reject heartbeats with empty result sets.
- Reloading probe configuration publishes the accepted inventory and its hash together. Changes to startup-only settings require a restart and reject the entire reload.
- Dashboard polling coalesces overlapping refreshes so slow status responses can render.
- The viewer rejects a configured read password or password hash when the username is missing.

## 0.1.1 — 2026-11-25

- Target status, charts and history now distinguish probers monitoring the same target
  name. `/api/v1/history` accepts `prober`; omitting it for an ambiguous name returns 400.
- A full target declaration retires removed targets without erasing their history. Replaying
  an older declaration does not reactivate retired targets. Both stores report active targets
  per prober and account for late observations when reporting when the current state began.
  Upgrade the viewer before probers that send the new `inventory_revision` field.
- HTTP time-to-first-byte measurements now work on reused connections.
- A configured ingest token file is authoritative. Helm limits the prober to its own
  token and references externally managed Secrets instead of creating them. See the
  [runbook](docs/runbook.md) when upgrading an existing installation.
- Helm credential revision counters limit restarts to credential consumers. Remote-only
  installations no longer report a missing local prober.

## 0.1.0 — 2026-11-24

First release. A push-based uptime monitor: probers dial out, the viewer owns history and
serves the UI, so a monitored network never has to accept an inbound connection.

### Components

- **prober** — HTTP(S) and TCP probes with assertions (`status`, `body_regex`, `json_path`,
  header regex, `tls_expiry_min`), error classification (`DNS_FAIL`, `CONNECT_REFUSED`,
  `TLS_EXPIRED`, `ASSERT_FAIL`, …), state damping (`confirm_up` / `confirm_down`),
  maintenance windows, a bounded push queue that drops the oldest entry and reports it,
  and SIGHUP reload that keeps probe state. Exposes `/metrics` and `/healthz`.
- **viewer** — ingest, status and history API plus an embedded UI. Pluggable history
  store (`memory` or `sqlite`), retention of raw results and of 1m/1h rollups, staleness
  handled in one place so both stores behave identically, per-prober ingest tokens that
  can be revoked from a file without a restart, and HTTP Basic auth for reads.

### UI

Single page served from the binary (`internal/ui`, no npm, no CDN): summary counters
including stale, maintenance and missing; a prober strip; target cards with 1h/24h/7d
uptime bars, p50/p95 and last error; click a card for a 6h latency chart where failures
appear as gaps rather than as zero. 28 KB gzipped.

### Deployment

- Distroless, non-root images (~19 MB) built for `linux/amd64` and `linux/arm64`, one
  Dockerfile selected with `ROLE=prober|viewer`.
- `compose.yaml` builds from source; `deploy/compose.release.yaml` runs the published
  images with no build and no registry login.
- Helm chart with NetworkPolicies that give the prober **no inbound rule at all**, and
  guards that refuse to render a configuration that would silently lose history.
- `docs/runbook.md` for operations and triage.

### Deliberate omissions

- **No alerting.** This release is a UI and an API; a notifier is the next milestone.
- **Push only.** The viewer never contacts a prober, so a prober in a hostile network
  needs no exposed port.
- **One writer, under ~100 targets.** Scaling history out means moving the store behind
  the viewer, not running more SQLite writers.
- **OIDC and a Prometheus-compatible history backend** are not included: both need a real
  IdP / Prometheus to test against honestly.

### Known limitations

- History is a single SQLite file; two viewers on one volume corrupt it. The chart and the
  runbook both say so.
- An ephemeral prober that dies mid-queue loses the results it had buffered.
- The UI is dark-only and does not gzip its own responses.

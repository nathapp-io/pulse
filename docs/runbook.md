# Runbook

Operational procedures for a pulse deployment. Commands assume the Helm release is
named `pulse` in namespace `monitoring`; adjust for your install.

## 1. What runs where

| Component | Listens | Reachable from | Holds |
|---|---|---|---|
| `pulse-viewer` | `:8080` (UI, API, `/healthz`, `/metrics`) | probers + your ingress only | **all history** |
| `pulse-prober` | `:8081` (`/metrics`, `/healthz`) | nothing — no Service, no inbound rule | current state + push queue |

The prober only dials out. If you ever see a Service or an inbound NetworkPolicy rule
for it, something is wrong: nothing needs to reach a prober.

## 2. Deploy

For a new installation, create the dedicated `pulse` namespace and install there:

```sh
kubectl apply -f deploy/kubernetes/pulse-namespace.yaml
helm upgrade --install pulse deploy/helm/pulse -n pulse -f my-values.yaml
```

The namespace manifest enables Restricted Pod Security Admission for new pods
and ephemeral containers. Helm sets both production roles to UID/GID 65532,
drops all capabilities, blocks privilege escalation, and makes the root filesystem
read-only. Operators can override `podSecurityContext` and `securityContext` in
their values, subject to the cluster's admission policy. The chart grants no RBAC
permissions. The namespace is managed separately from the release.

For an existing install, keep its namespace and check the admission policy with
the cluster administrator. The remaining examples use `monitoring`:

```sh
helm upgrade --install pulse deploy/helm/pulse -n monitoring \
  -f my-values.yaml
```

CI builds the `prober`, `viewer`, and on-demand `debug` images under
`ghcr.io/nathapp-io/pulse`. The read-only build job checks both architectures
from each archive. On main and release tag pushes, a separate job publishes
those archives and reports the immutable multi-platform references in the run summary.

```sh
# confirms it is pullable without credentials, and shows both architectures
TOKEN=$(curl -s "https://ghcr.io/token?scope=repository:nathapp-io/pulse/prober:pull&service=ghcr.io" \
  | jq -r .token)
curl -s -H "Authorization: Bearer $TOKEN" \
  -H 'Accept: application/vnd.oci.image.index.v1+json' \
  https://ghcr.io/v2/nathapp-io/pulse/prober/manifests/latest | jq '[.manifests[].platform]'
```

For a **fork** publishing under its own namespace: a new ghcr package is created private
even when the repository is public, and the workflow token can push but cannot change
visibility. Flip it once (`gh auth refresh -s write:packages`, then
`gh api --method PATCH /orgs/<org>/packages/container/pulse%2Fprober -f visibility=public`),
or set the org's default package visibility to public for future packages.
`imagePullSecrets` is only for private mirrors and air-gapped installs.

For production, copy the two role-specific `sha256:…` values from the release
summary into `prober.image.digest` and `viewer.image.digest`. Each digest takes
precedence over the tag. Tag-based installs default to `Always` so a new pod
rechecks the registry when it starts. Pinning a new digest changes the pod
template and triggers a rollout.

If an `images` job fails with `buildx failed with:` followed by a blob of HTML, that is a
transient registry error from ghcr, not a build problem: re-run the failed job.

Set before the first deploy, or you will get an error by design:

- `viewer.auth.password` (or `viewer.auth.existingSecret`)
- `prober.probes` — empty means a prober with nothing to probe

The chart refuses to render when `viewer.replicaCount > 1` with `store: sqlite`
(two writers corrupt history) and when persistence is enabled with `store: memory`
(nothing would be written to it).

**First-run checklist**

```sh
kubectl -n monitoring rollout status deploy/pulse-pulse-viewer
kubectl -n monitoring rollout status deploy/pulse-pulse-prober
kubectl -n monitoring logs deploy/pulse-pulse-viewer  | grep 'viewer started'   # store=sqlite db=/var/lib/pulse/pulse.db
kubectl -n monitoring logs deploy/pulse-pulse-prober  | grep 'pushing results'
curl -u admin:"$PASS" https://pulse.example.com/api/v1/status | jq .summary
```

`summary.probers_missing` must be 0. If it is 1, the viewer is up but no prober has
ever pushed — check the prober's token and the viewer's `PULSE_EXPECTED_PROBERS`.

### On-demand Kubernetes debugging

Helm runs the viewer and prober without shell tools or a Kubernetes service-account token. For DNS,
TLS or HTTP diagnostics, an authorized operator can attach an ephemeral container
to the affected pod. Use a published debug image tag from the same release.
The session shares the pod network and its NetworkPolicies. The command leaves
application credentials and the SQLite volume out of the debug container.

```sh
kubectl -n monitoring get pods -l app.kubernetes.io/instance=pulse
# Set POD to the affected pod name and PULSE_TAG to a release that includes debug.
kubectl -n monitoring debug "pod/${POD:?set POD}" -it --profile=restricted \
  --image="ghcr.io/nathapp-io/pulse/debug:${PULSE_TAG:?set PULSE_TAG}" -- /bin/sh

# Inside a viewer pod (use port 8081 for a prober)
curl -fsS http://127.0.0.1:8080/healthz
dig +short pulse-pulse-viewer.monitoring.svc.cluster.local
exit
```

Exit ends the shell. Kubernetes keeps the terminated debug container in the pod
record until the pod is replaced. Grant access to `pods/ephemeralcontainers`
only to trusted operators. The debug profile applies to this command. Cluster
admission policy controls which other specifications an operator may submit.
[Kubernetes debugging guide](https://kubernetes.io/docs/tasks/debug/debug-application/debug-running-pod/#debugging-with-an-ephemeral-debug-container)

## 3. Reading the state

| State | Meaning | Action |
|---|---|---|
| `UP` | last probe succeeded | none |
| `DOWN` | failed, past its `confirm_down` threshold | see the error class |
| `STALE` | **the prober is silent** — not necessarily the target | check the prober first |
| `MISSING` | declared in `expected_probers`, never reported | check the prober's deployment and token |
| `UNKNOWN` | configured, no result yet | wait one interval |
| `MAINTENANCE` | result inside a declared window; still recorded, not alarmed | none |

Error classes: `DNS_FAIL`, `CONNECT_REFUSED`, `CONNECT_TIMEOUT`, `TLS_HANDSHAKE`,
`TLS_EXPIRED`, `TLS_EXPIRING`, `HTTP_TIMEOUT`, `HTTP_STATUS`, `ASSERT_FAIL`,
`BODY_TOO_LARGE`, `ERROR`.

`ASSERT_FAIL` on a `200` is the most common false alarm and the most common real
outage at the same time: the endpoint is up and answering the wrong thing. The
message names the assertion, e.g. `body does not match /"status":"ok"/`.

## 4. Everything STALE at once

The path from prober to viewer is broken, not the targets.

```sh
# On the prober's /metrics:
#   pulse_push_failures_total climbing  -> the viewer is rejecting or unreachable
#   pulse_push_queued growing           -> results are piling up (they are kept, up to queue_size)
#   pulse_push_dropped_total > 0        -> the queue overflowed; history now has a gap
kubectl -n monitoring logs deploy/pulse-pulse-prober | grep -i 'push\|401'
kubectl -n monitoring logs deploy/pulse-pulse-viewer | grep 'ingest rejected'
```

Causes in order of likelihood: viewer not ready; wrong `viewer.url`; token rotated but
the prober's Secret not updated; NetworkPolicy blocking the prober.

Nothing is lost while the queue holds: results stay queued and are retried with
backoff, and ingest is idempotent, so a recovery replays cleanly. `dropped_total` above
zero is the only case where history has a hole.

## 5. Rotate or revoke an ingest token

Choose **one viewer source**. The viewer checks `PULSE_INGEST_TOKENS_FILE` first,
then `PULSE_INGEST_TOKENS`, then the shared `PULSE_INGEST_TOKEN`. It does not
merge sources or use a shared token as a fallback for a missing binding.

| Mode | Viewer | Chart prober |
|---|---|---|
| Shared (default) | `PULSE_INGEST_TOKEN` from `viewer.ingest.existingSecret`, or a managed Secret using `viewer.ingest.token` (random if empty) | Same Secret, same key |
| Bound env | `viewer.ingest.tokens` as `PULSE_INGEST_TOKENS` (comma-separated `name=token` pairs) | Set `viewer.ingest.existingSecret` to a Secret containing only this sender's `PULSE_INGEST_TOKEN` |
| Bound file | `viewer.ingest.existingTokensSecret` projected as a file (`tokensSecretKey`, default `ingest-tokens`; one `name=token` per line) | Same sender setup as bound env; the prober does not mount the viewer's file |

For example, provision the two file-mode Secrets in `monitoring` before the upgrade,
then set:

```yaml
viewer:
  ingest:
    existingTokensSecret: pulse-receiver  # key: ingest-tokens
    existingSecret: pulse-sender          # key: PULSE_INGEST_TOKEN
prober:
  name: core
```

The sender's token must match the `core` entry. For a viewer with only remote
probers, set `prober.replicaCount: 0`; no chart sender Secret is needed.
Set `viewer.expectedProbers` to the remote names that must report. With zero
bundled replicas and no explicit names, the viewer expects no probers by default.
`prober.tokenEnv` changes the **destination** env name, not the Secret key.

To revoke without restarting the viewer, remove the entry from the file Secret.
Allow for Kubernetes to update the projected volume; once updated, the viewer
reloads on use with a 2 s cache. An empty file revokes all tokens on reload. A
missing or malformed file keeps the **last good file set** and logs a warning;
an unreadable, malformed or empty file at startup prevents the viewer starting.
To rotate rather than revoke, also update the matching sender credential. For
chart pods that read ingest credentials from env, increment `viewer.ingest.revision`
in your saved Helm values and apply the upgrade. Update external Secrets **before**
the upgrade; change managed token values in the same upgrade. The counter rolls
the viewer in shared and bound-env modes, and the bundled prober when it uses a
token. A file-mode viewer does not restart. Restart remote env-based senders
separately after updating their credentials.

## 6. Rotate the viewer password

```sh
# bcrypt is accepted and preferred over plaintext:
htpasswd -bnBC 12 "" 'new-password' | tr -d ':\n'
```

Set `viewer.auth.passwordHash` in your private Helm values, or update
`viewer.auth.existingSecret` first (supply exactly one of `PULSE_AUTH_PASSWORD`
and `PULSE_AUTH_PASSWORD_HASH`). Increment `viewer.auth.revision` in your saved
values and apply the upgrade. Only the viewer restarts; the prober never reads
the password. Browsers may also need a hard reload.

Both credential revisions are operator-managed counters (e.g. `0` → `1`), not
Secret contents, hashes, or Helm release numbers. Keep them unchanged on unrelated
upgrades. Changing env credential data under the same Secret name and key does
not by itself restart a pod; bump the corresponding counter on rotation, whether
you use live Helm or an offline renderer.

### Credential checklist before upgrading from 0.1.0

- **Default managed credentials:** keep the same release name and namespace and
  reapply your auth values. Auth keys move to `<fullname>-auth`. The managed
  ingest Secret keeps the old `<fullname>-viewer` name: a live Helm upgrade
  uses `lookup` to reuse its `PULSE_INGEST_TOKEN` rather than rotate it. An
  offline `helm template` cannot do that lookup. For GitOps/offline rendering,
  provision a stable external Secret first instead of relying on generation.
- **Old combined or custom-named Secret:** check the old release manifest
  privately before upgrading (it contains credentials). Older charts could
  include `viewer.auth.existingSecret` as a Helm-managed resource; simply
  switching it to reference-only can cause Helm to **delete** it on upgrade.
  Before upgrading, securely copy the needed keys (including the old generated
  `PULSE_INGEST_TOKEN` if keeping shared mode) to a **new**, separately
  managed Secret. Set both `viewer.auth.existingSecret` and
  `viewer.ingest.existingSecret` to the new name, or split the keys between
  two Secrets. Do not point either value at a retiring Helm-owned Secret.
  A genuinely external combined Secret can be referenced by both settings.
- **Bound/file installs:** add every intended name to the authoritative list,
  including the chart prober. Provision its matching sender Secret as in §5;
  it no longer inherits all keys from the viewer Secret. If using a custom
  `prober.tokenEnv`, ensure the source key is named `PULSE_INGEST_TOKEN`.
  Remove stale static credentials; they will not be used as a fallback.
- Use a viewer image containing the file-precedence fix. After upgrade, verify
  both rollouts and that each expected prober checks in (§2).

## 7. Disk growth and retention

Raw rows are ~100–150 B. At 100 targets and a 30 s interval: **~30–40 MB/day**, so the
default `retention.raw: 168h` (7d) is ~250 MB; rollups are negligible.

```sh
kubectl -n monitoring get pvc pulse-pulse-viewer
```

The viewer prunes at most once a minute: raw results older than `PULSE_RETENTION_RAW`,
`rollup_1m` older than `PULSE_RETENTION_1M`, `rollup_1h` older than `PULSE_RETENTION_1H`.
Shorten retention before resizing the volume; halving the interval doubles the disk.

## 8. Backup and restore

The database is a single SQLite file (WAL enabled). For a consistent copy, stop the
writer:

```sh
kubectl -n monitoring scale deploy/pulse-pulse-viewer --replicas=0
kubectl -n monitoring exec deploy/… # or copy from the PVC with a helper pod
kubectl -n monitoring scale deploy/pulse-pulse-viewer --replicas=1
```

Restore is the reverse: put the file at `PULSE_DB` before the viewer starts. Cosmic
rule: **one writer**. Never run two viewers on the same file, not even briefly.

## 9. Upgrades and migrations

Migrations run at startup and are idempotent (`results.maintenance` is added with an
`ALTER TABLE` that tolerates already-migrated databases). The viewer Deployment uses
`strategy: Recreate` because the volume is `ReadWriteOnce`: expect a few seconds of
downtime per upgrade, during which probers queue their results.

`helm uninstall` keeps the PVC (`viewer.persistence.keepOnDelete: true`) so history
survives a reinstall. Delete it explicitly when you mean it.

## 10. Limits to design around

- **Under ~100 targets** per viewer. One writer, batched inserts, simple retention.
  Beyond that, revisit storage before adding replicas.
- **One viewer per history.** Scaling out means the store moves behind it (Postgres or
  a Prometheus-compatible backend), not that you run more SQLite writers.
- Probers are cheap and disposable: run one per network that needs a vantage point.
  Each needs its own token and name.

## Viewer alerts

Run one viewer with a persistent SQLite file. Create a bot with Telegram's BotFather, add it to each destination chat, and give the viewer the bot token through an environment variable. Copy [alerts.example.yaml](../deploy/alerts.example.yaml) and replace the two example chat IDs. Only the variable name belongs in the YAML. Point `PULSE_ALERT_CONFIG` at the file and restart the viewer when changing settings.

For a local source build, place this override in `compose.override.yaml` beside the root Compose file and save your edited channel file there as `alerts.yaml`. The viewer reuses its existing data volume.

```yaml
services:
  viewer:
    environment:
      PULSE_ALERT_CONFIG: /etc/pulse-alerts/alerts.yaml
      PULSE_TELEGRAM_TOKEN: ${PULSE_TELEGRAM_TOKEN:?supply the bot token}
    volumes:
      - ./alerts.yaml:/etc/pulse-alerts/alerts.yaml:ro
```

For Helm, provide a ConfigMap containing the `alerts.yaml` key and an existing Secret for the token. Set these chart values and roll the viewer when changing the referenced configuration or credentials.

```yaml
viewer:
  alerting:
    existingConfigMap: pulse-alerts
    tokenSecrets:
      PULSE_TELEGRAM_TOKEN: {name: pulse-alert-bot, key: token}
```

The chart enables outbound TCP/443 on the viewer when alerting is configured. Standard Kubernetes NetworkPolicy applies this port rule across destinations. Upgrade the viewer first and then the probers. The first successful push negotiates maintenance-window support. Earlier probers still report history and can trigger prober-offline alerts. Target notifications need a declared schedule (which can be empty) from the upgraded prober.

Each confirmed outage opens one incident per prober and target. Operators receive one prober-offline incident when a reporting prober goes silent. Target notifications pause until fresh evidence arrives. Outages and reminders wait through maintenance. A confirmed recovery can send immediately to any destination that acknowledged the outage. A brand-new outage starts its own timer.

Set `alerting.silence_period` once or override `silence_period` on a channel. The fallback is `30m`. In the example, ops waits two hours after each acknowledged outage or reminder, while on-call waits 15 minutes. Retries use a separate timer starting around 10 seconds, with jitter and a five-minute local cap. Telegram rate limits can extend the delay for all chats sharing the bot.

The worker persists each destination's progress. It stops retrying an event after 24 hours or a permanent rejection. Check the viewer logs for the channel, incident and sanitized failure reason. Scrape `/metrics` using the viewer's read credentials and inspect `pulse_alert_delivery_attempts_total` by channel and outcome. Check bot membership, the bot token and chat ID for permanent rejections. A lost acknowledgment can mean a duplicate message on retry or an outage without a recovery. The incident ID identifies related messages. Monitor the viewer itself externally to detect when it cannot send.

## 11. What to alert on

| Signal | Why |
|---|---|
| `pulse_push_dropped_total > 0` | history has a hole; the queue overflowed |
| `pulse_push_failures_total` rising for >5 min | prober cannot reach the viewer |
| `pulse_push_queued` growing monotonically | same, earlier warning |
| `pulse_push_last_success_timestamp_seconds` stale | pushes stopped entirely |
| viewer `/healthz` failing | the only exposed component is down |
| `summary.probers_missing > 0` | a declared prober never reported |

Idle probers send an authenticated inventory heartbeat every push interval. Upgrade the viewer before the probers so it accepts heartbeats with zero results. Keep the push interval below `PULSE_STALE_AFTER` with room for network delays.

SIGHUP applies changes to probes and their defaults. Changes to any `prober` or `viewer` setting require a prober restart. A mixed edit is rejected in full, and the log names the settings that require a restart.

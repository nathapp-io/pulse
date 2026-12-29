# Prober push reliability

Deliver PULSE-1 (/pulse/tickets/PULSE-1) and PULSE-7 (/pulse/tickets/PULSE-7) together in one PR. Both affect the same in-memory queue and must work during normal pushes and the final drain.

## Flow's calls

- **duplicate-batch (PULSE-1):** Deliver independently valid entries in separate requests when they share the model's `(target, at)` key. Split in queue order before a repeated key would enter the same request. Do not discard, coalesce or indefinitely retry an unchanged duplicate-containing batch.
- **drain-retry (PULSE-7):** Retry with backoff during final drain. All attempts, waits and batches share one deadline. A transient failure followed by success must allow the drain to continue.
- **terminal-error (PULSE-7):** No existing delivery error terminates drain early. Retain and retry failed deliveries until successful or out of time. Confirmed invalid samples are handled individually, not as delivery errors.
- **invalid-counter (PULSE-1):** Expose a dedicated Prometheus counter `pulse_push_invalid_total` for invalid discards. Keep `pulse_push_dropped_total` overflow-only.
- **shutdown-budget (PULSE-7):** Start one deadline when shutdown is requested, before reload and producer joins. Reuse the effective push timeout in push mode and the existing five-second server shutdown budget otherwise. Never grant another full timeout to a later phase.

## PULSE-1 — keep valid results moving

Review `internal/push/push.go` against viewer validation in `internal/httpapi/api.go` and shared rules in `internal/model/model.go`. Prefer shared per-result validation where applicable. A duplicate within a batch is not an invalid sample. A generic 4xx, untrusted error text or batch-wide failure is not proof of a bad sample.

Keep valid samples in order until acknowledged within queue capacity. Track queue entries independently even when their model keys match. Concurrent enqueues and oldest-first overflow during a request must not cause removal of unrelated results. Classify each removal once under synchronization: if overflow already evicted an entry from a snapshot, invalid handling must not count it again. Report bounded, redacted diagnostics without credentials, raw payloads or unsanitized response bodies.

## PULSE-7 — order shutdown before final drain

Review `cmd/prober/main.go`, `internal/schedule/runner.go` and `internal/push/push.go`. Block new reloads and normal flushes at shutdown. Serialize shutdown with or join any in-progress SIGHUP reload before the definitive producer stop and join. No reload may start workers after that join. Stop scheduling and join running producers. Complete or cancel any active normal push and apply its outcome before starting final drain. Waiting on pushDone alone does not establish this ordering.

Only start final drain after both producers and the normal push are quiescent and time remains. Preserve non-push operation. Bound all waits, requests, backoff and HTTP server shutdown by the same absolute deadline. Never reset the budget after a join, request, retry or batch. Drain until empty or time expires. On expiry cancel outstanding work, report incomplete shutdown and exit without unbounded cleanup waits. Report the blocked phase, safe reason and exact queue count at the reporting instant, even if zero when a join is stuck. Do not count unfinished callbacks as queued or claim delivery of unacknowledged entries.

## Failure handling

| Condition | Required behavior |
|---|---|
| Independently confirmed invalid sample | Remove only that still-queued entry, increment `pulse_push_invalid_total` once and continue. |
| Queue overflow | Evict oldest first and increment `pulse_push_dropped_total` once per eviction. |
| Successful split request | Acknowledge only entries in that request; preserve the remaining queue in order. |
| HTTP 400 eligible for existing window-feature fallback | Preserve the compatibility retry within the same budget. If unsuccessful, retain entries and back off. |
| Other non-2xx including auth/config errors, transport failure, request timeout or ambiguous delivery failure | Retain failed entries and unsent tail; use normal retry backoff while time remains. Never infer invalidity from the response. |
| Normal push canceled for shutdown | Retain unacknowledged entries for the serialized drain; cancellation alone does not end shutdown. |
| Deadline expires before joins or active push finish | Skip final drain, report incomplete shutdown and exit. Never race unfinished work with another flush. |
| Deadline expires during drain | Interrupt requests or backoff, report remaining queue and exit. No further attempts. |

## Acceptance and verification

- Exercise a bad sample among valid samples and later valid traffic: only the bad sample is discarded and counted; valid results arrive in order without restart. Verify bounded diagnostics with secret-bearing and oversized responses.
- Queue two individually valid entries sharing `(target, at)` with distinct observations, followed by another valid result. Verify separate valid requests, ordered progress and no drops. Fail the second request transiently; verify the acknowledged prefix is not resent and all remaining entries reach the viewer. Check request contents, not the number of distinct stored keys.
- Test generic 4xx, transient failure and window fallback. For credential recovery, have the viewer reject and then accept the same static client token. Verify retained results arrive without restarting the prober or adding token hot reload.
- Force overflow during an in-flight push and verify oldest-first eviction, counters and exact survivors. Evict a snapshotted invalid entry before invalid removal and verify only overflow is counted; also cover invalid removal winning first. Scrape Prometheus output and verify exact deltas for both counters in each case.
- Pause a callback before enqueue, initiate shutdown, then release it. Verify the late result reaches the viewer before exit. Separately pause a SIGHUP reload during shutdown and verify with deterministic barriers that no worker starts after final drain is authorized.
- Block a normal push at a controlled transport barrier, enqueue another result and initiate shutdown. Track active calls and assert peak concurrency of one. Exercise success and cancellation of the first push: never resend acknowledged entries, and drain all surviving unacknowledged entries in order.
- Hold a reload or producer join past deadline; verify bounded exit, no final drain and accurate phase and queued-count reporting. Release test barriers during cleanup. Also consume part of the budget before joining, then stall the viewer and verify no fresh timeout is granted.
- Cover multiple fast batches and a mixed valid/invalid queue during shutdown. Return a transient failure then success within budget and verify retry with backoff and complete delivery. For persistent rejection and a stalled viewer, verify the single deadline bounds shutdown and the exact remaining count and safe reason are reported.
- Run `go test ./...` and `go test -race ./internal/push ./internal/schedule ./cmd/prober`; report any blocked checks. Reference both tickets in the PR. No persistence redesign or unrelated viewer changes.

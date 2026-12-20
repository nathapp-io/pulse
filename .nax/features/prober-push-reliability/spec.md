# Prober push reliability

Deliver PULSE-1 (/pulse/tickets/PULSE-1) and PULSE-7 (/pulse/tickets/PULSE-7) together in one PR. Both affect the same in-memory queue and must work during normal pushes and the final drain.

## Flow's calls

- **duplicate-batch (PULSE-1):** Deliver independently valid entries in separate requests when they share the model's `(target, at)` key. Split in queue order before a repeated key would enter the same request. Do not discard, coalesce or indefinitely retry an unchanged duplicate-containing batch.
- **drain-retry (PULSE-7):** Retry retryable failures with backoff during final drain. All attempts, waits and batches share one deadline. A transient failure followed by success must allow the drain to continue.

## PULSE-1 — keep valid results moving

Review `internal/push/push.go` against viewer validation in `internal/httpapi/api.go` and shared rules in `internal/model/model.go`. Isolate and discard only independently confirmed invalid samples. Prefer shared per-result validation where applicable. A duplicate within a batch is not an invalid sample. A generic 4xx, untrusted error text or batch-wide failure is not proof of a bad sample. Preserve the existing HTTP 400 window-feature fallback and retries with backoff for transient, ambiguous and correctable configuration/auth failures.

Keep valid samples in order until acknowledged within queue capacity. On a split, acknowledge only the entries in each successful request; retain the failed portion and unsent tail for retry. Concurrent enqueues and oldest-first overflow during a request must not cause removal of unrelated results. Track queue entries independently even when their model keys match.

Classify each removal once under synchronization. If overflow already evicted an entry from a snapshot, count it only as overflow (`pulse_push_dropped_total`). Count an invalid discard separately only when invalid handling removes a still-queued entry. Report bounded, redacted diagnostics without credentials, raw payloads or unsanitized response bodies.

## PULSE-7 — order shutdown before final drain

Review `cmd/prober/main.go`, `internal/schedule/runner.go` and `internal/push/push.go`. Block new reloads and serialize shutdown with or join any in-progress SIGHUP reload before the definitive producer stop and join. No reload may start workers after that join. Stop scheduling and join running producers before signaling the pusher to start final drain. Waiting on pushDone alone does not establish this ordering.

Keep shutdown bounded, avoid overlapping flushes and preserve non-push operation. Drain multiple batches under one shared timeout. Use the normal retry classification and backoff, making requests and waits interruptible by the drain deadline. Never reset the budget after a request, retry or batch. Stop when empty, on a terminal error or at deadline expiry. On error or timeout with undelivered results, report the remaining count and a safe reason.

## Acceptance and verification

- Exercise a bad sample among valid samples and later valid traffic: only the bad sample is discarded and counted; valid results arrive in order without restart. Verify bounded diagnostics with secret-bearing and oversized responses.
- Queue two individually valid entries sharing `(target, at)` with distinct observations, followed by another valid result. Verify separate valid requests, ordered progress and no drops. Fail the second request transiently; verify the acknowledged prefix is not resent and all remaining entries reach the viewer. Check request contents, not the number of distinct stored keys.
- Test generic 4xx, transient failure and window fallback. For credential recovery, have the viewer reject and then accept the same static client token. Verify retained results arrive without restarting the prober or adding token hot reload.
- Force overflow during an in-flight push and verify oldest-first eviction, counters and exact survivors. Evict a snapshotted invalid entry before invalid removal and verify only overflow is counted; also cover invalid removal winning first.
- Pause a callback before enqueue, initiate shutdown, then release it. Verify the late result reaches the viewer before exit. Separately pause a SIGHUP reload during shutdown and verify with deterministic barriers that no worker starts after final drain is authorized.
- Cover multiple fast batches and a mixed valid/invalid queue during shutdown. Return a transient failure then success within budget and verify retry with backoff and complete delivery. For persistent retryable failures and a stalled viewer, verify the single deadline bounds shutdown and the exact remaining count and safe reason are reported. Verify terminal errors stop promptly with the same reporting.
- Run `go test ./...` and `go test -race ./internal/push ./internal/schedule ./cmd/prober`; report any blocked checks. Reference both tickets in the PR. No persistence redesign or unrelated viewer changes.

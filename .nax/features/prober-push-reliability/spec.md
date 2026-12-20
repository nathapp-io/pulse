# Prober push reliability

Deliver PULSE-1 (/pulse/tickets/PULSE-1) and PULSE-7 (/pulse/tickets/PULSE-7) together in one PR. Both affect the same in-memory queue and must work during normal pushes and the final drain.

## PULSE-1 — keep valid results moving

Review `internal/push/push.go` against the viewer's batch validation in `internal/httpapi/api.go` and shared model rules. Isolate and discard only independently confirmed invalid samples, not a whole rejected batch. Prefer shared per-result validation where applicable. A generic 4xx, untrusted error text or batch-wide failure is not proof of a bad sample. Preserve the existing HTTP 400 window-feature fallback and retries with backoff for transient, ambiguous and correctable configuration/auth failures.

Keep valid samples in order until acknowledged within queue capacity. Concurrent enqueues and oldest-first overflow during a request must not cause removal of unrelated results. Preserve overflow accounting (`pulse_push_dropped_total`); count discarded invalid samples exactly once and distinguish them from overflow. Report bounded, redacted diagnostics without credentials, raw payloads or unsanitized response bodies.

## PULSE-7 — order shutdown before final drain

Review `cmd/prober/main.go`, `internal/schedule/runner.go` and `internal/push/push.go`. Stop scheduling and join running producers before signaling the pusher to start final drain. Waiting on pushDone alone does not establish this ordering. Keep shutdown bounded, avoid overlapping flushes, preserve non-push operation and drain multiple batches under one shared timeout, not a fresh budget per batch. Report remaining undelivered count and safe reason on error or timeout.

## Acceptance and verification

- Exercise a bad sample among valid samples and later valid traffic: only the bad sample is discarded and counted; valid results arrive in order without restart. Verify bounded diagnostics with secret-bearing and oversized responses.
- Test generic 4xx, transient failure, credentials corrected after rejection, and window fallback. Ensure valid samples survive retries within capacity. Force overflow during an in-flight push and verify oldest-first eviction, counters and exact survivors.
- Use a deterministic barrier before callback enqueue, initiate shutdown, then release it. Verify the late result reaches the viewer before exit. Cover multiple fast batches, a stalled viewer and an error with remaining-count reporting. Include a mixed valid/invalid queue during shutdown.
- Run `go test ./...` and `go test -race ./internal/push ./internal/schedule ./cmd/prober`; report any blocked checks. Reference both tickets in the PR. No persistence redesign or unrelated viewer changes.

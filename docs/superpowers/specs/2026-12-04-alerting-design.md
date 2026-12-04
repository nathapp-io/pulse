# Pulse viewer alerting

Design draft for review, 2026-12-04.

## Operator setup

The viewer sends alerts to all configured destinations. A provider describes how to send, and a channel names a particular destination. The first release supports multiple Telegram chats, including chats that share a bot. Later providers such as Slack, email, and SMS use the same incident and delivery policy. Each provider translates its own errors and rate limits.

An operator configures a stable channel name, provider, chat ID, and a reference to a bot token held in a secret. Alerting is opt-in and requires a single viewer with persistent SQLite so pending sends and cooldowns survive restarts.

Set `alerting.silence_period` in the viewer configuration to control how long a channel waits after a successful outage alert or reminder. A channel inherits this setting unless it supplies its own `silence_period`. The viewer default is `30m` when omitted. Both settings accept positive Go durations such as `90s`, `15m`, or `2h`. Reject invalid or nonpositive values at configuration load and identify the offending setting. Retry delays are independent of this period, and recovery can be sent immediately.

```yaml
alerting:
  silence_period: 2h
  channels:
    - name: ops
      provider: telegram
      token_env: PULSE_TELEGRAM_TOKEN
      chat_id: "-1000000000001"
    - name: on-call
      provider: telegram
      token_env: PULSE_TELEGRAM_TOKEN
      chat_id: "-1000000000002"
      silence_period: 15m
```

## Incident behavior

- Open an incident when a target on a particular prober is confirmed DOWN. Use the existing confirmation thresholds. Repeated samples and replayed batches refer to the same open incident.
- Send one prober-offline alert when a previously reporting prober goes stale. Hold its target reminders until fresh data arrives. A fresh heartbeat resolves the prober incident. A target needs fresh target evidence to resolve its own incident.
- Before every outage or reminder attempt, including retries, check maintenance and prober freshness. Hold the send during maintenance or staleness and until fresh target evidence arrives afterward. If the outage persists, notify channels still due. If the target has recovered, send a recovery to channels that received the outage.
- For each open incident and channel, start the silence interval when the provider acknowledges the outage or reminder. At expiry, send one reminder if the incident is still active. A confirmed recovery ends the cooldown immediately. A later confirmed outage starts a new incident.

## Delivery and retries

Store each incident change and its pending deliveries together in SQLite. A background worker sends messages independently of probe ingestion. Track event identity, channel, attempts, next due time, delivery outcome, and a sanitized failure reason. Repeated polls and restarts must pick up the existing delivery. Never enqueue another reminder while one is pending.

- **Temporary failures.** Retry timeouts, network errors, rate limits, and provider server errors with exponential backoff and jitter. Proposed defaults are 10 seconds initially and a five-minute cap on the local delay. Honor a provider's longer minimum wait, including Telegram's `retry_after`. If the limit applies to a shared bot, defer requests for that bot.
- **Independent outcomes.** If the ops chat succeeds and the on-call chat fails, only on-call retries. Ops keeps its original reminder deadline. Retry a recovery using the same policy as an outage alert.
- **Recovery during retry.** Cancel unsent outage alerts and reminders when the incident closes. Send one recovery to each channel with an acknowledged outage. If an outage send was already in flight, reconcile its outcome before deciding whether that channel needs a recovery. Expire an obsolete pending recovery when a newer outage opens for the same target or prober.
- **Terminal failures.** Stop retrying an event after 24 hours or a definitive rejection such as invalid credentials. Record the failure and expose it in viewer logs and delivery metrics without logging tokens. A later reminder interval must not revive a permanently rejected send. Other destinations continue delivering.
- **Delivery guarantee.** Bound each send with a request timeout and an expiring worker claim. If the outcome is unknown after a timeout or crash, retry only while the event is still current. Once the incident closes, record the unknown outcome and stop sending that outage. A recipient may see a duplicate or an outage without a recovery when an acknowledgment is lost. Include a stable incident identifier and event time so recipients can recognize it.

## Alternatives considered

A hosted ntfy topic would minimize setup for a single mobile destination. Direct provider delivery from the viewer gives operators their choice of destinations while reusing Pulse's existing outage, staleness, and maintenance decisions. A separate alert router would add a deployment and routing configuration. The selected approach is direct delivery, starting with Telegram.

## Acceptance examples

1. With two Telegram chats and a 30-minute interval, chat A succeeds at 10:00 and chat B succeeds on retry at 10:02. Their first reminders are due at 10:30 and 10:32 respectively.
2. Restart the viewer during a retry or cooldown. Each chat retains its delivery state and deadline. Recovery reaches a previously notified chat even when its cooldown is active.
3. Recover before chat B's first send succeeds. Pending retries stop, chat A receives recovery, and B receives neither a stale outage nor a standalone recovery.
4. Simulate rate limiting, a permanent rejection, and a prober disconnect. Verify the requested delay, a visible terminal failure, and one prober incident covering its stale targets.
5. Start maintenance while an outage retry is pending. Verify that the due retry waits through the window. A fresh DOWN releases it and a fresh UP cancels it.
6. Load the example configuration. If both chats acknowledge an outage at 10:00, ops is due at 12:00 and on-call at 10:15. Omit both silence settings to verify the 30-minute fallback. Try `0s`, `-5m`, and a malformed duration at each level and verify that configuration validation fails.

Telegram rate-limit response fields are documented in the [Telegram Bot API](https://core.telegram.org/bots/api#responseparameters).

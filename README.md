# hookshot

A webhook delivery service in Go, backed only by Postgres. You register endpoints, publish events, and hookshot delivers them as signed HTTP POSTs. It retries with backoff, dead-letters what keeps failing, and survives worker crashes without losing anything.

I built it to practice the things that matter in backend systems: queues, retries, idempotency, at-least-once delivery, observability, and how a system behaves under load and failure. Every number below came from actually running it.

- **Queue in Postgres**: `FOR UPDATE SKIP LOCKED` plus leases. No Redis or Kafka.
- **LISTEN/NOTIFY wakeups**: idle workers sleep until Postgres tells them there's work, with a polling fallback, so an idle instance costs the database almost nothing.
- **Retries**: exponential backoff with jitter, a max-attempts dead-letter state, and replay.
- **Per-endpoint concurrency limit** (strict across processes) and a **circuit breaker**.
- **HMAC-SHA256 signatures** with a timestamp, so captured requests can't be replayed.
- **Prometheus metrics, a provisioned Grafana dashboard, and structured JSON logs** (slog).
- **Graceful shutdown** that drains in-flight deliveries, plus health and readiness probes.
- **A chaos test** that `SIGKILL`s worker processes mid-delivery against a receiver that fails 30% of requests, and checks that every event is processed exactly once.

## Architecture

```mermaid
flowchart LR
    client([Producer]) -- "POST /v1/events<br/>Idempotency-Key" --> api

    subgraph hookshot [hookshot process, run one or many]
        api[HTTP API]
        workers[Worker pool<br/>N goroutines]
        reaper[Lease reaper]
    end

    subgraph pg [Postgres]
        events[(events)]
        deliveries[(deliveries<br/>= the queue)]
        state[(endpoint_state<br/>slots + breaker)]
        attempts[(delivery_attempts)]
    end

    api -- "1 tx: event + one delivery per endpoint" --> events
    api --> deliveries
    workers -- "claim: SKIP LOCKED + lease + slot" --> deliveries
    workers -- "complete: status, attempt log, slot, breaker" --> attempts
    workers --> state
    reaper -- "requeue expired leases" --> deliveries
    workers -- "signed POST, timeout" --> recv([Receiver endpoint])
    prom[Prometheus] -- scrape /metrics --> api
    graf[Grafana] --> prom
```

A delivery moves through these states:

```mermaid
stateDiagram-v2
    [*] --> pending: event published
    pending --> in_flight: claimed (lease + attempt spent)
    in_flight --> succeeded: 2xx
    in_flight --> pending: failure, retry after backoff
    in_flight --> dead: failure on the last attempt
    in_flight --> pending: lease expired (worker crashed), reaper requeues
    succeeded --> pending: replay
    dead --> pending: replay
```

### How a delivery flows

1. `POST /v1/events` inserts the event and one `deliveries` row per subscribed endpoint in a single transaction. The `Idempotency-Key` is a unique column, so a retried POST returns the original event (200) instead of enqueuing it twice (202).
2. Each worker goroutine loops on **claim → POST → complete**. Claim is a single SQL statement ([`internal/store/queue.go`](internal/store/queue.go)) that:
   - picks the oldest due row with `FOR UPDATE SKIP LOCKED`, so workers never block on or double-claim a row;
   - takes a concurrency slot on the endpoint (`in_flight + 1 WHERE in_flight < max_concurrency`);
   - marks the row `in_flight` with a random **lease token** and a lease expiry, and counts the attempt.
3. The worker POSTs the payload with a per-attempt timeout and these headers: `Hookshot-Signature`, `Idempotency-Key`, `Hookshot-Event-Id`, `Hookshot-Delivery-Id`, `Hookshot-Attempt`.
4. Complete is another single statement. It is guarded by the lease token. It records the attempt, sets the next state, frees the slot, and updates the circuit breaker.
5. A **reaper** periodically moves `in_flight` rows with an expired lease back to `pending`. This is how work held by a crashed worker comes back.
6. A worker whose claim comes back empty goes to sleep until it's woken by a Postgres `NOTIFY` (sent on enqueue, replay, requeue, and when a retry or circuit cooldown comes due) or by the fallback poll. See [Waking idle workers](#waking-idle-workers-listennotify-with-a-polling-fallback).

No in-memory queue sits between Postgres and the workers. Every job is either in the table or leased to a live worker, so a crash can't lose a job that was "handed off" in memory.

## Design decisions and tradeoffs

### Why Postgres with SKIP LOCKED instead of Kafka or Redis

- **One system to run.** The events have to be stored durably anyway. With the queue in the same database, publishing an event and enqueuing its deliveries happen in one transaction. That avoids the dual-write problem (the event saved but the queue push lost, or the reverse) without needing an outbox.
- **SKIP LOCKED was built for this.** Concurrent consumers each grab a different row without blocking, and the database handles locking, crash recovery, and durability.
- **The queue can be queried.** "Show me every dead delivery for endpoint 7" is a SQL query, and so are the attempt history, replay, and queue depth.
- **The cost is throughput.** Postgres won't match Kafka's millions of messages per second. The load test below shows where the limits are on a laptop. For a webhook service, where each message costs an HTTP round trip to someone else's server, a few thousand deliveries per second per database is a reasonable ceiling. If I needed more, I'd partition the queue by endpoint, or move to a log-based broker and keep Postgres for state.

### Why at-least-once and not exactly-once

Exactly-once delivery over HTTP isn't possible. Suppose the receiver processes a request, and then the connection drops before the 200 arrives. The sender can't tell that apart from a request that never landed, so it has to choose between retrying (and maybe duplicating) or not retrying (and maybe losing the event). hookshot always retries, so delivery is **at-least-once**. That makes the receiver responsible for **effectively-once processing**, by deduping on the `Idempotency-Key` header, which stays the same across every retry of an event. The test receiver ([`internal/receiver`](internal/receiver/receiver.go)) does exactly that, and the chaos test counts the duplicates it absorbs.

Duplicates can come from:
- a timeout after the receiver already processed the request (the receiver was slow, not down);
- a worker that crashed after the POST but before recording the result;
- a worker that stalled past its lease, so the job was handed to someone else. The stalled worker's late result is rejected by the lease token check (`ErrLeaseLost`), but its POST already went out.

### Backoff

After failed attempt *n*, the delay is drawn uniformly from `[c/2, c]`, where `c = min(BACKOFF_MAX, BACKOFF_BASE × 2^(n-1))`. This is "equal jitter". The jitter keeps a burst of failures (an endpoint that was down for a minute) from coming back as a synchronized wave of retries. Keeping the lower half fixed means the delay still grows with each attempt, which "full jitter" doesn't guarantee. With the defaults (1s base, 1h cap, 12 attempts), the 11 waits add up to between 17 and 34 minutes before a delivery is dead-lettered. Raise `MAX_ATTEMPTS` to keep retrying for longer: each extra attempt adds up to an hour once the cap is reached. All non-2xx responses are retried, including redirects, which are deliberately not followed (following one would send the signed payload to a URL nobody registered).

**`Retry-After`.** When a 429 or 503 response carries `Retry-After`, in either the delay-seconds (`120`) or HTTP-date (`Wed, 21 Oct 2026 07:28:00 GMT`) form, hookshot waits that long instead of using its own backoff. A date in the past means "retry now". The wait is clamped to `BACKOFF_MAX`, so one header can't park a delivery for a day. Each attempt in the log records the raw header (`retry_after`) and the delay actually honored after clamping (`retry_after_ms`). An unparseable header is recorded and ignored, and the normal backoff applies. On any other status the header is ignored. A server-supplied delay still spends an attempt, so a receiver that keeps answering 429 is dead-lettered after `MAX_ATTEMPTS` like any other failure.

### Leases instead of long transactions

One option is to hold the row lock (an open transaction) for the whole HTTP call. That would make crash recovery automatic, but it ties up a database connection for up to `ATTEMPT_TIMEOUT` per in-flight delivery. hookshot commits the claim right away and protects the job with a lease (`LEASE`, which must be longer than `ATTEMPT_TIMEOUT`). The cost is that recovering from a crash takes up to one lease period rather than happening instantly.

### Waking idle workers: LISTEN/NOTIFY with a polling fallback

The first version had every idle worker poll the queue every 100ms. With 32 workers that's ~320 claim queries a second, around 410 committed transactions a second and 12% of a core on an idle Postgres, and a fresh event still waited for whichever worker polled next. Now ([`internal/worker/wake.go`](internal/worker/wake.go), [`internal/store/notify.go`](internal/store/notify.go)):

- **Idle workers block on a token**, not a timer. One token wakes one worker. A worker that claims a job passes the token on, because there may be more, so a burst ramps the pool up one claim at a time and the first worker that finds nothing ends the chain. A single event doesn't stampede 32 workers into 32 claim queries.
- **Tokens come from `NOTIFY`** on a per-schema channel (`hookshot:public`), so every process sharing the queue hears it. Enqueue, replay, and the reaper's requeues send "work is claimable now". A scheduled retry, or a circuit breaker opening, sends the time the work *becomes* claimable, and each listener arms a timer for it, so retries still fire on time without anyone polling.
- **Due times are in the database's clock.** Claims compare `next_attempt_at` with Postgres's `now()`, so each notification also carries Postgres's clock at send time, and the listener shifts the due time by the observed offset. Before I added this, a test failed intermittently: the Docker VM's clock lagged the host by a few ms, a retry timer fired "on time", the claim found nothing, and the delivery waited for the fallback poll.
- **`NOTIFY` is sent outside the enqueue transaction**, by one coalescing goroutine per process. Postgres serializes the commits of every transaction that notifies, so a `NOTIFY` inside each enqueue would put a global lock on the hot path. Instead, one statement goes out per burst, carrying every wakeup requested since the last one.
- **The poll stays, as a fallback.** Notifications can be lost: the process can crash between commit and `NOTIFY`, the listener connection can drop. So each process still wakes one worker every `FALLBACK_POLL_INTERVAL` (1s) while listening, and every `POLL_INTERVAL` (100ms) while it isn't. A lost notification delays a delivery by up to a second. It can't strand it.
- **Reconnection.** The `LISTEN` connection is taken out of the pool, pinged after 30s of quiet so a dead TCP connection gets noticed, and reconnected with backoff (100ms up to 5s). Each (re)connect wakes a worker to pick up anything that arrived while it was down. `hookshot_listener_connected` and `hookshot_listener_reconnects_total` show its state.

### Per-endpoint concurrency and the circuit breaker

- Each endpoint has `max_concurrency` (default 4), so one slow customer can't take over the worker pool. The limit is **strict across processes**. The slot is taken with `UPDATE ... WHERE in_flight < max_concurrency`, and Postgres re-checks that condition against the latest committed row before applying it. A test fires 20 concurrent claims at an endpoint with limit 3 and asserts that exactly 3 succeed.
- After `BREAKER_THRESHOLD` consecutive failures, an endpoint is skipped for `BREAKER_COOLDOWN`. Its deliveries stay pending; they aren't spent. After the cooldown, traffic resumes. One more failure re-opens the circuit immediately, and a success resets it. This is simpler than a strict single-probe half-open state, but it does the same job.

### Three problems the load test found

The first version capped out far below what the hardware could do. Each fix is its own commit, and I think they're the most interesting part of the project:

1. **Lock held across round trips.** Claim and Complete were 3-statement transactions. Every delivery to an endpoint touches that endpoint's counter row, so the row lock was held across several client round trips, and deliveries to one endpoint maxed out around **370/s**. Rewriting each operation as a single statement with data-modifying CTEs means the lock is only held while Postgres executes the statement.
2. **MultiXact contention from a foreign key.** Intake then stalled around **690 events/s**, with Postgres at about 7 cores and every backend waiting on `MultiXactMemberSLRU`. Each `INSERT INTO deliveries` takes a foreign-key share lock on its `endpoints` row, and that same row was being updated on every claim and completion. Postgres tracks overlapping lockers of a row that is also being updated as MultiXacts, which turned into a hot spot. The mutable counters moved to their own `endpoint_state` table, so the row the foreign key points at is never updated.
3. **The planner sorted the whole backlog on every claim.** A longer benchmark run collapsed to **737 deliveries/s**, with a p50 latency of 4 minutes. `EXPLAIN` showed why: a `(status)` index I'd added for the queue-depth metric let the planner fetch every pending row and sort them to find the oldest. That's cheap when the queue is empty, and the plan was chosen then, but it costs O(backlog) per claim. So a backlog made each claim slower, and slower claims made the backlog grow. Removing that index leaves the `next_attempt_at`-ordered partial index as the only way to reach pending rows, so a claim walks it in order and stops at the first eligible row. I also set more aggressive autovacuum on the queue table and a low fillfactor on the hot `endpoint_state` rows.

## Failure modes handled

| Failure | What happens | Proven by |
|---|---|---|
| Receiver returns 5xx, 4xx, or 3xx | Retried with jittered backoff; dead-lettered after `MAX_ATTEMPTS`; replayable | `TestRetriesUntilSuccess`, `TestDeadLettersAfterMaxAttempts`, `TestRedirectIsNotFollowed` |
| Receiver returns 429 or 503 with `Retry-After` | Waits as asked (seconds or HTTP-date), clamped to `BACKOFF_MAX`; header and honored delay recorded in the attempt log | `TestRetryAfterSecondsIsHonoredAndLogged`, `TestRetryAfterDateIsClampedToMaxBackoff`, `TestParseRetryAfter` |
| Receiver hangs | Per-attempt timeout; counted as a failure | `TestTimeoutIsAFailure`, chaos test stalls |
| Receiver processed the request but the ack was lost | Redelivered with the same `Idempotency-Key`; receiver dedupes | chaos test (`duplicates_absorbed`) |
| Worker process killed mid-delivery (`kill -9`) | Lease expires, reaper requeues, another worker delivers | chaos test (SIGKILL twice) |
| Worker stalls past its lease, then reports | Late result rejected by the lease token; the new owner's result stands | `TestExpiredLeaseIsReclaimedAndStaleResultRejected` |
| Crash on the very last attempt | Reaper dead-letters it instead of retrying forever | `TestReapDeadLettersWhenOutOfAttempts` |
| Endpoint keeps failing | Circuit opens; its deliveries wait instead of burning attempts | `TestCircuitBreakerOpensAndResets` |
| One slow endpoint | Capped at `max_concurrency` slots; other endpoints keep flowing | `TestPerEndpointConcurrencyLimitIsStrict` |
| Wakeup notification lost (crash before `NOTIFY`, dropped listener) | Fallback poll claims the work within `FALLBACK_POLL_INTERVAL` | `TestFallbackPollDeliversWhenNotificationsAreLost` |
| `LISTEN` connection killed | Polls every `POLL_INTERVAL` while down; reconnects with backoff, then wakes a worker to catch up | `TestListenerReconnectsAfterConnectionLoss` |
| Producer retries a POST | Unique idempotency key: original event returned, nothing re-enqueued | `TestEnqueueIsIdempotent`, `TestEventLifecycle` |
| Deploy / SIGTERM | Readiness fails, HTTP drains, in-flight attempts finish and are recorded | `TestGracefulShutdownDrainsInFlight`, chaos test (clean exit on SIGTERM) |
| Several instances start at once | Migrations serialized with an advisory lock | `store.Migrate` |
| Replayed / forged webhook | HMAC over `timestamp.body`; receivers reject old timestamps | `internal/signing` tests |

## Results

All numbers are from real runs on one machine on 2026-12-19:

- **Hardware:** Apple M4 Pro (14 cores), 24 GB RAM, macOS.
- **Setup:** Docker Desktop 28.4 VM with 14 CPUs and 7.65 GiB. Postgres 17, hookshot, and the receiver all run in the compose stack. k6 runs on the host and goes through Docker's port forwarding.
- **Caveat:** these are laptop numbers, with the database, the service, the receiver, and the load generator all competing for the same CPUs. Read them as relative behavior, not as a capacity plan.

### Chaos test (`test/chaos`)

- **Workload:** 2,000 events.
- **Receiver:** fails 30% of requests with a 500, and 5% of requests are processed but the ack stalls 1.5s, past the 500ms attempt timeout.
- **Workers:** real `hookshot` processes (race-enabled build), 16 workers each, with a 2s lease.
- **Phase 1:** process A runs alone and is `SIGKILL`ed at 25% progress, so every in-flight delivery is orphaned.
- **Phase 2:** processes B and C share the queue, and B is `SIGKILL`ed at 60%.
- **Phase 3:** C and a restarted B finish the run, then both get SIGTERM and must exit cleanly.

Three consecutive runs:

| Run | In flight at kill A / kill B | Received | Processed exactly once | Duplicates absorbed by receiver | Injected 500s | Crashed attempts recovered | Lost | Dead | Time |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 16 / 29 | 3,025 | **2,000 / 2,000** | 114 | 911 | 24 | **0** | 0 | 5.1s |
| 2 | 16 / 32 | 2,954 | **2,000 / 2,000** | 107 | 847 | 24 | **0** | 0 | 6.0s |
| 3 | 15 / 31 | 2,996 | **2,000 / 2,000** | 97 | 899 | 22 | **0** | 0 | 4.6s |

After each run the test asserts all of the following:
- every one of the 2,000 idempotency keys was processed by the receiver;
- no delivery is dead, pending, or stuck in flight;
- every endpoint concurrency slot was given back (no slot leak);
- no request had a bad signature;
- both surviving processes exited 0 on SIGTERM.

The duplicates are at-least-once delivery working as designed: stalled acks and killed workers cause resends, and the receiver's idempotency check absorbs them.

### Load test (`loadtest/`)

- **Load:** k6 `constant-arrival-rate` POSTing to `/v1/events`, 60s per step, with a unique `Idempotency-Key` per request.
- **Receiver:** always returns 200 immediately.
- **hookshot:** `WORKERS=64`, endpoint `max_concurrency=64`.
- **API latency** comes from k6. **Delivery latency** is enqueue to 2xx at the receiver, computed in Postgres from `completed_at - created_at` over every delivery in the step. **Throughput** is deliveries divided by the time from the first enqueue to the last completion.
- No request failed in any step.
- The 1-endpoint rows were re-run after the LISTEN/NOTIFY change (one fresh stack, steps run in order). The 4-endpoint rows are from before it and weren't re-run.
- These are single runs. Delivery p99 in particular varies a lot from run to run on this machine: across 18 repeated runs of the 500/s step it ranged from 2.7 ms to 891 ms. See the repeated-run comparison below.

| Step | API p50 | API p99 | Deliveries | Delivery throughput | Delivery p50 | Delivery p99 |
|---|---|---|---|---|---|---|
| 1 endpoint, 500 events/s | 0.69 ms | 6.0 ms | 30,001 | **500/s** (keeps up) | 0.9 ms | 15.0 ms |
| 1 endpoint, 1,000 events/s | 0.55 ms | 5.9 ms | 60,001 | **1,000/s** (keeps up) | 0.7 ms | 66.4 ms |
| 1 endpoint, 2,000 events/s | 0.92 ms | 17.7 ms | 119,917 | **1,433/s** (saturated) | 17.1 s | 23.7 s |
| 4 endpoints, 500 events/s (2,000 deliveries/s) *(before LISTEN/NOTIFY)* | 0.66 ms | 8.2 ms | 120,004 | **1,998/s** (keeps up) | 2.4 ms | 106 ms |
| 4 endpoints, 1,000 events/s (4,000 deliveries/s) *(before LISTEN/NOTIFY)* | 1.33 ms | 1.33 s | 234,664 | **2,734/s** (saturated) | 16.4 s | 25.8 s |

**Before/after LISTEN/NOTIFY under load.** My first comparison was one run each: the previous commit and then this one, through the same steps on the same machine.

| Step | Delivery p50 before → after | Delivery p99 before → after | Throughput before → after |
|---|---|---|---|
| 1 endpoint, 500 events/s | 2.2 ms → 0.9 ms | 6.6 ms → 15.0 ms | 500/s → 500/s |
| 1 endpoint, 1,000 events/s | 1.4 ms → 0.7 ms | 61.0 ms → 66.4 ms | 1,000/s → 1,000/s |
| 1 endpoint, 2,000 events/s (after the steps above) | | | 1,499/s → 1,433/s |
| 1 endpoint, 2,000 events/s (fresh stack) | | | 1,300/s → 1,310/s |

Saturated throughput didn't change measurably. The two 2,000/s pairs moved in opposite directions by much less than the spread between runs of the same code, which was 1,300 to 1,499/s (about 15%). The 500/s p99 looked like a regression (6.6 → 15 ms), so I re-ran that step many times.

**The 500/s p99 "regression" was noise.** I re-ran the 1-endpoint, 500 events/s step 18 times: 9 runs on `7f4e4da` (before) and 9 on the LISTEN/NOTIFY code (after), in alternating order (A B B A ...) so that drift over the session hits both sides equally.
- **Stack:** a fresh compose stack for every run, with only Postgres, hookshot, and the receiver. `WORKERS=64`, `max_concurrency=64`, and the receiver never fails.
- **Duration:** 60s per run, 30,000 deliveries each.
- **Hardware:** same as above. Apple M4 Pro (14 cores), 24 GB RAM, and a Docker Desktop 28.4 VM with 14 CPUs and 7.65 GiB.
- **CPU:** container CPU comes from Docker's cumulative per-container counters, averaged over the k6 window. 100% is one core.

| Delivery latency (9 runs each) | Before: median (range) | After: median (range) | Mann-Whitney U, two-sided p |
|---|---|---|---|
| p50 | 2.17 ms (2.07 to 2.24) | **0.86 ms** (0.84 to 0.91) | < 0.001 |
| p95 | 4.67 ms (4.54 to 6.75) | **1.19 ms** (1.08 to 268) | 0.048 |
| p99 | 7.9 ms (6.8 to 53) | 5.1 ms (2.7 to 891) | 0.22 (no difference) |
| p99.9 | 27 ms (15 to 325) | 27 ms (11 to 1,076) | 0.93 |
| max | 75 ms (50 to 530) | 86 ms (33 to 1,247) | 0.93 |
| Postgres CPU | 39% (36 to 45) | 40% (38 to 50) | 0.54 |
| hookshot CPU | 19.9% (18.8 to 20.7) | 20.8% (20.0 to 21.7) | 0.007 |

The p99 swings by more than 100x between runs of the *same* code: 2.7 to 891 ms after, and 6.8 to 53 ms before. A single run can land anywhere in that range, so the original 6.6 vs 15 ms pair says nothing about the change.

The tail comes from stalls that hit both versions. In the bad runs, deliveries stop for 0.3 to 1.2 s while the API keeps accepting events. During one of these stalls (on the old code), Postgres logged dozens of claim and complete statements taking 100 to 340 ms, all `waiting for ShareLock on transaction`. Every claim and every completion for an endpoint updates that endpoint's single `endpoint_state` row. A transaction holds that row lock until its commit is flushed to WAL, so one slow flush on Docker Desktop's virtual disk makes every worker queue behind it. The smaller blips every ~10s come from the same source.

To confirm this, I repeated the comparison with `synchronous_commit=off`. That is a diagnostic only, not a recommended setting: commits stop waiting for the WAL flush, so a slow flush no longer holds the row lock. Each version ran 4 times, alternating as before:

| Delivery latency (4 runs each, `synchronous_commit=off`) | Before: median (range) | After: median (range) | Mann-Whitney U, two-sided p |
|---|---|---|---|
| p50 | 1.94 ms (1.65 to 2.06) | **0.68 ms** (0.64 to 0.88) | 0.029 |
| p95 | 4.47 ms (4.37 to 4.51) | **1.35 ms** (1.18 to 1.49) | 0.029 |
| p99 | 6.41 ms (6.38 to 6.47) | **2.23 ms** (1.76 to 2.62) | 0.029 |
| p99.9 | 9.5 ms (8.6 to 9.8) | 5.8 ms (3.4 to 9.0) | 0.057 |
| max | 15.8 ms (13.6 to 52) | 14.9 ms (5.1 to 22.5) | 0.69 |

With the flush stalls removed, no lock waits or slow statements were logged. The run-to-run spread collapses, and LISTEN/NOTIFY is faster at every percentile through p99. The p = 0.029 is the smallest value possible with 4 runs per side: every "after" run beat every "before" run. The old code's p99 sits at ~6.4 ms, which is what 64 workers each polling every 50 to 100ms gives you. The new code's p99 is set by the wake round trip instead.

The conclusion is that there is no latency regression. LISTEN/NOTIFY lowered delivery p50 to p99 at 500/s. The tail beyond p99 on this setup is set by commit-flush stalls in the Docker VM, which hit the old code just as hard. hookshot uses slightly more CPU (about 1 point of one core, 20.8% vs 19.9%). This is consistent with the wake handoffs, and Postgres CPU is unchanged.

The single hot `endpoint_state` row is a real weakness, though: it turns one slow commit into a stall for the whole endpoint. "What I'd do next" lists ways to take it off the hot path.

### Idle cost and idle-to-delivery latency (`loadtest/idle.sh`)

This is the case LISTEN/NOTIFY is for: no traffic, then the occasional event.
- **Idle load:** 30s with no traffic at all, measured inside the Postgres container. Committed transactions per second come from `pg_stat_database`, and CPU from the container's cgroup `cpu.stat`.
- **Latency:** 60 events, one every 0.5s, so each one arrives to idle workers. Measured enqueue to 2xx at the receiver, in Postgres.
- **Setup:** compose stack with only Postgres, hookshot, and the receiver (which never fails). Same machine as above. "Before" is the previous commit, where every idle worker polled every 50 to 100ms.

| Workers | Version | Idle commits/s | Idle Postgres CPU | Delivery p50 | p90 | p99 | max |
|---|---|---|---|---|---|---|---|
| 32 (default) | before, run 1 | 411 | 12.4% | 6.6 ms | 10.4 ms | 12.3 ms | 12.4 ms |
| 32 (default) | before, run 2 | 421 | 13.5% | 5.6 ms | 10.0 ms | 15.5 ms | 17.3 ms |
| 32 (default) | **after**, run 1 | **2.8** | **0.96%** | 5.9 ms | 7.2 ms | 10.0 ms | 10.6 ms |
| 32 (default) | **after**, run 2 | **5.3** | **1.1%** | 5.3 ms | 6.4 ms | 7.5 ms | 7.6 ms |
| 4 | before | 53 | 4.0% | 16.5 ms | 35.2 ms | 54.9 ms | 56.6 ms |
| 4 | **after** | **3.2** | **1.5%** | **5.8 ms** | 7.3 ms | 11.5 ms | 11.7 ms |

- **Idle database load dropped about 100x**, from ~415 to 3 to 5 commits a second, and from 12 to 13% of a core to about 1%. What's left is the fallback poll (one claim per second per process), the reaper, and the queue-depth metric. It no longer grows with `WORKERS`.
- **Idle-to-delivery latency improved less than I expected with 32 workers.** With 32 staggered pollers, one of them polled every ~2 to 3ms anyway, so the p50 barely moved (5.6 to 6.6 ms → 5.3 to 5.9 ms). What did shrink was the tail (p99 12 to 15 ms → 7.5 to 10 ms). The floor of ~5ms is mostly the HTTP round trip to the receiver plus recording the result, through Docker's network. With fewer workers, polling's latency shows: at 4 workers the p50 went from 16.5 ms to 5.8 ms and the p99 from 55 ms to 11.5 ms. Now latency doesn't depend on the worker count.

What the numbers show:

- **Intake stays fast while delivery saturates.** At 2,000 events/s, publishing still has sub-millisecond p50 latency. Events are durable in Postgres right away, and the backlog drains once the burst ends. Backpressure here comes from queue depth (graphed in Grafana), not from rejected requests.
- **A single endpoint tops out around 1.3k to 1.5k deliveries/s.** Every claim and completion for an endpoint updates its one `endpoint_state` row (the slot counter and breaker), so those updates are serialized. Spreading the same load over 4 endpoints nearly doubles total throughput, which confirms the per-endpoint row is the limit and the worker pool isn't. For webhooks this is usually fine, since few receivers can absorb more than 1,000 requests/s anyway. "What I'd do next" lists ways to lift it.
- **The total ceiling is somewhere around 2.7k to 3.7k deliveries/s on this setup, and it varies from run to run.** The 60s step above saturated at 2,734/s. A shorter 30s exploratory run at the same rate reached 3,712/s, and a later 25s burst kept up with 4,000/s. The table state seems to matter: how many rows have built up and when autovacuum last ran. I haven't profiled the aggregate limit carefully. In spot checks Postgres was always the busiest container, using several cores, and each delivery costs two write statements.

To reproduce, see [Load test](#load-test) below. Each step's raw k6 summary is written to `loadtest/results/`.

## Running it

Requirements: Docker. For development: Go 1.26+, and optionally [k6](https://k6.io) and golangci-lint.

```sh
docker compose up --build
```

| Service | URL |
|---|---|
| hookshot API + `/metrics` | http://localhost:8080 |
| Flaky receiver (30% 500s, 5% stalls) | http://localhost:9000/stats |
| Prometheus | http://localhost:9090 |
| Grafana (dashboard "hookshot", anonymous) | http://localhost:3000 |

Try it:

```sh
# Register the flaky receiver as an endpoint (the response includes its signing secret)
curl -s -XPOST localhost:8080/v1/endpoints \
  -d '{"url":"http://receiver:9000/hook","max_concurrency":8}'

# Publish an event; repeat the same command to see idempotency (200 instead of 202)
curl -s -XPOST localhost:8080/v1/events -H 'Idempotency-Key: order-1001' \
  -d '{"type":"order.created","payload":{"order_id":1001,"total_cents":4999}}'

# Watch it get retried until it lands
curl -s localhost:8080/v1/deliveries/1

# Re-send a finished delivery
curl -s -XPOST localhost:8080/v1/deliveries/1/replay
```

### API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/v1/endpoints` | `{url, secret?, event_types?, max_concurrency?}`. If `secret` is omitted, one is generated and returned once. Empty `event_types` means all types. |
| `POST` | `/v1/events` | `Idempotency-Key` header required. `{type, payload}`. 202 when created, 200 for a duplicate key (original returned). |
| `GET` | `/v1/deliveries/{id}` | Status, attempt count, next attempt time, last error, full attempt log (including any `Retry-After` the receiver sent and the delay honored). |
| `POST` | `/v1/deliveries/{id}/replay` | Only for `succeeded` or `dead`; 409 otherwise. Resets the attempt budget. |
| `GET` | `/healthz`, `/readyz`, `/metrics` | Liveness; readiness (DB ping, fails while draining); Prometheus. |

If `API_KEY` is set, `/v1/*` requires `Authorization: Bearer <key>`.

### Verifying signatures (receiver side)

`Hookshot-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Recompute the MAC over the raw body, compare in constant time, and reject timestamps more than a few minutes old. [`signing.Verify`](internal/signing/signing.go) does this in Go.

### Configuration

| Env var | Default | |
|---|---|---|
| `DATABASE_URL` | `postgres://hookshot:hookshot@localhost:5432/hookshot?sslmode=disable` | |
| `ADDR` | `:8080` | |
| `API_KEY` | empty (auth off) | |
| `WORKERS` | 32 | worker goroutines per process |
| `ATTEMPT_TIMEOUT` | 10s | per HTTP attempt |
| `LEASE` | 60s | must exceed `ATTEMPT_TIMEOUT` |
| `MAX_ATTEMPTS` | 12 | then dead |
| `BACKOFF_BASE` / `BACKOFF_MAX` | 1s / 1h | |
| `BREAKER_THRESHOLD` / `BREAKER_COOLDOWN` | 10 / 30s | |
| `LISTEN_NOTIFY` | true | wake idle workers with Postgres LISTEN/NOTIFY |
| `FALLBACK_POLL_INTERVAL` | 1s | idle poll per process while notifications work |
| `POLL_INTERVAL` | 100ms | idle poll per process while they don't (disabled, or reconnecting) |
| `REAP_INTERVAL` | 5s | |
| `SHUTDOWN_GRACE` | 30s | max drain time on SIGTERM |
| `LOG_LEVEL` | info | |

### Tests

```sh
docker compose up -d postgres
make test   # go test -race ./... with DATABASE_URL set: unit, integration, chaos
make lint   # golangci-lint
```

Without `DATABASE_URL`, the Postgres-backed tests skip themselves and only unit tests run. Each integration test gets its own freshly migrated schema, so test packages can run in parallel against one database. CI runs lint, the full race-enabled suite against a Postgres service container, and a Docker image build.

### Load test

```sh
RECEIVER_FAIL_RATE=0 RECEIVER_STALL_RATE=0 WORKERS=64 docker compose up -d --build
RATE=1000 DURATION=60s ./loadtest/run.sh
./loadtest/idle.sh   # idle DB load, then 60 events at 2/s for idle-to-delivery latency
```

## Layout

```
cmd/hookshot        server: API + worker pool + reaper in one binary
cmd/receiver        flaky test receiver (compose / load test)
internal/store      Postgres: schema, migrations, queue (claim/complete/reap)
internal/worker     worker pool, HTTP delivery, backoff
internal/api        HTTP handlers
internal/signing    HMAC signatures
internal/receiver   deduping, fault-injecting receiver
internal/metrics    Prometheus metrics
test/chaos          SIGKILL chaos test against the real binary
loadtest            k6 script + runner
deploy              Prometheus config, Grafana provisioning + dashboard
```

## Not done / what I'd do next

- **Retention.** Succeeded deliveries and attempt logs are kept forever. A real deployment needs a cleanup job, or time-partitioned tables.
- **Per-endpoint throughput ceiling.** Every claim and completion for an endpoint updates that endpoint's `endpoint_state` row, which caps a single endpoint at roughly 1.3k to 1.5k deliveries/s here. It also makes the delivery tail depend on commit latency: one slow WAL flush while a transaction holds that row stalls every claim and completion for the endpoint (see the repeated-run comparison in Results). Sharding the slot counter (N rows per endpoint) or keeping slots in process memory with a looser cross-process limit would raise it.
- **SSRF protection.** Endpoint URLs aren't checked against private address ranges. A multi-tenant deployment would need that.
- **Smarter retry policy.** Treat `410 Gone` as "disable this endpoint".
- No UI, no multi-tenancy, no hosted deploy (out of scope by design).

## License

MIT

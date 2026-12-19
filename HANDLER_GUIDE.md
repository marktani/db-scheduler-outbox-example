# `OutboxStepHandler` Best Practices & PR Review Guide

A practical playbook for writing and reviewing `OutboxStepHandler` implementations on top of the `outbox/` engine.

---

## 1. The 3 Invariants Every Handler Must Respect

1. **At-least-once execution:** Any handler *will* eventually run twice for the same step (network timeout after downstream commit, worker pod crash, or operator redrive). Design every step to be **idempotent or reconcilable**.
2. **Zero DB connection during network I/O:** `execute()` runs **outside** any DB transaction. Never annotate a handler class or method with `@Transactional`.
3. **Engine owns control flow:** Never implement retry loops, `Thread.sleep(...)`, backoff math, or audit logging inside a handler. Return a `StepOutcome` and let `OutboxEngine` handle scheduling, metrics, history, and DLQ.

---

## 2. HTTP Status & Failure Classification Matrix

| Downstream Signal | Return `StepOutcome` | Why |
| :--- | :--- | :--- |
| **`200` / `201` / `204`** | `Succeeded` | Operation succeeded. *(For `202 Accepted` async APIs, only return `Succeeded` if fire-and-forget is acceptable — never block-poll inside a worker thread.)* |
| **`408` Request Timeout** | `RetryableFailure` | Transient server timeout; safe to retry with backoff. |
| **`429` Too Many Requests** | `RetryableFailure` | Rate-limited; exponential backoff + equal jitter spreads load automatically. |
| **`500` / `502` / `503` / `504`** | `RetryableFailure` | Downstream deploy, overload, or transient outage. |
| **Connect / Read / Socket Timeout** (`ResourceAccessException`, `SocketTimeoutException`) | `RetryableFailure` | **Unknown outcome!** Downstream *may* have committed before the response dropped — next attempt MUST handle idempotency/reconciliation. |
| **`409` Conflict / `412` Precondition Failed** | **Reconcile (`GET`) first!** | Ambiguous! Check downstream state via `GET`:<br>• Already applied → `Reconciled("...")`<br>• Permanent business rejection (e.g. out of stock) → `FatalAbort("...")`<br>• Not applied yet (transient race / lock) → `RetryableFailure("...")`<br>• `GET` itself fails/times out → `RetryableFailure("...")` |
| **`400` Bad Request / `422` Unprocessable Entity** | `FatalAbort` | Deterministic contract or validation error — retrying 5× won't fix a bad request. Park in DLQ immediately for fast visibility. |
| **`401` Unauthorized** | Usually `RetryableFailure` | If auth tokens auto-refresh (OAuth2 / IAM / JWT), a retry may succeed with a fresh token; if truly broken, parks in DLQ after `maxAttempts`. |
| **`403` Forbidden** | `FatalAbort` | Permanent permission/policy denial on this resource (unless tokens rotate scopes dynamically). |
| **`404` Not Found** | Context-dependent | • On `DELETE`: already gone → `Reconciled("already deleted")`!<br>• On `POST`/`PUT` missing parent: `FatalAbort` (or `RetryableFailure` only if downstream is eventually consistent and parent may appear within seconds). |
| **Uncaught `Exception` (bug / parse error)** | Engine treats as `RetryableFailure` | Explicitly catch deterministic payload/mapping bugs and return `FatalAbort` so poison messages don't waste retry cycles. |

> **Error message hygiene:** Keep `RetryableFailure` / `FatalAbort` messages concise (~500 chars max), strip auth headers/tokens/PII, and truncate huge HTML `502` gateway error pages before returning them (they are persisted in `outbox_step_history` and `outbox_dead_letters`).

---

## 3. Idempotency & Reconciliation Ladder (Pick the Highest Level Possible)

### Level 1 — Downstream supports `Idempotency-Key` (Best — mind the aggregate-lifetime rule!)
- **Safe to use `step.idempotencyKey()` (`jobType:aggregateId:stepName`)** ONLY when `(jobType, aggregateId)` runs **at most once** over an entity's lifetime (e.g. a unique `orderId` or per-execution `runId`).
- **DO NOT use `step.idempotencyKey()`** when the **same `(jobType, aggregateId)` can run multiple times** (e.g. a repeatable sync job on a mutable entity like `customerId` or long-lived `workflowId`): every job for that entity produces the exact same key, causing Run #2 to collide with Run #1 downstream! Instead, include a per-run / per-version / per-event key inside `payloadJson` (or use a unique `runId` as `aggregateId`).

### Level 2 — Naturally idempotent API (`PUT` / upsert / `DELETE`)
Repeating the same `PUT /orders/{id}/status` or `DELETE /reservations/{id}` produces the exact same end state. Treat `404` on `DELETE` as `Reconciled`.

### Level 3 — Non-idempotent `POST` without idempotency key (Read-Before-Write / Read-Before-Fail Reconciliation)
- **If downstream returns `409` on duplicates (Read-Before-Fail — see [ReserveInventoryHandler.java](src/main/java/dev/outboxtemplate/example/ReserveInventoryHandler.java)):**
  1. Call `GET` on the downstream resource to inspect actual truth.
  2. If the desired state is already present → return `new StepOutcome.Reconciled("ALREADY_APPLIED", "...")` and advance to the next step.
  3. If the desired state is absent and rejected for a permanent business rule → return `new StepOutcome.FatalAbort(...)`.
  4. If the `GET` itself fails or times out → return `new StepOutcome.RetryableFailure(...)` (never guess!).
- **If downstream silently creates duplicates instead of returning `409` (Read-Before-Write):**
  Call `GET` **before** `POST` on every attempt. If a resource for the current aggregate/version already exists (e.g., an earlier `POST` timed out after succeeding), skip `POST` and return `new StepOutcome.Reconciled("ALREADY_CREATED", "...")`.

### Level 4 — External API has NO idempotency key AND NO `GET` endpoint (e.g. raw email/SMS)
Accept that delivery is **at-least-once** (a rare read-timeout-after-send can trigger one duplicate). Document this explicitly on the handler, keep `maxAttempts` small (`2–3`), and avoid unnecessary retries.

---

## 3b. Choosing Structured `reason` Codes (`StepOutcome`)

Every `StepOutcome` carries a bounded **`reason`** code matching `[A-Z][A-Z0-9_]{0,63}` (invalid/missing values normalize to `UNSPECIFIED`; uncaught exceptions automatically record `UNCAUGHT_EXCEPTION`):

- **ALWAYS use bounded static constants** (`OUT_OF_STOCK`, `DOWNSTREAM_503`, `SKIPPED_NOT_REQUIRED`, `ALREADY_RESERVED`). **NEVER concatenate IDs, timestamps, or error text** into `reason` — `reason` is a Prometheus tag on `outbox.steps.*` counters, so unbounded values blow up metric cardinality!
- **Optional steps in linear chains:** Instead of branching inside `OutboxEngine`, return `new StepOutcome.Succeeded("SKIPPED_NOT_REQUIRED", "...")` so the step advances immediately *and* leaves a clear explanation in `outbox_step_history` for support/backoffice.
- **Keep `reason` stable for grouping:** Think of `reason` as the bucket you'll `GROUP BY` in SQL, metrics dashboards (`sum by (reason)`), and future support-vs-engineering alert routing; put human context/details in `detail`.

---

## 4. HTTP Client Configuration Rules

- **Always set explicit timeouts** on every `RestClient` / `WebClient` / `FeignClient` called by a handler:
  - Connect timeout: **~2 s**
  - Read timeout: **~5–10 s** (must stay well below `heartbeat-interval × missed-heartbeats-limit` and `shutdown-max-wait`)
  - *Why mandatory:* `db-scheduler` sends heartbeats on a background thread while a worker runs, so an HTTP call with *no read timeout* hangs a worker thread indefinitely!
- **Disable HTTP client auto-retries on `POST`/mutations:** Otherwise 3 client retries × 8 outbox attempts = 24 hidden calls and skewed latency. Let `OutboxEngine` own all retry timing.
- **Never `Thread.sleep(...)` in a handler:** Return `RetryableFailure` so the worker thread is freed immediately to serve other jobs.

---

## 5. Database Access Inside Handlers (When You Actually Need It)

- **Terminal job status updates** (`COMPLETED` / `DEAD` / `REDRIVEN`) → Put in `OutboxJobCallback` (`@Transactional`), not in the final step handler.
- **Mid-step DB read/write** (loading fresh mutable data before HTTP, or persisting a downstream external ID returned by HTTP) → Keep `execute()` non-transactional and wrap **only** the ~2 ms DB block in Spring's `TransactionTemplate` (or a separate `@Transactional` Spring bean):

```java
@Override
public StepOutcome execute(OutboxStep step) {
    // 1. Short DB read (~2 ms, connection immediately returned to HikariCP)
    OrderData data = txTemplate.execute(status -> orderRepo.loadForStep(step.aggregateId()));

    // 2. Network I/O — ZERO DB connection or transaction held!
    String trackingId = shippingApi.createShipment(data, step.idempotencyKey());

    // 3. Short DB write (~2 ms, connection immediately returned to HikariCP)
    txTemplate.executeWithoutResult(status -> orderRepo.saveTrackingId(step.aggregateId(), trackingId));

    return new StepOutcome.Succeeded();
}
```

> **Why not a private `@Transactional` helper method inside the handler?** Spring AOP proxies cannot intercept `this.helperMethod()` calls (self-invocation silently ignores `@Transactional`), AND our ArchUnit rule forbids `@Transactional` anywhere on `OutboxStepHandler` implementations.

---

## 6. Payload, Naming & Backwards-Compatibility Rules

- **Treat `jobType` and `stepName` as immutable persisted contracts:** In-flight rows in `scheduled_tasks` and parked rows in `outbox_dead_letters` store these exact strings. Never rename or delete them in place while live/dead rows could reference them.
- **Zero-downtime Expand-and-Contract deploys (rolling deploy safety):**
  - *Adding a new `jobType` or `stepName`:* **Deploy 1** ships the new `OutboxStepHandler` bean (uncalled) so 100% of pods recognize it; **Deploy 2** starts enqueueing it. (Otherwise, during a rolling deploy, an old Pod v1 can poll Pod v2's brand-new step, see `handler == null`, and `FATAL_ABORT` a healthy job into DLQ!)
  - *Removing a step:* Stop enqueueing it first → wait for `scheduled_tasks` and `outbox_dead_letters` to drain → delete the handler in a later deploy.
- **What `payloadJson` IS vs. IS NOT for (lean & additive-only):**
  - **Leave `payloadJson = "{}"` for level-triggered reconcilers** whose job is simply *"inspect the latest state right now"* (use `OutboxStep.single(aggregateId, jobType)`).
  - **DO put tiny immutable authorization/fencing keys** (e.g. `{"versionId": "v7"}` or a correlation ID, parsed into a typed Java `record` inside your handler) on multi-step execution jobs that act on a specific approved version — so Step 1 can verify `v7 == latest` (refusing to apply a stale version OR an unapproved newer draft `v8`!) and Step 2 emits the exact version that was applied.
  - **NEVER put large mutable business snapshots** (addresses, mutable statuses) in `payloadJson` — fetch mutable fields fresh from Postgres right before HTTP, and check whether the entity was cancelled/terminal before calling downstream (avoids acting on stale snapshots if a job sat in DLQ for hours/days before redrive).
  - Always annotate payload DTOs with `@JsonIgnoreProperties(ignoreUnknown = true)`.
  - Only add nullable/defaulted fields; never rename or remove fields while old jobs may still retry or be redriven.
- **No secrets, tokens, or raw PII in `payloadJson`:** It is persisted in `scheduled_tasks`, copied to `outbox_dead_letters`, and inspected by ops tooling.

---

## 7. Handler SPI Ergonomics, Concurrency Rules & Attempt Budget

- **1-step side effects (Kafka consumers, emails, webhooks):** Implement **`SimpleOutboxHandler`** (only `jobType()` + `execute()` required; defaults `stepName = "EXECUTE"` and `nextStep = Optional.empty()`). Enqueue with `OutboxStep.single(aggregateId, jobType)` (or pass optional JSON).
- **Multi-step chains:** Implement **`OutboxStepHandler`** (compiler enforces both `stepName()` and `nextStep()` so you can never accidentally omit a transition). *Tip:* define a 5-line domain sub-interface (e.g. `interface OrderStepHandler extends OutboxStepHandler`) backed by a step enum so each step handler only implements `step()` + `execute()`.
- **Same `jobType` on the same entity:** Automatically deduplicated by Postgres PK (`task_instance = jobType:aggregateId`) — at most 1 active run at a time. Once finished or parked `DEAD`, the row is deleted from `scheduled_tasks`, so future runs (e.g. `v7` → `FatalAbort` → agent fixes data to `v8` → `v8` runs and auto-`RESOLVED`s `v7`'s DLQ row) execute cleanly without manual DLQ cleanup.
- **Different `jobType`s on the same entity:** Allowed to run concurrently (e.g. `SEND_RECEIPT` runs freely alongside `ORDER_FULFILLMENT`). If two *conflicting* workflows must never overlap (e.g. `FULFILL_ORDER` vs `REFUND_ORDER`), enforce that in your **domain table status CAS** (`WHERE status = ...`) before calling `outboxStarter.enqueue(...)`.
- **Don't model multi-day async waits as one linear saga:** Split long-lived lifecycles into short-lived jobs — e.g. 1-step reconcilers (`SimpleOutboxHandler`, `payloadJson = "{}"`) reacting to external events, plus a fast linear multi-step chain (`OutboxStepHandler`, pinned to `{"versionId": "..."}`) once the system is ready to execute multiple sequential side effects.
- **Preventing "Lost Wakeup" races when multiple external events converge on one entity:**
  - **Preferred (when you already persist sub-resource/event state locally in Postgres):** Do NOT add a reconciler outbox job. Lock the parent aggregate row (`SELECT ... FOR UPDATE`), persist the event update, check readiness in SQL, and call `outboxStarter.enqueue(...)` in the same `@Transactional` — Postgres serializes concurrent events automatically.
  - **Only for stateless async reconcilers** (an outbox job that fetches external state over HTTP on every trigger): because `scheduleIfNotExists(jobType:aggregateId)` returns `false` while a job is mid-flight (`picked = true`), a second event arriving 5 ms later could be missed. Close it in your domain schema (zero changes to `outbox/`) with a tiny 2-column signal table (`eval_signals (aggregate_id PK, seq BIGINT)`) — or `MAX(id)` on an existing event table: bump `seq` in the same `@Transactional` before `enqueue(...)`, read `seenSeq` before external `GET`s, and re-check `currentSeq` afterward (loop up to ~5 passes, falling back to `RetryableFailure("RECONCILE_DIRTIED")` on sustained storms).

| `maxAttempts` *(total tries = 1 initial + N-1 retries)* | When to use |
| :--- | :--- |
| Default (`8`, `30s` base, `30m` cap) | Standard async downstream HTTP services (`30s → 1m → 2m → 4m → 8m → 16m → 30m`, ~31–62 min total retry window with Equal Jitter so routine deploys/outages self-heal without manual redrive; `FatalAbort` still parks on Attempt 1). |
| `2–3` | Fast-failing side effects where quick DLQ visibility matters more than long retry tails, or non-idempotent notifications. |

---

## 8. Handler PR Review Checklist (Copy into PR Template)

- [ ] **4 unit tests present:** happy path (`Succeeded`), transient `5xx`/timeout (`RetryableFailure`), permanent `400`/`422`/rejection (`FatalAbort`), and timeout-after-commit/`409` (`Reconciled` or idempotent `Succeeded`).
- [ ] **No `@Transactional`** on handler class or methods (short DB work uses `TransactionTemplate` / `OutboxJobCallback`).
- [ ] **No `Thread.sleep(...)`** or internal retry loops.
- [ ] **Downstream HTTP client** has explicit connect + read timeouts and no low-level retry on `POST`.
- [ ] **`payloadJson` changes** are additive/backwards-compatible and contain no secrets/PII/large blobs.
- [ ] **`jobType` / `stepName` & deploy safety:** strings were not renamed/deleted in place; brand-new handlers are deployed *before* any caller enqueues them (Expand-and-Contract).
- [ ] **Error messages & `reason` codes:** `reason` uses bounded static `UPPER_SNAKE_CASE` constants (never dynamic IDs!); `detail` is concise and sanitized (no auth tokens, no raw multi-KB HTML bodies).

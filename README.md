# `db-scheduler` Transactional Outbox Example

A **slim, production-ready, domain-agnostic** Java 21 + Spring Boot + PostgreSQL reference implementation for reliable **1-step and multi-step jobs** built on [`kagkarlsson/db-scheduler`](https://github.com/kagkarlsson/db-scheduler).

Entire reusable engine = **12 flat files in `outbox/`** + **3 Postgres tables** (`scheduled_tasks`, `outbox_dead_letters`, `outbox_step_history`).

---

## Core Mental Model (Only 3 Identifiers!)
1. **`aggregateId`** — which business entity this job belongs to (optionally rename to your domain's root aggregate ID, e.g. `orderId`, `entityId`).
2. **`jobType`** — which use case (`"ORDER_FULFILLMENT"`, `"SEND_RECEIPT"`, etc.).
3. **`stepName`** — which step in the chain (`"RESERVE_INVENTORY"`, `"CHARGE_PAYMENT"`, or automatic `"EXECUTE"` via `SimpleOutboxHandler` for 1-step jobs).

*(Postgres `task_name` and `task_instance` are 100% hidden inside `outbox/` — `task_instance` is always `jobType:aggregateId`, enforcing at most 1 active run per `(jobType, aggregateId)`!)*

---

## Lifecycle Overview

```mermaid
flowchart TD
    Caller["Domain Service (@Transactional)"] -->|"1. Save entity + enqueue()"| Starter["OutboxStarter (Propagation.MANDATORY)"]
    Starter -->|"Same ACID TX"| ST[("scheduled_tasks")]
    Starter -.->|"ENQUEUED / REDRIVEN"| HIST[("outbox_step_history")]

    ST -->|"lock-and-fetch + heartbeats"| Runtime["db-scheduler Runtime (poller, locks, crash revival)"]
    Runtime -->|"2. Invoke CustomTask (NO DB TX)"| Engine["OutboxEngine"]
    Engine -->|"3. HTTP / External I/O"| Handler["OutboxStepHandler.execute()"]

    Handler -->|"Succeeded / Reconciled"| Next{"More steps?"}
    Next -->|"Yes: ops.reschedule(nextStep)"| ST
    Next -->|"No (last step): auto-RESOLVED DLQ + ops.remove()"| Done["OutboxLifecycleCallback.onJobCompleted()"]

    Handler -->|"RetryableFailure / Exception"| Budget{"Attempts left?"}
    Budget -->|"Yes: ops.reschedule(Equal Jitter)"| ST
    Budget -->|"No (exhausted) + ops.remove()"| DLQ["OutboxDeadLetterService.parkDead()"]

    Handler -->|"FatalAbort + ops.remove()"| DLQ

    DLQ -->|"Atomic upsert + onJobDeadLettered()"| DLT[("outbox_dead_letters (DEAD)")]
    DLT -->|"4. Operator redrive() + onJobRedriven()"| Starter

    Engine -.->|"Every step outcome + reason"| HIST
    DLQ -.->|"DEAD_LETTERED / FATAL_ABORTED"| HIST

    subgraph Legend
        direction LR
        L1["Your domain code"]
        L2["Frozen outbox/ wrapper (12 files)"]
        L3["db-scheduler library"]
    end

    classDef domain fill:#dbeafe,stroke:#2563eb,color:#1e3a8a,stroke-width:2px
    classDef outbox fill:#dcfce7,stroke:#16a34a,color:#14532d,stroke-width:2px
    classDef dbsched fill:#fef3c7,stroke:#d97706,color:#78350f,stroke-width:2px

    class Caller,Handler,Done,L1 domain
    class Starter,Engine,Next,Budget,DLQ,DLT,HIST,L2 outbox
    class ST,Runtime,L3 dbsched
```

---

## Package Layout (`outbox/` — Copy-Paste As-Is!)

| File | Responsibility |
| :--- | :--- |
| `OutboxConfig.java` | Dedicated private `ObjectMapper` + `JacksonSerializer`, `TransactionAwareDataSourceProxy` client, typed `outbox.*` properties |
| `OutboxStepHandler.java` | SPI for multi-step jobs (`jobType`, `stepName`, `nextStep`, `maxAttempts`, `execute`) |
| `SimpleOutboxHandler.java` | Convenience SPI for 1-step side effects (`jobType`, `execute` only — defaults `stepName="EXECUTE"`, `nextStep=empty`) |
| `OutboxLifecycleCallback.java` | Optional SPI updating your domain row on complete / dead-letter / redrive |
| `StepPayload.java` | Lean 4-field JSON payload (`aggregateId`, `jobType`, `stepName`, `payloadJson`) |
| `StepOutcome.java` | Java 21 `sealed interface` with structured `reason` + `detail`: `Succeeded`, `Reconciled`, `RetryableFailure`, `FatalAbort` |
| `OutboxEngine.java` | `db-scheduler` `CustomTask` + step chaining + auto-`RESOLVED` + backoff/DLQ `FailureHandler` + `DeadExecutionHandler` + metrics/MDC |
| `OutboxStarter.java` | Single `@Transactional(MANDATORY)` enqueue + `afterCommit` wakeup |
| `OutboxDeadLetterService.java` | `parkDead` (upsert), `resolveActiveIfPresent`, `listActiveDead`, audited `redrive` & `discard`, `outbox.dead_letters.active` gauge |
| `OutboxQueryService.java` | Read-only ops/backoffice `status(jobType, aggregateId)`, `countActiveDeadByReason()`, and `outbox.queue.oldest_due_seconds` gauge |
| `DeadLetterRepository.java` | `JdbcClient` repository + `DeadLetter` record (`outbox_dead_letters`) |
| `StepHistoryRepository.java` | Append-only `JdbcClient` timeline + `Entry` / `Outcome` (`outbox_step_history`) |

---

## Docs
- [INTEGRATION_CHECKLIST.md](INTEGRATION_CHECKLIST.md) — production migration, ArchUnit/CODEOWNERS guardrails, Liquibase/JPA rules, and rollout ladder.
- [HANDLER_GUIDE.md](HANDLER_GUIDE.md) — HTTP status matrix, idempotency/reconciliation patterns, DB transaction hygiene, and handler PR review checklist.

## Run Locally
```bash
./gradlew test
```
Runs 9 fast unit tests + 18 integration tests against real PostgreSQL 16 via Testcontainers.

## License
Licensed under the [MIT License](LICENSE).

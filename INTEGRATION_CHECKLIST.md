# Production Integration Checklist (`db-scheduler` Outbox)

> Concrete adaptation, migration, and Day-2 operational checklist for integrating the `outbox/` package into a Spring Boot + PostgreSQL service.

---

## 1. Naming & Concept Mapping (Copy-Paste Renames)

- [ ] **(Optional) Rename `aggregateId` / `aggregate_id`** to your service's domain aggregate identifier (across `StepPayload`, `outbox_dead_letters`, `outbox_step_history`, MDC keys, and ops endpoints).
- [ ] **Rename base package** `dev.outboxtemplate.outbox` → `<company>.<service>.outbox` (keep all 12 files flat in one `outbox/` package; place domain handlers in separate feature packages like `orders/`, `notifications/` — or in package-by-layer repos, a dedicated `outboxhandler/` package alongside `rest/` & `service/`).
- [ ] **Protect `outbox/` in `.github/CODEOWNERS`** (`src/main/java/**/outbox/**  @platform-team`) and add **ArchUnit tests** enforcing:
  1. `outbox/` NEVER imports any business/domain package (use the **exact** root package `com.<company>.<service>.outbox..` rather than `..outbox..` so domain sub-packages like `service.outbox` aren't accidentally matched).
  2. No `OutboxStepHandler` (class or method) is annotated with `@Transactional` (prevents holding a DB connection/transaction across HTTP I/O).
  ```java
  @ArchTest
  static final ArchRule outboxMustStayDomainAgnostic = classes()
      .that().resideInAPackage("com.<company>.<service>.outbox..")
      .should().onlyDependOnClassesThat().resideInAnyPackage(
          "com.<company>.<service>.outbox..", "java..", "javax.sql..", "jakarta.persistence..", "org.springframework..",
          "com.github.kagkarlsson..", "com.fasterxml.jackson..", "io.micrometer..", "org.slf4j.."
      );

  @ArchTest
  static final ArchRule stepHandlerClassesMustNotBeTransactional = noClasses()
      .that().implement(OutboxStepHandler.class)
      .should().beAnnotatedWith(Transactional.class);

  @ArchTest
  static final ArchRule stepHandlerMethodsMustNotBeTransactional = noMethods()
      .that().areDeclaredInClassesThat().implement(OutboxStepHandler.class)
      .should().beAnnotatedWith(Transactional.class);
  ```
- [ ] **Document the hard scope boundary in the repo README / RFC (prevent engine creep):**
  - `outbox/` is **frozen infrastructure** strictly for **1-step reliable side effects, linear multi-step chains, and DLQ/redrive**.
  - Do **NOT** extend `outbox/` into a homegrown workflow engine (no DAG branching, parallel fan-out/join, saga compensation trees, or multi-week human-in-the-loop waits). If those requirements emerge later, adopt a dedicated durable-execution engine such as **Restate**, **Temporal**, or **DBOS**.
- [ ] **Delete `example/` package** (replace with real domain `OutboxStepHandler`s and `OutboxLifecycleCallback`s).

---

## 2. Database & Liquibase Migration Steps

- [ ] **Verify `spring.jpa.hibernate.ddl-auto` is `validate` or `none`** (Liquibase owns 100% of DDL).
- [ ] **Port tables 1–3 of `V1__init_outbox.sql` into a Liquibase changeset:**
  - `scheduled_tasks` (official `db-scheduler` Postgres DDL + `execution_time_idx`, `last_heartbeat_idx`, `priority_execution_time_idx`)
  - `outbox_dead_letters` (with partial index `idx_dead_letters_active WHERE status = 'DEAD'`)
  - `outbox_step_history` (append-only immutable timeline)
- [ ] **Keep `autovacuum` tuning on `scheduled_tasks`:**
  ```sql
  ALTER TABLE scheduled_tasks SET (
      autovacuum_vacuum_scale_factor = 0.0,
      autovacuum_vacuum_threshold = 5000,
      autovacuum_analyze_scale_factor = 0.0,
      autovacuum_analyze_threshold = 5000
  );
  ```
- [ ] **Future index changes rule:** Any index added/swapped later on a populated table MUST use `CREATE/DROP INDEX CONCURRENTLY` in its own Liquibase changeset with `runInTransaction="false"`.

---

## 3. Spring Boot, JPA & `db-scheduler` Wiring

- [ ] **Build & dependency hygiene:**
  - Add `com.github.kagkarlsson:db-scheduler-spring-boot-starter:17.3.0` (match Spring Boot 3.x vs 4.x artifact; on Boot `< 3.2`, replace `JdbcClient` with `NamedParameterJdbcTemplate`; on Java 17, replace pattern-matching `switch` with `instanceof`).
  - **Skip Flyway** if your service already uses Liquibase; **skip `spring-boot-starter-jdbc`** if already on `spring-boot-starter-data-jpa` (it includes `spring-jdbc`). If running a headless worker without `spring-boot-starter-web`, ensure `spring-boot-starter-json` is on the classpath for Jackson's `ObjectMapper`.
  - Add `com.tngtech.archunit:archunit-junit5` to `testImplementation` (if not already present).
- [ ] **Isolate existing `@SpringBootTest` suites:** Set **`db-scheduler.enabled: false`** in global `src/test/resources/application.yml`, and opt in **only** on outbox integration tests via `@SpringBootTest(properties = "db-scheduler.enabled=true")` (prevents unrelated H2/mocked tests from failing on PR 1). Run `./gradlew check` / `mvn verify` before PR 2 to catch Checkstyle/Spotless/Error Prone/`-Werror` checks early.
- [ ] **Keep dedicated private `ObjectMapper` + `JacksonSerializer` via `DbSchedulerOverrides`** (never default `JavaSerializer`, and never bind `JacksonSerializer` to Spring's app-wide `ObjectMapper` bean so global Jackson changes like `SNAKE_CASE` can't break stored payloads!).
- [ ] **Keep `transactionalSchedulerClient` wrapped in `TransactionAwareDataSourceProxy`** — and port the engine integration tests (rollback atomicity, step chaining, DLQ, CAS redrive race, JSON serialization) into `src/test/.../outbox/OutboxEngineIntegrationTest` using **tiny `@TestConfiguration` stub handlers** (keep `example/` deleted from `src/main/`, and test real business flows separately with fast unit tests + 1 WireMock E2E test per flow).
- [ ] **Auto-flush JPA inside `OutboxStarter.enqueue(...)` (Recommended in JPA services):** Inject `jakarta.persistence.EntityManager` into `OutboxStarter` and uncomment `entityManager.flush()` at the start of `enqueue(...)`. This guarantees Hibernate flushes SQL and validates DB constraints *before* JDBC inserts into `scheduled_tasks` without relying on every caller to remember `jpaRepo.saveAndFlush(...)`.
- [ ] **JPA vs. `JdbcClient` for outbox repositories in prod:**
  - `StepHistoryRepository` (pure append-only `INSERT` + `SELECT`): rewrite as a ~25-line Spring Data `JpaRepository` (`findByAggregateIdOrderByRecordedAtAscIdAsc`) to match the service's JPA style.
  - `DeadLetterRepository`: **keep on `JdbcClient`** (JPA cannot cleanly express Postgres partial-index `ON CONFLICT (aggregate_id, job_type) WHERE status = 'DEAD' DO UPDATE ... RETURNING *` or CAS-fenced `UPDATE ... RETURNING *`).
- [ ] **Configure explicit HTTP client timeouts** (connect ~`2s`, read ~`10s`) on every downstream client called from an `OutboxStepHandler`, and **disable** low-level HTTP client auto-retries on non-idempotent POSTs.
- [ ] **Tune `application.yml`:**
  - `db-scheduler.polling-strategy: lock-and-fetch`
  - `db-scheduler.threads: 5` (keep well below HikariCP `maximum-pool-size`, and verify `replicas × hikari.maximum-pool-size` fits inside your Postgres / PgBouncer connection budget!)
  - `db-scheduler.shutdown-max-wait: 25s` (fits inside K8s `30s` termination grace period)
  - `db-scheduler.immediate-execution-enabled: true` + `polling-interval: 1s`–`2s`
- [ ] **Concurrency boundary:**
  - `scheduled_tasks` PK (`task_instance = jobType:aggregateId`) guarantees at most 1 active run per `(jobType, entity)` (deduplicates double-clicks / Kafka redeliveries while letting independent job types coexist safely).
  - Cross-workflow exclusivity (e.g., forbidding Workflow B while Workflow A is `PROCESSING`) is enforced by your **domain entity's status CAS** (`WHERE status = ...`) before calling `outboxStarter.enqueue(...)`.

---

## 4. Minimum Viable Ops & Incremental Rollout

- [ ] **Add ~40-line internal ops `@RestController`** (behind internal auth; pass an **opaque non-PII user/principal ID** — never personal email — as `operatorId` and a mandatory non-blank `reason` for `redrive` / `discard`; enforce bounded `limit <= 200` + keyset pagination if >1 page, short read timeout, and a 15–30s in-memory cache on `/summary` if polled frequently by a UI):
  - `GET /internal/outbox/status?jobType=...&aggregateId=...` (backed by `OutboxQueryService.status(...)`)
  - `GET /internal/outbox/dead-letters` + `GET /internal/outbox/dead-letters/summary` (`OutboxQueryService.countActiveDeadByReason()`)
  - `GET /internal/outbox/entities/{id}/history`
  - `POST /internal/outbox/dead-letters/{id}/redrive`
  - `POST /internal/outbox/dead-letters/{id}/discard`
- [ ] **Wire alerts (all 4):**
  - **New dead letters (business-hours Slack / future CS-vs-Eng routing):** `increase(outbox_steps_dead_lettered_total[10m]) > 0` *(tagged with `job_type`, `step_name`, `reason` — slice by `reason` cleanly without leaky dynamic per-reason gauges!)*
  - **Active DLQ backlog:** `outbox_dead_letters_active > 0` *(keep DLQ at **Inbox Zero** by discarding obsolete rows; auto-`RESOLVED` closes stale rows automatically when a newer run succeeds)*
  - **Queue lag (built-in gauge — catches frozen workers / missing HTTP read timeout / stopped poller):** `outbox_queue_oldest_due_seconds > 300`
  - **High-severity page:** rapid DLQ surge, `dbscheduler_dead_executions` spike, or `hikaricp_connections_pending > 0` sustained
- [ ] **Incremental PR sequence:**
  - **PR 1 (Schema + Dependency, scheduler disabled):** Liquibase/Flyway migration + `db-scheduler` dependency + `db-scheduler.enabled: false`.
  - **PR 2 (Frozen Engine, `0%` traffic):** `outbox/` package + `CODEOWNERS` + ArchUnit tests + Postgres integration tests (stub handlers); enable `db-scheduler.enabled: true`.
  - **PR 3 (Minimum Viable Ops, `0%` traffic):** ~40-line internal ops controller + the 4 alerts above.
  - **PR 4 (First Live Traffic — Low Risk):** Wire 1 simple 1-step side effect (`SimpleOutboxHandler`, `maxAttempts = 3`, enqueued via `StepPayload.singleStep(...)`) to validate engine + DLQ + redrive live in prod.
  - **PR 5 (Multi-Step Canary):** Ship multi-step handlers uncalled first (Expand-and-Contract), then route behind a **sticky canary seam** (`0% → 1% → 10%` + instant `rolloutPercent = 0` & `db-scheduler.enabled = false` kill switches).
- [ ] **Run a 5-minute staging fire drill after PR 3/4 (before prod traffic):** Deliberately force 1 test job into `outbox_dead_letters`, confirm the Slack alert fires on `outbox_steps_dead_lettered_total`, inspect `GET /dead-letters` and `GET /history`, call `POST /redrive`, and confirm it recovers end-to-end (never test redrive for the first time at 3 AM!).

---

## 5. Additional Production Notes

- [ ] **HTTP client timeouts (MANDATORY with `db-scheduler` background heartbeats):** Because `db-scheduler` keeps sending heartbeats on a background thread while a worker thread runs, an HTTP call with *no read timeout* hangs a worker thread forever! Explicitly set connect (~`2s`) + read (~`10s`) timeouts on every `RestClient`/`WebClient`/`FeignClient` and disable low-level HTTP auto-retries on POSTs.
- [ ] **`payloadJson` schema evolution hygiene:** Keep `payloadJson` ultra-lean (IDs/immutable keys — fetch fresh domain data from Postgres inside `execute()` whenever possible). Only ever add optional/nullable fields to payload DTOs; never rename/delete fields while jobs may still be retrying or `DEAD`.
- [ ] **Check `logback-spring.xml` for MDC support:** Verify whether your log aggregator already outputs MDC keys (JSON encoder or `%X` in `PatternLayout`). Keep `MDC.put`/`remove` in `OutboxEngine` if enabled (super helpful for attributing concurrent worker HTTP-client errors); if unused flat logs, our explicit `aggregateId={} jobType={} step={}` log messages still work out of the box (optionally remove or keep MDC).
- [ ] **Wire OpenTelemetry span attributes:** Uncomment the `Span.current().setAttribute(...)` lines in `OutboxEngine` (`outbox.aggregate_id`, `outbox.job_type`, `outbox.step_name`, `outbox.attempt`) so your tracing backend slices latency & errors by step/job type alongside MDC logs.
- [ ] **`scheduled_tasks.version` column:** `db-scheduler`'s own internal optimistic-lock counter (never touch it). Any domain-specific metadata belongs strictly inside `payloadJson`, keeping `outbox_dead_letters` and `outbox_step_history` 100% domain-agnostic.
- [ ] **If a handler eventually needs a DB transaction:** NEVER annotate `OutboxStepHandler.execute()` with `@Transactional`. Instead:
  - For terminal status updates (`COMPLETED` / `DEAD` / `REDRIVEN`), use `OutboxLifecycleCallback` (which IS `@Transactional` and runs after HTTP finishes).
  - For mid-step DB reads/writes (e.g. fetching fresh state before HTTP or saving a downstream reference ID after HTTP), wrap **only** the short DB work in Spring's `TransactionTemplate` (or a separate `@Transactional` Spring bean) so the transaction commits in ~2 ms and is **never** open while the HTTP call is in flight.

---

## 6. Day-2 Operational Runbook (Copy into Your Team Runbook / Wiki)

| Operational Risk | Shield / SOP |
| :--- | :--- |
| **1. Rolling-deploy "Unregistered handler" DLQ poison pill** | **Expand-and-Contract deploys:** always deploy new `OutboxStepHandler` beans *uncalled* first (PR A), then start enqueueing in PR B once 100% of pods have the handler. Reverse when retiring a step. |
| **2. HikariCP / Postgres connection exhaustion** | Enforced by ArchUnit (no `@Transactional` on `OutboxStepHandler`), keep `db-scheduler.threads` small (`3–5`), check `replicas × hikari.maximum-pool-size` against DB/PgBouncer limits, alert on `hikaricp_connections_pending`. |
| **3. Hung worker threads (silent stall)** | Explicit connect (`2s`) + read (`5–10s`) timeouts on every HTTP client (`spring.http.clients.read-timeout` on Boot 3.4+); queue-lag alert on oldest unpicked `scheduled_tasks.execution_time > 5m` catches wedged threads immediately. |
| **4. 3 AM Bulk-Redrive Self-DDoS** | After a downstream outage with hundreds/thousands of `DEAD` rows: **canary-redrive 5–10 rows first**, verify they complete cleanly, then bulk-redrive with staggered delays (`Duration.ofMillis(i * 200)` = 5/sec) — never `Duration.ZERO` in a tight loop! |
| **5. Alert blindness & stale-state redrives** | Maintain DLQ **Inbox Zero** (`discard` cancelled rows), alert on `increase(outbox_steps_dead_lettered_total[10m]) > 0` alongside `outbox_dead_letters_active > 0`, and load **fresh entity state from Postgres** inside `execute()` (abort if entity is already cancelled/terminal). |
| **6. Holding jobs during a major outage (without dropping them)** | **Hold all jobs globally:** set `db-scheduler.enabled: false` (env/ConfigMap + rolling restart) — workers stop polling with zero retries burned, while `OutboxStarter` keeps enqueuing new work atomically into `scheduled_tasks` and `OutboxQueryService` keeps working; flip back to `true` to drain smoothly at `threads × replicas`. **Hold one downstream/step:** let only that step park safely in DLQ (~46m avg window, zero jobs dropped) and canary + staggered bulk-redrive after recovery; for an emergency `jobType`-wide push-out of already-queued rows without restarting, run `UPDATE scheduled_tasks SET execution_time = now() + interval '2 hours' WHERE task_name = 'outbox_step' AND task_instance LIKE '<JOB_TYPE>:%' AND picked = false;`. |

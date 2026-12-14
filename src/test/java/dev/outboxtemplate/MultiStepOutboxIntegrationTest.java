package dev.outboxtemplate;

import com.github.kagkarlsson.scheduler.serializer.Serializer;
import dev.outboxtemplate.example.FakeEcommerceApis;
import dev.outboxtemplate.example.OrderFulfillmentService;
import dev.outboxtemplate.example.OrderRepository;
import dev.outboxtemplate.example.OrderStatus;
import dev.outboxtemplate.example.OrderStep;
import dev.outboxtemplate.example.SendReceiptHandler;
import dev.outboxtemplate.outbox.DeadLetterRepository;
import dev.outboxtemplate.outbox.OutboxDeadLetterService;
import dev.outboxtemplate.outbox.OutboxQueryService;
import dev.outboxtemplate.outbox.OutboxStarter;
import dev.outboxtemplate.outbox.OutboxTestSupport;
import dev.outboxtemplate.outbox.SimpleOutboxHandler;
import dev.outboxtemplate.outbox.StepHistoryRepository;
import dev.outboxtemplate.outbox.StepOutcome;
import dev.outboxtemplate.outbox.StepPayload;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Import(MultiStepOutboxIntegrationTest.TestHandlersConfig.class)
class MultiStepOutboxIntegrationTest {

    static final String THROWING_JOB_TYPE = "THROWING_TEST";

    @TestConfiguration
    static class TestHandlersConfig {
        @Bean
        SimpleOutboxHandler throwingTestHandler() {
            return new SimpleOutboxHandler() {
                @Override
                public String jobType() {
                    return THROWING_JOB_TYPE;
                }

                @Override
                public int maxAttempts(int globalDefault) {
                    return 1;
                }

                @Override
                public StepOutcome execute(StepPayload payload) {
                    throw new RuntimeException("boom from uncaught handler bug");
                }
            };
        }
    }

    // Started in a static block (no @Testcontainers/@Container) so Postgres stays up until
    // Spring's shutdown hook cleanly stops db-scheduler + HikariCP, then Testcontainers Ryuk reaps it.
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    static {
        postgres.start();
    }

    @Autowired
    OrderFulfillmentService orderService;

    @Autowired
    OrderRepository orderRepository;

    @Autowired
    OutboxDeadLetterService deadLetterService;

    @Autowired
    OutboxQueryService queryService;

    @Autowired
    StepHistoryRepository historyRepository;

    @Autowired
    FakeEcommerceApis apis;

    @Autowired
    MeterRegistry meterRegistry;

    @Autowired
    Serializer dbSchedulerSerializer;

    @Autowired
    OutboxStarter outboxStarter;

    @Autowired
    TransactionTemplate transactionTemplate;

    @Autowired
    JdbcClient jdbc;

    @BeforeEach
    void cleanState() {
        jdbc.sql("TRUNCATE scheduled_tasks, outbox_dead_letters, outbox_step_history, example_orders CASCADE").update();
        apis.reset();
    }

    @Test
    void serializer_persistsCleanJsonInsteadOfJavaBinarySerialization() {
        StepPayload payload = new StepPayload("order-1", "ORDER_FULFILLMENT", "RESERVE_INVENTORY", "{\"sku\":\"BOOK-1\"}");
        byte[] serialized = dbSchedulerSerializer.serialize(payload);
        String asUtf8 = new String(serialized, StandardCharsets.UTF_8);

        assertThat(asUtf8).startsWith("{").contains("\"stepName\":\"RESERVE_INVENTORY\"").contains("\"aggregateId\":\"order-1\"");
        assertThat(dbSchedulerSerializer.deserialize(StepPayload.class, serialized)).isEqualTo(payload);
    }

    @Test
    void atomicRollback_exceptionAfterEnqueueRollsBackBothOrderRowAndScheduledTask() {
        UUID orderId = orderService.createOrder("SKU-100", 2500);

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            assertThat(orderService.startFulfillment(orderId)).isTrue();
            throw new IllegalStateException("Simulated failure after enqueue — must roll back scheduled_tasks!");
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Simulated failure after enqueue");

        assertThat(orderRepository.findStatus(orderId)).isEqualTo(OrderStatus.CREATED);
        assertThat(countScheduledTasks()).isEqualTo(0L);
        assertThat(historyRepository.findByAggregateId(orderId.toString())).isEmpty();
    }

    @Test
    void mandatoryTransaction_callingEnqueueOutsideTransactionFailsFast() {
        StepPayload payload = StepPayload.singleStep(UUID.randomUUID().toString(), SendReceiptHandler.JOB_TYPE);

        assertThatThrownBy(() -> outboxStarter.enqueue(payload))
                .isInstanceOf(IllegalTransactionStateException.class);
        assertThat(countScheduledTasks()).isEqualTo(0L);
    }

    @Test
    void happyPath_chainsAllThreeFulfillmentStepsAndRecordsImmutableTimeline() throws Exception {
        apis.seedStock("SKU-200", 5);
        UUID orderId = orderService.createOrder("SKU-200", 4900);

        assertThat(orderService.startFulfillment(orderId)).isTrue();

        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.SHIPPED, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));

        assertThat(apis.inventoryCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.paymentCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.dispatchedShipments()).containsExactly(orderId + ":SKU-200");

        List<StepHistoryRepository.Entry> timeline = historyRepository.findByAggregateId(orderId.toString());
        assertThat(timeline)
                .extracting(r -> r.stepName() + ":" + r.outcome())
                .containsExactly(
                        "RESERVE_INVENTORY:ENQUEUED",
                        "RESERVE_INVENTORY:SUCCEEDED",
                        "CHARGE_PAYMENT:SUCCEEDED",
                        "CREATE_SHIPMENT:SUCCEEDED"
                );
    }

    @Test
    void step1TimeoutAfterCommit_reconcilesOnRetryAndCompletesRemainingSteps() throws Exception {
        apis.seedStock("SKU-300", 2);
        UUID orderId = orderService.createOrder("SKU-300", 1999);
        apis.timeoutInventoryAfterReserveNext(orderId.toString(), 1);

        assertThat(orderService.startFulfillment(orderId)).isTrue();

        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.SHIPPED, Duration.ofSeconds(10));

        assertThat(apis.paymentCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.dispatchedShipments()).containsExactly(orderId + ":SKU-300");

        List<StepHistoryRepository.Entry> timeline = historyRepository.findByAggregateId(orderId.toString());
        assertThat(timeline)
                .extracting(r -> r.stepName() + ":" + r.outcome())
                .containsExactly(
                        "RESERVE_INVENTORY:ENQUEUED",
                        "RESERVE_INVENTORY:RETRYABLE_FAILURE",
                        "RESERVE_INVENTORY:RECONCILED",
                        "CHARGE_PAYMENT:SUCCEEDED",
                        "CREATE_SHIPMENT:SUCCEEDED"
                );
    }

    @Test
    void deterministicFatalAbort_outOfStockParksImmediatelyInDeadLettersWithoutWastingRetries() throws Exception {
        apis.seedStock("SKU-EMPTY", 0);
        UUID orderId = orderService.createOrder("SKU-EMPTY", 9900);

        assertThat(orderService.startFulfillment(orderId)).isTrue();

        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.FAILED, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));

        DeadLetterRepository.DeadLetter dead = deadLetterService.listActiveDead(10).get(0);
        assertThat(dead.aggregateId()).isEqualTo(orderId.toString());
        assertThat(dead.failedStep()).isEqualTo(OrderStep.RESERVE_INVENTORY.name());
        assertThat(dead.reason()).isEqualTo("OUT_OF_STOCK");
        assertThat(dead.errorMessage()).startsWith("OUT_OF_STOCK:");
        assertThat(dead.attempts()).isEqualTo(1);
        assertThat(dead.failureCount()).isEqualTo(1);
        assertThat(meterRegistry.get("outbox.dead_letters.active").gauge().value()).isEqualTo(1.0);
        assertThat(meterRegistry.get("outbox.steps.dead_lettered")
                .tag("job_type", OrderFulfillmentService.JOB_TYPE)
                .tag("step_name", OrderStep.RESERVE_INVENTORY.name())
                .tag("reason", "OUT_OF_STOCK")
                .counter().count()).isGreaterThanOrEqualTo(1.0);
        assertThat(historyRepository.findByAggregateId(orderId.toString())).last()
                .extracting(StepHistoryRepository.Entry::reason)
                .isEqualTo("OUT_OF_STOCK");

        assertThat(apis.paymentCallCount(orderId.toString())).isEqualTo(0);
        assertThat(apis.dispatchedShipments()).isEmpty();
    }

    @Test
    void paymentExhaustsRetries_parksInDeadLettersAndRedriveResumesOnlyPaymentWithoutReReservingInventory() throws Exception {
        apis.seedStock("SKU-400", 3);
        UUID orderId = orderService.createOrder("SKU-400", 3500);
        apis.failPaymentNext(orderId.toString(), 3);

        assertThat(orderService.startFulfillment(orderId)).isTrue();

        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));

        DeadLetterRepository.DeadLetter dead = deadLetterService.listActiveDead(10).get(0);
        assertThat(dead.failedStep()).isEqualTo(OrderStep.CHARGE_PAYMENT.name());
        assertThat(dead.attempts()).isEqualTo(3);
        assertThat(orderRepository.findStatus(orderId)).isEqualTo(OrderStatus.FAILED);
        assertThat(meterRegistry.get("outbox.dead_letters.active").gauge().value()).isEqualTo(1.0);

        assertThat(deadLetterService.redrive(dead.id(), "ops-user", "Payment gateway recovered", Duration.ZERO)).isPresent();
        assertThat(meterRegistry.get("outbox.dead_letters.active").gauge().value()).isEqualTo(0.0);

        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.SHIPPED, Duration.ofSeconds(10));

        assertThat(apis.inventoryCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.paymentCallCount(orderId.toString())).isEqualTo(4);
        assertThat(apis.dispatchedShipments()).containsExactly(orderId + ":SKU-400");

        List<StepHistoryRepository.Entry> timeline = historyRepository.findByAggregateId(orderId.toString());
        assertThat(timeline)
                .extracting(StepHistoryRepository.Entry::outcome)
                .containsExactly(
                        StepHistoryRepository.Outcome.ENQUEUED,
                        StepHistoryRepository.Outcome.SUCCEEDED,
                        StepHistoryRepository.Outcome.RETRYABLE_FAILURE,
                        StepHistoryRepository.Outcome.RETRYABLE_FAILURE,
                        StepHistoryRepository.Outcome.DEAD_LETTERED,
                        StepHistoryRepository.Outcome.REDRIVEN,
                        StepHistoryRepository.Outcome.SUCCEEDED,
                        StepHistoryRepository.Outcome.SUCCEEDED
                );
    }

    @Test
    void concurrentDuplicateStarters_onlyOneWinsPostgresCasAndShipsOrderOnce() throws Exception {
        apis.seedStock("SKU-500", 10);
        UUID orderId = orderService.createOrder("SKU-500", 1200);

        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch gun = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    gun.await();
                    if (orderService.startFulfillment(orderId)) {
                        winners.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await();
        gun.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        assertThat(winners.get()).isEqualTo(1);
        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.SHIPPED, Duration.ofSeconds(10));
        assertThat(apis.inventoryCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.paymentCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.dispatchedShipments()).hasSize(1);
    }

    @Test
    void singleStepIndependentReceiptJob_usesCustomMaxAttemptsAndSharesDlqWithoutCollidingWithFulfillment() throws Exception {
        apis.seedStock("SKU-600", 5);
        UUID orderId = orderService.createOrder("SKU-600", 4200);
        apis.failReceiptNext(orderId.toString(), 2);

        assertThat(orderService.startFulfillment(orderId)).isTrue();
        assertThat(orderService.enqueueReceiptNotification(orderId)).isTrue();
        // Duplicate event delivery while task is still active -> idempotent false, ZERO exception!
        assertThat(orderService.enqueueReceiptNotification(orderId)).isFalse();

        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.SHIPPED, Duration.ofSeconds(10));
        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));

        DeadLetterRepository.DeadLetter dead = deadLetterService.listActiveDead(10).get(0);
        assertThat(dead.jobType()).isEqualTo(SendReceiptHandler.JOB_TYPE);
        assertThat(dead.failedStep()).isEqualTo(SimpleOutboxHandler.DEFAULT_STEP);
        assertThat(dead.attempts()).isEqualTo(2);

        assertThat(deadLetterService.redrive(dead.id(), "ops-user", "Email provider recovered", Duration.ZERO)).isPresent();
        awaitUntil(() -> apis.receiptCallCount(orderId.toString()) == 3, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));
        assertThat(deadLetterService.listActiveDead(10)).isEmpty();
    }

    @Test
    void concurrentDoubleClickRedrive_tenThreadsOnlyOneWinsCas() throws Exception {
        apis.seedStock("SKU-700", 3);
        UUID orderId = orderService.createOrder("SKU-700", 2900);
        apis.failPaymentNext(orderId.toString(), 3);

        assertThat(orderService.startFulfillment(orderId)).isTrue();
        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        UUID deadLetterId = deadLetterService.listActiveDead(10).get(0).id();

        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch gun = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            final String operatorId = "ops-" + i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                try {
                    gun.await();
                    if (deadLetterService.redrive(deadLetterId, operatorId, "Double-click test", Duration.ZERO).isPresent()) {
                        winners.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        ready.await();
        gun.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        assertThat(winners.get()).isEqualTo(1);
        awaitUntil(() -> orderRepository.findStatus(orderId) == OrderStatus.SHIPPED, Duration.ofSeconds(10));
        assertThat(apis.inventoryCallCount(orderId.toString())).isEqualTo(1);
        assertThat(apis.paymentCallCount(orderId.toString())).isEqualTo(4);
        long redriveEntries = historyRepository.findByAggregateId(orderId.toString()).stream()
                .filter(e -> e.outcome() == StepHistoryRepository.Outcome.REDRIVEN)
                .count();
        assertThat(redriveEntries).isEqualTo(1L);
    }

    @Test
    void redriveWhileActiveTaskAlreadyExists_rollsBackAndKeepsDeadLetterDead() throws Exception {
        UUID orderId = orderService.createOrder("SKU-800", 1500);
        apis.failReceiptNext(orderId.toString(), 2);

        assertThat(orderService.enqueueReceiptNotification(orderId)).isTrue();
        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));
        UUID deadLetterId = deadLetterService.listActiveDead(10).get(0).id();

        // Schedule a fresh active task for the same (jobType, aggregateId) far enough in the future that it stays active
        StepPayload activePayload = StepPayload.singleStep(orderId.toString(), SendReceiptHandler.JOB_TYPE);
        jdbc.sql("""
                INSERT INTO scheduled_tasks (task_name, task_instance, task_data, execution_time, picked, version)
                VALUES ('outbox-job', :instance, :data, now() + interval '1 hour', false, 1)
                """)
                .param("instance", activePayload.jobType() + ":" + activePayload.aggregateId())
                .param("data", dbSchedulerSerializer.serialize(activePayload))
                .update();

        assertThatThrownBy(() -> deadLetterService.redrive(deadLetterId, "ops-1", "Retry while busy", Duration.ZERO))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("active scheduled task already exists");

        // Transaction rolled back: dead-letter remains DEAD (never silently lost!)
        assertThat(deadLetterService.listActiveDead(10)).hasSize(1);
        assertThat(deadLetterService.listActiveDead(10).get(0).id()).isEqualTo(deadLetterId);
    }

    @Test
    void discardDeadLetter_marksDiscardedAndAppendsAuditedHistoryEntry() throws Exception {
        apis.seedStock("SKU-EMPTY-2", 0);
        UUID orderId = orderService.createOrder("SKU-EMPTY-2", 9900);

        assertThat(orderService.startFulfillment(orderId)).isTrue();
        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        UUID deadLetterId = deadLetterService.listActiveDead(10).get(0).id();

        assertThat(deadLetterService.discard(deadLetterId, "ops-42", "Customer cancelled order")).isPresent();
        assertThat(deadLetterService.discard(deadLetterId, "ops-42", "Duplicate discard")).isEmpty();
        assertThat(deadLetterService.listActiveDead(10)).isEmpty();
        assertThat(meterRegistry.get("outbox.dead_letters.active").gauge().value()).isEqualTo(0.0);

        List<StepHistoryRepository.Entry> timeline = historyRepository.findByAggregateId(orderId.toString());
        assertThat(timeline).last().satisfies(last -> {
            assertThat(last.outcome()).isEqualTo(StepHistoryRepository.Outcome.DISCARDED);
            assertThat(last.actor()).isEqualTo("operator:ops-42");
            assertThat(last.errorMessage()).isEqualTo("Customer cancelled order");
        });
    }

    @Test
    void secondFailureForSameAggregateAndJobType_upsertsSingleOpenDeadLetterAndIncrementsFailureCount() {
        String aggId = UUID.randomUUID().toString();
        StepPayload step1 = new StepPayload(aggId, OrderFulfillmentService.JOB_TYPE, OrderStep.RESERVE_INVENTORY.name(), "{\"sku\":\"A\",\"amountCents\":100}");
        StepPayload step2 = new StepPayload(aggId, OrderFulfillmentService.JOB_TYPE, OrderStep.CHARGE_PAYMENT.name(), "{\"sku\":\"A\",\"amountCents\":200}");

        DeadLetterRepository.DeadLetter first =
                OutboxTestSupport.parkDead(deadLetterService, step1, "invalid reason!!", "first error", 3, "worker-1");
        assertThat(first.reason()).isEqualTo(StepOutcome.UNSPECIFIED);
        assertThat(first.failureCount()).isEqualTo(1);

        DeadLetterRepository.DeadLetter second =
                OutboxTestSupport.parkDead(deadLetterService, step2, "PAYMENT_DECLINED", "second error", 2, "worker-2");
        assertThat(second.id()).isEqualTo(first.id());
        assertThat(second.failedStep()).isEqualTo(OrderStep.CHARGE_PAYMENT.name());
        assertThat(second.reason()).isEqualTo("PAYMENT_DECLINED");
        assertThat(second.errorMessage()).isEqualTo("second error");
        assertThat(second.attempts()).isEqualTo(2);
        assertThat(second.failureCount()).isEqualTo(2);

        assertThat(deadLetterService.listActiveDead(10)).hasSize(1);
        List<StepHistoryRepository.Entry> timeline = historyRepository.findByAggregateId(aggId);
        assertThat(timeline).hasSize(2);
        assertThat(timeline).extracting(StepHistoryRepository.Entry::outcome)
                .containsExactly(StepHistoryRepository.Outcome.DEAD_LETTERED, StepHistoryRepository.Outcome.DEAD_LETTERED);
        assertThat(timeline).extracting(StepHistoryRepository.Entry::reason)
                .containsExactly(StepOutcome.UNSPECIFIED, "PAYMENT_DECLINED");
    }

    @Test
    void subsequentJobCompletion_autoResolvesOpenDeadLetterAndCrashReplayWritesNoDuplicateResolvedRow() throws Exception {
        UUID orderId = orderService.createOrder("SKU-RESOLVE", 1800);
        apis.failReceiptNext(orderId.toString(), 2);

        // 1. First job dies into DLQ
        assertThat(orderService.enqueueReceiptNotification(orderId)).isTrue();
        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));
        assertThat(meterRegistry.get("outbox.dead_letters.active").gauge().value()).isEqualTo(1.0);

        // 2. A fresh job for the SAME (aggregateId, jobType) arrives (e.g. re-emitted event) and succeeds
        assertThat(orderService.enqueueReceiptNotification(orderId)).isTrue();
        awaitUntil(() -> apis.receiptCallCount(orderId.toString()) == 3, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));

        // Open DEAD letter is auto-RESOLVED and active gauge drops back to 0
        assertThat(deadLetterService.listActiveDead(10)).isEmpty();
        assertThat(meterRegistry.get("outbox.dead_letters.active").gauge().value()).isEqualTo(0.0);
        assertThat(meterRegistry.get("outbox.dead_letters.resolved")
                .tag("job_type", SendReceiptHandler.JOB_TYPE)
                .tag("step_name", SimpleOutboxHandler.DEFAULT_STEP)
                .counter().count()).isGreaterThanOrEqualTo(1.0);

        String dlqStatus = jdbc.sql("SELECT status FROM outbox_dead_letters WHERE aggregate_id = :id")
                .param("id", orderId.toString()).query(String.class).single();
        String resolvedBy = jdbc.sql("SELECT resolved_by FROM outbox_dead_letters WHERE aggregate_id = :id")
                .param("id", orderId.toString()).query(String.class).single();
        assertThat(dlqStatus).isEqualTo("RESOLVED");
        assertThat(resolvedBy).isEqualTo("system");

        List<StepHistoryRepository.Entry> timelineBeforeReplay = historyRepository.findByAggregateId(orderId.toString());
        long resolvedRowsBefore = timelineBeforeReplay.stream()
                .filter(e -> e.outcome() == StepHistoryRepository.Outcome.RESOLVED).count();
        assertThat(resolvedRowsBefore).isEqualTo(1L);

        // 3. Simulate pod crash AFTER RESOLVED update but BEFORE ops.remove(): rerunning resolveActiveIfPresent is a pure no-op
        StepPayload replayPayload = StepPayload.singleStep(orderId.toString(), SendReceiptHandler.JOB_TYPE);
        assertThat(OutboxTestSupport.resolveActiveIfPresent(deadLetterService, replayPayload, "Crash replay")).isEmpty();
        long resolvedRowsAfter = historyRepository.findByAggregateId(orderId.toString()).stream()
                .filter(e -> e.outcome() == StepHistoryRepository.Outcome.RESOLVED).count();
        assertThat(resolvedRowsAfter).isEqualTo(1L);
    }

    @Test
    void outboxQueryService_reportsActiveJobOpenDeadLetterRecentHistoryByReasonAndOldestDueGauge() {
        UUID orderId = orderService.createOrder("SKU-QRY", 1500);
        StepPayload payload = StepPayload.singleStep(orderId.toString(), SendReceiptHandler.JOB_TYPE);

        // Seed 1 open dead letter + 1 future active task + 1 overdue unpicked task to check oldest_due_seconds
        OutboxTestSupport.parkDead(deadLetterService, payload, "EMAIL_BOUNCED", "550 rejected", 2, "worker-1");
        jdbc.sql("""
                INSERT INTO scheduled_tasks (task_name, task_instance, task_data, execution_time, picked, consecutive_failures, version)
                VALUES ('outbox-job', :instance, :data, now() + interval '1 hour', false, 2, 1)
                """)
                .param("instance", payload.jobType() + ":" + payload.aggregateId())
                .param("data", dbSchedulerSerializer.serialize(payload))
                .update();

        OutboxQueryService.JobStatus status = queryService.status(SendReceiptHandler.JOB_TYPE, orderId.toString());
        assertThat(status.activeJob()).isPresent();
        assertThat(status.activeJob().get().stepName()).isEqualTo(SimpleOutboxHandler.DEFAULT_STEP);
        assertThat(status.activeJob().get().attempt()).isEqualTo(3);
        assertThat(status.openDeadLetter()).isPresent();
        assertThat(status.openDeadLetter().get().reason()).isEqualTo("EMAIL_BOUNCED");
        assertThat(status.recentHistory()).hasSize(1);
        assertThat(queryService.countActiveDeadByReason()).containsEntry("EMAIL_BOUNCED", 1L);

        // Future task -> oldest_due_seconds is 0
        assertThat(meterRegistry.get("outbox.queue.oldest_due_seconds").gauge().value()).isEqualTo(0.0);

        // Backdate inside a rolled-back TX so MVCC hides the due row from the background poller (100% flake-free!)
        transactionTemplate.executeWithoutResult(tx -> {
            tx.setRollbackOnly();
            jdbc.sql("UPDATE scheduled_tasks SET execution_time = now() - interval '120 seconds' WHERE task_instance = :instance")
                    .param("instance", payload.jobType() + ":" + payload.aggregateId())
                    .update();
            assertThat(meterRegistry.get("outbox.queue.oldest_due_seconds").gauge().value()).isGreaterThanOrEqualTo(100.0);
        });
    }

    @Test
    void uncaughtHandlerException_recordsUncaughtExceptionReasonInDeadLetterHistoryAndMetrics() throws Exception {
        String aggId = UUID.randomUUID().toString();
        StepPayload payload = StepPayload.singleStep(aggId, THROWING_JOB_TYPE);

        transactionTemplate.executeWithoutResult(status -> assertThat(outboxStarter.enqueue(payload)).isTrue());

        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));

        DeadLetterRepository.DeadLetter dead = deadLetterService.listActiveDead(10).get(0);
        assertThat(dead.reason()).isEqualTo(StepOutcome.UNCAUGHT_EXCEPTION);
        assertThat(dead.errorMessage()).contains("boom from uncaught handler bug");
        assertThat(historyRepository.findByAggregateId(aggId)).last()
                .extracting(StepHistoryRepository.Entry::reason)
                .isEqualTo(StepOutcome.UNCAUGHT_EXCEPTION);
        assertThat(meterRegistry.get("outbox.steps.dead_lettered")
                .tag("job_type", THROWING_JOB_TYPE)
                .tag("step_name", SimpleOutboxHandler.DEFAULT_STEP)
                .tag("reason", StepOutcome.UNCAUGHT_EXCEPTION)
                .counter().count()).isGreaterThanOrEqualTo(1.0);
    }

    @Test
    void redriveAndDiscard_rejectBlankReason() {
        UUID anyId = UUID.randomUUID();
        assertThatThrownBy(() -> deadLetterService.redrive(anyId, "ops-1", "   ", Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("reason");
        assertThatThrownBy(() -> deadLetterService.discard(anyId, "ops-1", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("reason");
    }

    @Test
    void corruptNonJsonPayload_parksCleanlyInJsonbDeadLettersInsteadOfLoopingForever() throws Exception {
        UUID orderId = orderService.createOrder("SKU-900", 1000);
        StepPayload corrupt = new StepPayload(
                orderId.toString(),
                OrderFulfillmentService.JOB_TYPE,
                OrderStep.RESERVE_INVENTORY.name(),
                "<<<not-valid-json>>>"
        );

        transactionTemplate.executeWithoutResult(status -> assertThat(outboxStarter.enqueue(corrupt)).isTrue());

        awaitUntil(() -> deadLetterService.listActiveDead(10).size() == 1, Duration.ofSeconds(10));
        awaitUntil(() -> countScheduledTasks() == 0L, Duration.ofSeconds(5));

        DeadLetterRepository.DeadLetter dead = deadLetterService.listActiveDead(10).get(0);
        assertThat(dead.attempts()).isEqualTo(1);
        assertThat(dead.reason()).isEqualTo("CORRUPT_PAYLOAD");
        assertThat(dead.errorMessage()).contains("Corrupt OrderData JSON");
        assertThat(dead.payload()).contains("_rawInvalidJson").contains("<<<not-valid-json>>>");
    }

    private long countScheduledTasks() {
        return jdbc.sql("SELECT count(*) FROM scheduled_tasks").query(Long.class).single();
    }

    private static void awaitUntil(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        assertThat(condition.getAsBoolean()).as("Condition was not met within %s", timeout).isTrue();
    }
}

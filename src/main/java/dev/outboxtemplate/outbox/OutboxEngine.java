package dev.outboxtemplate.outbox;

import com.github.kagkarlsson.scheduler.task.CompletionHandler;
import com.github.kagkarlsson.scheduler.task.DeadExecutionHandler;
import com.github.kagkarlsson.scheduler.task.ExecutionComplete;
import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import com.github.kagkarlsson.scheduler.task.ExecutionOperations;
import com.github.kagkarlsson.scheduler.task.TaskDescriptor;
import com.github.kagkarlsson.scheduler.task.TaskInstance;
import com.github.kagkarlsson.scheduler.task.helper.CustomTask;
import com.github.kagkarlsson.scheduler.task.helper.Tasks;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Frozen generic outbox engine backed by db-scheduler CustomTask:
 *   - Executes OutboxStepHandler OUTSIDE any DB transaction
 *   - Chains multi-step jobs via `ops.reschedule(complete, now, payload.advanceTo(next))`
 *   - Retries transient failures with Exponential Backoff + Equal Jitter up to per-handler maxAttempts
 *   - Auto-resolves any prior open DEAD row when a subsequent job for the same (aggregateId, jobType) finishes
 *   - Parks exhausted or FatalAbort jobs permanently in `outbox_dead_letters` (never silently dropped)
 */
@Configuration(proxyBeanMethods = false)
public class OutboxEngine {

    private static final Logger log = LoggerFactory.getLogger(OutboxEngine.class);
    private static final int MAX_ERROR_MESSAGE_LENGTH = 2000;

    // Single shared task_name; task_instance = jobType:aggregateId enforces at most 1 active run per (jobType, aggregateId).
    static final TaskDescriptor<StepPayload> TASK_DESCRIPTOR =
            TaskDescriptor.of("outbox-job", StepPayload.class);

    private record HandlerKey(String jobType, String stepName) {
    }

    /** Internal signal thrown only on RetryableFailure so db-scheduler routes execution into our FailureHandler. */
    private static final class RetryableStepException extends RuntimeException {
        private final String reason;
        private final long durationMs;

        RetryableStepException(String reason, String message, long durationMs) {
            super(message);
            this.reason = StepOutcome.normalizeReason(reason);
            this.durationMs = durationMs;
        }

        RetryableStepException(String reason, String message, Throwable cause, long durationMs) {
            super(message, cause);
            this.reason = StepOutcome.normalizeReason(reason);
            this.durationMs = durationMs;
        }
    }

    private final Map<HandlerKey, OutboxStepHandler> handlerRegistry;
    private final Map<String, OutboxLifecycleCallback> callbackRegistry;
    private final OutboxConfig.Properties properties;
    private final StepHistoryRepository historyRepository;
    private final OutboxDeadLetterService deadLetterService;
    private final MeterRegistry meterRegistry;
    private final Counter deadRecoveredCounter;

    public OutboxEngine(
            List<OutboxStepHandler> handlers,
            List<OutboxLifecycleCallback> callbacks,
            OutboxConfig.Properties properties,
            StepHistoryRepository historyRepository,
            OutboxDeadLetterService deadLetterService,
            MeterRegistry meterRegistry
    ) {
        this.handlerRegistry = buildAndValidateHandlers(handlers);
        this.callbackRegistry = indexCallbacks(callbacks);
        this.properties = properties;
        this.historyRepository = historyRepository;
        this.deadLetterService = deadLetterService;
        this.meterRegistry = meterRegistry;
        this.deadRecoveredCounter = Counter.builder("outbox.executions.dead_recovered").register(meterRegistry);
    }

    /**
     * Called once at startup by Spring to register the single db-scheduler Task bean
     * that drives every 1-step and multi-step outbox job.
     */
    @Bean
    public CustomTask<StepPayload> outboxJobTask() {
        return Tasks.custom(TASK_DESCRIPTOR)
                .onFailure(this::handleRetryableFailure)
                .onDeadExecution(this::handleDeadExecution)
                .execute(this::executeStep);
    }

    private CompletionHandler<StepPayload> executeStep(TaskInstance<StepPayload> taskInstance, ExecutionContext ctx) {
        StepPayload payload = taskInstance.getData();
        int attempt = ctx.getExecution().consecutiveFailures + 1;
        String actor = ctx.getExecution().pickedBy != null ? ctx.getExecution().pickedBy : "scheduler-worker";
        long startNanos = System.nanoTime();

        MDC.put("aggregateId", payload.aggregateId());
        MDC.put("jobType", payload.jobType());
        MDC.put("stepName", payload.stepName());

        // TODO: Attach OpenTelemetry span attributes for high-cardinality querying & latency slicing:
        // Span currentSpan = Span.current();
        // currentSpan.setAttribute("outbox.aggregate_id", payload.aggregateId());
        // currentSpan.setAttribute("outbox.job_type", payload.jobType());
        // currentSpan.setAttribute("outbox.step_name", payload.stepName());
        // currentSpan.setAttribute("outbox.attempt", attempt);

        try {
            OutboxStepHandler handler = handlerRegistry.get(new HandlerKey(payload.jobType(), payload.stepName()));
            if (handler == null) {
                String err = "Unregistered handler for jobType=" + payload.jobType() + ", step=" + payload.stepName();
                deadLetterService.parkDead(payload, StepOutcome.UNREGISTERED_HANDLER, err, attempt, 0L,
                        actor, StepHistoryRepository.Outcome.FATAL_ABORTED);
                return new CompletionHandler.OnCompleteRemove<>();
            }

            StepOutcome outcome;
            try {
                // NETWORK I/O RUNS HERE — ZERO DB CONNECTION OR TRANSACTION HELD (protects HikariCP & Postgres MVCC xmin).
                outcome = invokeSafely(handler, payload, startNanos);
            } finally {
                // Record latency even on uncaught timeouts/exceptions so slow failures stay visible on dashboards.
                long elapsedMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
                Timer.builder("outbox.step.duration").tags(stepTags(payload)).register(meterRegistry)
                        .record(elapsedMs, TimeUnit.MILLISECONDS);
            }
            long durationMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();

            return switch (outcome) {
                case StepOutcome.Succeeded succeeded -> finishStep(
                        payload, handler.nextStep(), attempt, durationMs, actor,
                        StepHistoryRepository.Outcome.SUCCEEDED, succeeded.reason(), truncateError(succeeded.detail())
                );
                case StepOutcome.Reconciled reconciled -> {
                    stepCounter("outbox.steps.reconciled", payload, reconciled.reason()).increment();
                    yield finishStep(
                            payload, handler.nextStep(), attempt, durationMs, actor,
                            StepHistoryRepository.Outcome.RECONCILED, reconciled.reason(), truncateError(reconciled.detail())
                    );
                }
                case StepOutcome.FatalAbort abort -> {
                    deadLetterService.parkDead(
                            payload, abort.reason(), truncateError(abort.detail()), attempt, durationMs,
                            actor, StepHistoryRepository.Outcome.FATAL_ABORTED
                    );
                    yield new CompletionHandler.OnCompleteRemove<>();
                }
                case StepOutcome.RetryableFailure failure ->
                        throw new RetryableStepException(failure.reason(), truncateError(failure.detail()), durationMs);
            };
        } finally {
            MDC.remove("aggregateId");
            MDC.remove("jobType");
            MDC.remove("stepName");
        }
    }

    private StepOutcome invokeSafely(OutboxStepHandler handler, StepPayload payload, long startNanos) {
        try {
            StepOutcome outcome = handler.execute(payload);
            if (outcome == null) {
                long ms = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
                throw new RetryableStepException(StepOutcome.UNCAUGHT_EXCEPTION, "Handler returned null StepOutcome", ms);
            }
            return outcome;
        } catch (RetryableStepException rse) {
            throw rse;
        } catch (Exception unexpected) {
            long ms = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
            throw new RetryableStepException(
                    StepOutcome.UNCAUGHT_EXCEPTION,
                    "Uncaught exception: " + unexpected.getMessage(),
                    unexpected,
                    ms
            );
        }
    }

    private CompletionHandler<StepPayload> finishStep(
            StepPayload payload,
            Optional<String> nextStep,
            int attempt,
            long durationMs,
            String actor,
            StepHistoryRepository.Outcome outcome,
            String reason,
            String detail
    ) {
        historyRepository.append(payload, attempt, outcome, reason, durationMs, actor, detail);
        stepCounter("outbox.steps.completed", payload, reason).increment();

        if (nextStep.isPresent()) {
            // Advance step inline; db-scheduler resets consecutive_failures = 0 on Result.OK so the next step gets a fresh attempt budget.
            StepPayload nextPayload = payload.advanceTo(nextStep.get());
            return (complete, ops) -> ops.reschedule(complete, Instant.now(), nextPayload);
        }

        // Final step finished (Succeeded or Reconciled): auto-resolve any prior open DEAD row for (aggregateId, jobType).
        deadLetterService.resolveActiveIfPresent(payload, "Resolved by completion at step " + payload.stepName());

        OutboxLifecycleCallback callback = callbackRegistry.get(payload.jobType());
        if (callback != null) {
            // Intentionally NOT swallowed: if onJobCompleted throws a transient DB error, db-scheduler retries
            // the final step (which must be idempotent/reconcilable) rather than leaving domain state stuck in PROCESSING.
            callback.onJobCompleted(payload);
        }
        return new CompletionHandler.OnCompleteRemove<>();
    }

    private void handleRetryableFailure(ExecutionComplete complete, ExecutionOperations<StepPayload> ops) {
        var execution = complete.getExecution();
        StepPayload payload = (StepPayload) execution.taskInstance.getData();
        OutboxStepHandler handler = handlerRegistry.get(new HandlerKey(payload.jobType(), payload.stepName()));
        int defaultMax = Math.max(1, properties.maxAttempts());
        int maxAttempts = Math.max(1, handler != null ? handler.maxAttempts(defaultMax) : defaultMax);

        int attempt = execution.consecutiveFailures + 1;
        Throwable cause = complete.getCause().orElse(null);
        String reason = cause instanceof RetryableStepException rse ? rse.reason : StepOutcome.UNCAUGHT_EXCEPTION;
        String errorMessage = truncateError(cause != null && cause.getMessage() != null ? cause.getMessage() : "Unknown failure");
        long durationMs = cause instanceof RetryableStepException rse ? rse.durationMs : 0L;
        String actor = execution.pickedBy != null ? execution.pickedBy : "scheduler-worker";

        if (attempt >= maxAttempts) {
            // Park durably BEFORE removing from scheduled_tasks so a pod crash never loses the dead letter.
            deadLetterService.parkDead(
                    payload, reason, errorMessage, attempt, durationMs, actor, StepHistoryRepository.Outcome.DEAD_LETTERED);
            ops.remove();
            return;
        }

        Duration backoff = nextBackoff(attempt);
        historyRepository.append(payload, attempt, StepHistoryRepository.Outcome.RETRYABLE_FAILURE, reason, durationMs, actor, errorMessage);
        stepCounter("outbox.steps.retried", payload, reason).increment();

        log.warn("Step failed (aggregateId={}, jobType={}, step={}, reason={}, attempt={}/{}, nextBackoffMs={}): {}",
                payload.aggregateId(), payload.jobType(), payload.stepName(), reason, attempt, maxAttempts, backoff.toMillis(), errorMessage);
        ops.reschedule(complete, Instant.now().plus(backoff));
    }

    /**
     * Exponential backoff with Equal Jitter: capped/2 + random(0..capped/2).
     * Spreads retries across time to avoid thundering herds when a downstream recovers.
     */
    private Duration nextBackoff(int attempt) {
        long baseMs = properties.retryBaseDelay().toMillis();
        long maxMs = properties.retryMaxDelay().toMillis();
        if (baseMs <= 0 || maxMs <= 0) return Duration.ZERO;
        if (baseMs >= maxMs) return properties.retryMaxDelay();

        int shift = Math.min(Math.max(attempt - 1, 0), 30);
        long expMs;
        try {
            expMs = Math.multiplyExact(baseMs, 1L << shift);
        } catch (ArithmeticException overflow) {
            expMs = maxMs;
        }
        long cappedMs = Math.min(expMs, maxMs);
        long halfMs = cappedMs / 2;
        long jitterMs = halfMs > 0 ? ThreadLocalRandom.current().nextLong(halfMs + 1) : 0;
        return Duration.ofMillis(halfMs + jitterMs);
    }

    // Triggered when a worker pod crashes / stalls past missed-heartbeats-limit without finishing.
    private void handleDeadExecution(ExecutionComplete complete, ExecutionOperations<StepPayload> ops) {
        log.warn("Reclaiming dead execution (worker crashed / missed heartbeats): instance={}",
                complete.getExecution().taskInstance.getId());
        deadRecoveredCounter.increment();
        new DeadExecutionHandler.ReviveDeadExecution<StepPayload>().deadExecution(complete, ops);
    }

    static Map<HandlerKey, OutboxStepHandler> buildAndValidateHandlers(List<OutboxStepHandler> handlers) {
        Map<HandlerKey, OutboxStepHandler> registry = new HashMap<>();
        for (OutboxStepHandler handler : handlers) {
            HandlerKey key = new HandlerKey(handler.jobType(), handler.stepName());
            if (registry.put(key, handler) != null) {
                throw new IllegalStateException("Duplicate OutboxStepHandler registered for " + key);
            }
        }
        // Fail fast at startup on missing nextStep targets, self-loops, or multi-step cycles (A -> B -> A)
        for (OutboxStepHandler start : handlers) {
            Set<String> visited = new HashSet<>();
            OutboxStepHandler current = start;
            while (current.nextStep().isPresent()) {
                visited.add(current.stepName());
                String next = current.nextStep().get();
                if (visited.contains(next)) {
                    throw new IllegalStateException(
                            "Cycle detected in OutboxStepHandler chain for jobType=" + current.jobType()
                                    + " involving step=" + next);
                }
                OutboxStepHandler nextHandler = registry.get(new HandlerKey(current.jobType(), next));
                if (nextHandler == null) {
                    throw new IllegalStateException(
                            "Broken step chain: " + current.jobType() + ":" + current.stepName()
                                    + " points to unregistered nextStep=" + next);
                }
                current = nextHandler;
            }
        }
        return Map.copyOf(registry);
    }

    private Counter stepCounter(String metricName, StepPayload payload, String reason) {
        return Counter.builder(metricName).tags(stepTags(payload, reason)).register(meterRegistry);
    }

    static Tags stepTags(StepPayload payload) {
        // Low-cardinality tags only (never tag with aggregateId in Prometheus!).
        return Tags.of("job_type", payload.jobType(), "step_name", payload.stepName());
    }

    static Tags stepTags(StepPayload payload, String reason) {
        return Tags.of(
                "job_type", payload.jobType(),
                "step_name", payload.stepName(),
                "reason", StepOutcome.normalizeReason(reason)
        );
    }

    static String truncateError(String message) {
        if (message == null || message.length() <= MAX_ERROR_MESSAGE_LENGTH) {
            return message;
        }
        return message.substring(0, MAX_ERROR_MESSAGE_LENGTH) + "... [truncated]";
    }

    static Map<String, OutboxLifecycleCallback> indexCallbacks(List<OutboxLifecycleCallback> callbacks) {
        Map<String, OutboxLifecycleCallback> map = new HashMap<>();
        for (OutboxLifecycleCallback callback : callbacks) {
            if (map.put(callback.jobType(), callback) != null) {
                throw new IllegalStateException(
                        "Duplicate OutboxLifecycleCallback registered for jobType=" + callback.jobType());
            }
        }
        return Map.copyOf(map);
    }
}

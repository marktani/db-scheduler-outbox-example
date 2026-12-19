package dev.outboxtemplate.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Owns permanent dead-letter storage (`outbox_dead_letters`), active-backlog gauge, auto-resolution,
 * and audited operator redrive/discard.
 */
@Service
public class OutboxDeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(OutboxDeadLetterService.class);
    private static final int MAX_LIST_LIMIT = 200;

    private final DeadLetterRepository deadLetterRepository;
    private final StepHistoryRepository historyRepository;
    private final OutboxStarter outboxStarter;
    private final Map<String, OutboxJobCallback> callbacksByJobType;
    private final MeterRegistry meterRegistry;

    public OutboxDeadLetterService(
            DeadLetterRepository deadLetterRepository,
            StepHistoryRepository historyRepository,
            OutboxStarter outboxStarter,
            List<OutboxJobCallback> callbacks,
            MeterRegistry meterRegistry
    ) {
        this.deadLetterRepository = deadLetterRepository;
        this.historyRepository = historyRepository;
        this.outboxStarter = outboxStarter;
        this.callbacksByJobType = OutboxEngine.indexCallbacks(callbacks);
        this.meterRegistry = meterRegistry;

        // Single active-DLQ gauge (never dynamic per-reason gauges, which leak stale tag series in Micrometer).
        // For per-reason breakdowns, slice `outbox.steps.dead_lettered{reason}` or call OutboxQueryService.countActiveDeadByReason().
        Gauge.builder("outbox.dead_letters.active", this, OutboxDeadLetterService::safeCountActiveDead)
                .description("Active DEAD records in outbox_dead_letters awaiting operator attention")
                .register(meterRegistry);
    }

    /**
     * Upserts the single open DEAD row per {@code (aggregate_id, job_type)}, appends a history row,
     * invokes the optional domain callback, increments {@code outbox.steps.dead_lettered}, and logs at ERROR.
     */
    @Transactional
    DeadLetterRepository.DeadLetter parkDead(
            OutboxStep step,
            String reason,
            String errorMessage,
            int attempts,
            long durationMs,
            String actor,
            StepHistoryRepository.Outcome historyOutcome
    ) {
        String safeReason = StepOutcome.normalizeReason(reason);
        String safeError = OutboxEngine.truncateError(errorMessage);
        DeadLetterRepository.DeadLetter dead =
                deadLetterRepository.upsertDead(step, safeReason, safeError, attempts);

        historyRepository.append(step, attempts, historyOutcome, safeReason, durationMs, actor, safeError);

        OutboxJobCallback callback = callbacksByJobType.get(step.jobType());
        if (callback != null) {
            callback.onJobDeadLettered(step, safeError);
        }
        Counter.builder("outbox.steps.dead_lettered")
                .tags(OutboxEngine.stepTags(step, safeReason))
                .register(meterRegistry)
                .increment();

        log.error("Parked dead-letter id={} aggregateId={} jobType={} step={} reason={} attempts={} failureCount={}: {}",
                dead.id(), step.aggregateId(), step.jobType(), step.stepName(),
                safeReason, attempts, dead.failureCount(), safeError);
        return dead;
    }

    /**
     * Called when the final step of a job finishes: if an open DEAD row exists for the same
     * {@code (aggregate_id, job_type)}, atomically marks it RESOLVED so stale dead letters never linger
     * or get accidentally redriven. Crash-idempotent via {@code WHERE status = 'DEAD' RETURNING *}.
     */
    @Transactional
    Optional<DeadLetterRepository.DeadLetter> resolveActiveIfPresent(OutboxStep step, String note) {
        Optional<DeadLetterRepository.DeadLetter> resolved =
                deadLetterRepository.resolveActiveByKey(step.aggregateId(), step.jobType(), note);
        if (resolved.isEmpty()) {
            return Optional.empty();
        }

        historyRepository.append(step, 0, StepHistoryRepository.Outcome.RESOLVED,
                StepOutcome.UNSPECIFIED, 0L, "system", note);
        Counter.builder("outbox.dead_letters.resolved")
                .tags(OutboxEngine.stepTags(step))
                .register(meterRegistry)
                .increment();

        log.info("Auto-resolved dead-letter id={} aggregateId={} jobType={} on completion of step={}",
                resolved.get().id(), step.aggregateId(), step.jobType(), step.stepName());
        return resolved;
    }

    @Transactional(readOnly = true, timeout = 3)
    public List<DeadLetterRepository.DeadLetter> listActiveDead(int limit) {
        int clamped = Math.max(1, Math.min(limit, MAX_LIST_LIMIT));
        return deadLetterRepository.findActiveDead(clamped);
    }

    /**
     * Atomically marks the DEAD record REDRIVEN, reschedules ONLY the failed step,
     * appends REDRIVEN history, and invokes the optional domain callback.
     */
    @Transactional
    public Optional<DeadLetterRepository.DeadLetter> redrive(
            UUID deadLetterId,
            String operatorId,
            String reason,
            Duration staggerDelay
    ) {
        String validOperator = requireNonBlank(operatorId, "operatorId");
        String validReason = requireNonBlank(reason, "reason");
        Optional<DeadLetterRepository.DeadLetter> updated =
                deadLetterRepository.markResolved(deadLetterId, "REDRIVEN", validOperator, validReason);
        if (updated.isEmpty()) {
            return Optional.empty();
        }

        OutboxStep step = updated.get().toOutboxStep();
        Duration delay = (staggerDelay != null && !staggerDelay.isNegative()) ? staggerDelay : Duration.ZERO;
        boolean scheduled = outboxStarter.scheduleRedrive(step, Instant.now().plus(delay), validOperator, validReason);
        if (!scheduled) {
            // Roll back markResolved() so the DLQ row stays DEAD instead of silently dropping the redrive.
            throw new IllegalStateException("Cannot redrive dead-letter id=" + deadLetterId
                    + ": an active scheduled task already exists for " + step.jobType() + ":" + step.aggregateId());
        }

        OutboxJobCallback callback = callbacksByJobType.get(step.jobType());
        if (callback != null) {
            callback.onJobRedriven(step);
        }
        Counter.builder("outbox.steps.redriven")
                .tags(OutboxEngine.stepTags(step))
                .register(meterRegistry)
                .increment();

        // Omit operatorId/reason from application logs to avoid leaking PII (e.g. email); audit trail lives in DB.
        log.info("Redrove dead-letter id={} aggregateId={} jobType={} at step={}",
                deadLetterId, step.aggregateId(), step.jobType(), step.stepName());
        return updated;
    }

    /**
     * Atomically marks the DEAD record DISCARDED and appends a DISCARDED entry to step history
     * so entity timelines never end abruptly at DEAD_LETTERED.
     */
    @Transactional
    public Optional<DeadLetterRepository.DeadLetter> discard(UUID deadLetterId, String operatorId, String reason) {
        String validOperator = requireNonBlank(operatorId, "operatorId");
        String validReason = requireNonBlank(reason, "reason");
        Optional<DeadLetterRepository.DeadLetter> updated =
                deadLetterRepository.markResolved(deadLetterId, "DISCARDED", validOperator, validReason);
        if (updated.isEmpty()) {
            return Optional.empty();
        }

        OutboxStep step = updated.get().toOutboxStep();
        historyRepository.append(step, updated.get().attempts(),
                StepHistoryRepository.Outcome.DISCARDED, StepOutcome.UNSPECIFIED, 0L,
                "operator:" + validOperator, validReason);
        Counter.builder("outbox.steps.discarded")
                .tags(OutboxEngine.stepTags(step))
                .register(meterRegistry)
                .increment();
        log.info("Discarded dead-letter id={} aggregateId={} jobType={} at step={}",
                deadLetterId, step.aggregateId(), step.jobType(), step.stepName());
        return updated;
    }

    private static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be null or blank");
        }
        return value;
    }

    private double safeCountActiveDead() {
        try {
            return deadLetterRepository.countActiveDead();
        } catch (Exception ex) {
            log.warn("Failed to scrape outbox.dead_letters.active gauge: {}", ex.getMessage());
            return Double.NaN;
        }
    }
}

package dev.outboxtemplate.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Postgres persistence for {@code outbox_dead_letters}.
 *
 * <p>Intentionally uses {@link JdbcClient} even in Spring Data JPA services because JPA cannot natively
 * express Postgres partial-index {@code INSERT ... ON CONFLICT (...) WHERE status = 'DEAD' DO UPDATE ... RETURNING *}
 * or atomic CAS-fenced {@code UPDATE ... WHERE status = 'DEAD' RETURNING *} cleanly.
 */
@Repository
public class DeadLetterRepository {

    public record DeadLetter(
            UUID id,
            String aggregateId,
            String jobType,
            String failedStep,
            String payload,
            String reason,
            String errorMessage,
            int attempts,
            int failureCount,
            Instant lastFailedAt,
            String status,
            Instant createdAt,
            Instant resolvedAt,
            String resolvedBy,
            String resolutionNote
    ) {
        public StepPayload toStepPayload() {
            return new StepPayload(aggregateId, jobType, failedStep, payload);
        }
    }

    private final JdbcClient jdbc;
    private final ObjectMapper objectMapper;

    public DeadLetterRepository(JdbcClient jdbc, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    /**
     * Upserts the single open DEAD row per {@code (aggregate_id, job_type)} enforced by {@code uq_dead_letters_one_active}:
     * first failure inserts with {@code failure_count = 1}; subsequent failures update latest step/payload/reason/error
     * and increment {@code failure_count}.
     */
    DeadLetter upsertDead(StepPayload payload, String reason, String errorMessage, int attempts) {
        return jdbc.sql("""
                INSERT INTO outbox_dead_letters (
                    id, aggregate_id, job_type, failed_step,
                    payload, reason, error_message, attempts,
                    failure_count, last_failed_at, status
                )
                VALUES (
                    :id, :aggregateId, :jobType, :failedStep,
                    CAST(:payload AS jsonb), :reason, :errorMessage, :attempts,
                    1, now(), 'DEAD'
                )
                ON CONFLICT (aggregate_id, job_type)
                    WHERE status = 'DEAD'
                DO UPDATE SET
                    failed_step    = EXCLUDED.failed_step,
                    payload        = EXCLUDED.payload,
                    reason         = EXCLUDED.reason,
                    error_message  = EXCLUDED.error_message,
                    attempts       = EXCLUDED.attempts,
                    failure_count  = outbox_dead_letters.failure_count + 1,
                    last_failed_at = now()
                RETURNING *
                """)
                .param("id", UUID.randomUUID())
                .param("aggregateId", payload.aggregateId())
                .param("jobType", payload.jobType())
                .param("failedStep", payload.stepName())
                .param("payload", sanitizeJsonForJsonb(payload.payloadJson()))
                .param("reason", StepOutcome.normalizeReason(reason))
                .param("errorMessage", errorMessage)
                .param("attempts", attempts)
                .query(DeadLetter.class)
                .single();
    }

    List<DeadLetter> findActiveDead(int limit) {
        // Literal 'DEAD' guarantees Postgres hits partial index `idx_dead_letters_active`
        return jdbc.sql("""
                SELECT *
                FROM outbox_dead_letters
                WHERE status = 'DEAD'
                ORDER BY last_failed_at DESC, created_at DESC
                LIMIT :limit
                """)
                .param("limit", limit)
                .query(DeadLetter.class)
                .list();
    }

    Optional<DeadLetter> findActiveByKey(String jobType, String aggregateId) {
        // Literal 'DEAD' hits partial unique index `uq_dead_letters_one_active`
        return jdbc.sql("""
                SELECT *
                FROM outbox_dead_letters
                WHERE aggregate_id = :aggregateId
                  AND job_type = :jobType
                  AND status = 'DEAD'
                """)
                .param("aggregateId", aggregateId)
                .param("jobType", jobType)
                .query(DeadLetter.class)
                .optional();
    }

    /**
     * Atomic CAS fenced on `status = 'DEAD'`: prevents double-click redrive/discard races (only 1 operator wins).
     */
    Optional<DeadLetter> markResolved(UUID id, String targetStatus, String operatorId, String note) {
        return jdbc.sql("""
                UPDATE outbox_dead_letters
                SET status = :targetStatus,
                    resolved_at = now(),
                    resolved_by = :operatorId,
                    resolution_note = :note
                WHERE id = :id
                  AND status = 'DEAD'
                RETURNING *
                """)
                .param("id", id)
                .param("targetStatus", targetStatus)
                .param("operatorId", operatorId)
                .param("note", note)
                .query(DeadLetter.class)
                .optional();
    }

    /**
     * Auto-resolves an open DEAD row when a subsequent job for the same {@code (aggregate_id, job_type)} completes.
     * Atomic &amp; crash-idempotent: returns Optional.empty() if no open DEAD row exists (or already resolved before a crash).
     */
    Optional<DeadLetter> resolveActiveByKey(String aggregateId, String jobType, String note) {
        return jdbc.sql("""
                UPDATE outbox_dead_letters
                SET status = 'RESOLVED',
                    resolved_at = now(),
                    resolved_by = 'system',
                    resolution_note = :note
                WHERE aggregate_id = :aggregateId
                  AND job_type = :jobType
                  AND status = 'DEAD'
                RETURNING *
                """)
                .param("aggregateId", aggregateId)
                .param("jobType", jobType)
                .param("note", note)
                .query(DeadLetter.class)
                .optional();
    }

    /** Literal 'DEAD' ensures Postgres scans partial index `idx_dead_letters_active` instead of a full Seq Scan. */
    long countActiveDead() {
        return jdbc.sql("SELECT count(*) FROM outbox_dead_letters WHERE status = 'DEAD'")
                .query(Long.class)
                .single();
    }

    /** Open DLQ breakdown grouped by structured reason code (for ops dashboards without leaky dynamic Micrometer gauges). */
    Map<String, Long> countActiveDeadByReason() {
        record ReasonCount(String reason, long count) {
        }
        List<ReasonCount> rows = jdbc.sql("""
                SELECT reason, count(*) AS count
                FROM outbox_dead_letters
                WHERE status = 'DEAD'
                GROUP BY reason
                ORDER BY count DESC, reason ASC
                """)
                .query(ReasonCount.class)
                .list();
        Map<String, Long> result = new LinkedHashMap<>();
        for (ReasonCount row : rows) {
            result.put(row.reason(), row.count());
        }
        return Map.copyOf(result);
    }

    // Guarantees a poison non-JSON payload can ALWAYS be parked into JSONB outbox_dead_letters (never stuck looping).
    private String sanitizeJsonForJsonb(String raw) {
        try {
            objectMapper.readTree(raw);
            return raw;
        } catch (Exception invalidJson) {
            try {
                return objectMapper.writeValueAsString(Map.of("_rawInvalidJson", raw));
            } catch (Exception fallback) {
                return "{}";
            }
        }
    }
}

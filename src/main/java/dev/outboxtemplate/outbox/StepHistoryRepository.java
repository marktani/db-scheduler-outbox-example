package dev.outboxtemplate.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

/**
 * Append-only immutable step timeline (pure INSERTs -> zero MVCC dead tuples).
 *
 * <p>Uses {@link JdbcClient} here to keep the template JPA-free; in a Spring Data JPA service,
 * this repository can optionally be replaced with a simple JPA entity + {@code JpaRepository}.
 */
@Repository
public class StepHistoryRepository {

    public enum Outcome {
        ENQUEUED,
        SUCCEEDED,
        RECONCILED,
        RETRYABLE_FAILURE,
        FATAL_ABORTED,
        DEAD_LETTERED,
        REDRIVEN,
        DISCARDED,
        RESOLVED
    }

    public record Entry(
            long id,
            String aggregateId,
            String jobType,
            String stepName,
            int attempt,
            Outcome outcome,
            String reason,
            long durationMs,
            String actor,
            String errorMessage,
            Instant recordedAt
    ) {
    }

    private final JdbcClient jdbc;

    public StepHistoryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // Package-private: only outbox/ components write audit entries; handlers communicate via StepOutcome.
    void append(
            StepPayload payload,
            int attempt,
            Outcome outcome,
            String reason,
            long durationMs,
            String actor,
            String errorMessage
    ) {
        jdbc.sql("""
                INSERT INTO outbox_step_history (
                    aggregate_id, job_type, step_name, attempt,
                    outcome, reason, duration_ms, actor, error_message
                )
                VALUES (
                    :aggregateId, :jobType, :stepName, :attempt,
                    :outcome, :reason, :durationMs, :actor, :errorMessage
                )
                """)
                .param("aggregateId", payload.aggregateId())
                .param("jobType", payload.jobType())
                .param("stepName", payload.stepName())
                .param("attempt", attempt)
                .param("outcome", outcome.name())
                .param("reason", StepOutcome.normalizeReason(reason))
                .param("durationMs", durationMs)
                .param("actor", actor)
                .param("errorMessage", errorMessage)
                .update();
    }

    public List<Entry> findByAggregateId(String aggregateId) {
        return jdbc.sql("""
                SELECT id, aggregate_id, job_type, step_name, attempt,
                       outcome, reason, duration_ms, actor, error_message, recorded_at
                FROM outbox_step_history
                WHERE aggregate_id = :aggregateId
                ORDER BY recorded_at ASC, id ASC
                """)
                .param("aggregateId", aggregateId)
                .query(Entry.class)
                .list();
    }

    /** Most recent history entries (newest first) for compact ops/backoffice status views. */
    public List<Entry> findRecentByAggregateId(String aggregateId, int limit) {
        return jdbc.sql("""
                SELECT id, aggregate_id, job_type, step_name, attempt,
                       outcome, reason, duration_ms, actor, error_message, recorded_at
                FROM outbox_step_history
                WHERE aggregate_id = :aggregateId
                ORDER BY recorded_at DESC, id DESC
                LIMIT :limit
                """)
                .param("aggregateId", aggregateId)
                .param("limit", limit)
                .query(Entry.class)
                .list();
    }
}

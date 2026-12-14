package dev.outboxtemplate.outbox;

import com.github.kagkarlsson.scheduler.serializer.Serializer;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Read-only ops &amp; backoffice query facade for inspecting outbox state, plus queue-lag monitoring gauge.
 *
 * <p>Reads {@code scheduled_tasks} directly via {@link JdbcClient} + {@link Serializer} so status inspection
 * still works even when {@code db-scheduler.enabled=false} (kill-switch engaged during an incident).
 */
@Service
public class OutboxQueryService {

    private static final Logger log = LoggerFactory.getLogger(OutboxQueryService.class);
    private static final int DEFAULT_RECENT_HISTORY_LIMIT = 20;

    public record ActiveJob(
            String stepName,
            int attempt,
            Instant nextExecutionTime,
            boolean picked,
            String pickedBy
    ) {
    }

    public record JobStatus(
            Optional<ActiveJob> activeJob,
            Optional<DeadLetterRepository.DeadLetter> openDeadLetter,
            List<StepHistoryRepository.Entry> recentHistory
    ) {
    }

    private final JdbcClient jdbc;
    private final Serializer dbSchedulerSerializer;
    private final DeadLetterRepository deadLetterRepository;
    private final StepHistoryRepository historyRepository;

    public OutboxQueryService(
            JdbcClient jdbc,
            Serializer dbSchedulerSerializer,
            DeadLetterRepository deadLetterRepository,
            StepHistoryRepository historyRepository,
            MeterRegistry meterRegistry
    ) {
        this.jdbc = jdbc;
        this.dbSchedulerSerializer = dbSchedulerSerializer;
        this.deadLetterRepository = deadLetterRepository;
        this.historyRepository = historyRepository;

        Gauge.builder("outbox.queue.oldest_due_seconds", this, OutboxQueryService::safeOldestDueSeconds)
                .description("Age in seconds of the oldest due unpicked execution in scheduled_tasks (0 when idle)")
                .register(meterRegistry);
    }

    /**
     * Read-only snapshot for ops/support: active scheduled task (if any), open DEAD letter (if any),
     * and the most recent 20 history entries (newest first).
     */
    @Transactional(readOnly = true, timeout = 3)
    public JobStatus status(String jobType, String aggregateId) {
        Optional<ActiveJob> activeJob = findActiveJob(jobType, aggregateId);
        Optional<DeadLetterRepository.DeadLetter> openDead = deadLetterRepository.findActiveByKey(jobType, aggregateId);
        List<StepHistoryRepository.Entry> recentHistory =
                historyRepository.findRecentByAggregateId(aggregateId, DEFAULT_RECENT_HISTORY_LIMIT);
        return new JobStatus(activeJob, openDead, recentHistory);
    }

    /** Open DEAD backlog grouped by structured reason code (for ops dashboards &amp; backoffice filters). */
    @Transactional(readOnly = true, timeout = 3)
    public Map<String, Long> countActiveDeadByReason() {
        return deadLetterRepository.countActiveDeadByReason();
    }

    private Optional<ActiveJob> findActiveJob(String jobType, String aggregateId) {
        String instance = jobType + ":" + aggregateId;
        return jdbc.sql("""
                SELECT task_data, consecutive_failures, execution_time, picked, picked_by
                FROM scheduled_tasks
                WHERE task_name = :taskName
                  AND task_instance = :instance
                """)
                .param("taskName", OutboxEngine.TASK_DESCRIPTOR.getTaskName())
                .param("instance", instance)
                .query((rs, rowNum) -> {
                    byte[] raw = rs.getBytes("task_data");
                    String stepName = raw != null
                            ? dbSchedulerSerializer.deserialize(StepPayload.class, raw).stepName()
                            : "UNKNOWN";
                    int consecutiveFailures = rs.getInt("consecutive_failures");
                    OffsetDateTime execTime = rs.getObject("execution_time", OffsetDateTime.class);
                    return new ActiveJob(
                            stepName,
                            consecutiveFailures + 1,
                            execTime != null ? execTime.toInstant() : null,
                            rs.getBoolean("picked"),
                            rs.getString("picked_by")
                    );
                })
                .optional();
    }

    private double safeOldestDueSeconds() {
        try {
            Double seconds = jdbc.sql("""
                    SELECT COALESCE(EXTRACT(EPOCH FROM (now() - min(execution_time))), 0)
                    FROM scheduled_tasks
                    WHERE task_name = :taskName
                      AND picked = false
                      AND execution_time <= now()
                    """)
                    .param("taskName", OutboxEngine.TASK_DESCRIPTOR.getTaskName())
                    .query(Double.class)
                    .single();
            return Math.max(0.0, seconds);
        } catch (Exception ex) {
            log.warn("Failed to scrape outbox.queue.oldest_due_seconds gauge: {}", ex.getMessage());
            return Double.NaN;
        }
    }
}

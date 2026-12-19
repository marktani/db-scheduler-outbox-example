package dev.outboxtemplate.outbox;

/**
 * Immutable step envelope persisted in {@code scheduled_tasks.task_data} via {@code JacksonSerializer}.
 * Carries 3 required routing headers ({@code aggregateId}, {@code jobType}, {@code stepName}) plus an
 * optional lean {@code payloadJson} string (defaults to {@code "{}"}; avoid large mutable snapshots or raw PII).
 *
 * <p>Intentionally does NOT implement {@code Serializable} so any accidental fallback to
 * db-scheduler's default binary {@code JavaSerializer} fails fast with {@code NotSerializableException}.
 */
public record OutboxStep(
        String aggregateId,
        String jobType,
        String stepName,
        String payloadJson
) {

    public OutboxStep {
        aggregateId = requireNonBlank(aggregateId, "aggregateId");
        jobType = requireNonBlank(jobType, "jobType");
        stepName = requireNonBlank(stepName, "stepName");
        payloadJson = payloadJson != null ? payloadJson : "{}";
    }

    private static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("OutboxStep." + field + " must not be null or blank");
        }
        return value;
    }

    /** Convenience factory for multi-step jobs with no extra JSON payload. */
    public static OutboxStep of(String aggregateId, String jobType, String stepName) {
        return new OutboxStep(aggregateId, jobType, stepName, "{}");
    }

    /** Convenience factory for multi-step jobs carrying an optional JSON payload (e.g. a fencing key). */
    public static OutboxStep of(String aggregateId, String jobType, String stepName, String payloadJson) {
        return new OutboxStep(aggregateId, jobType, stepName, payloadJson);
    }

    /** Convenience factory for 1-step jobs implementing {@link SimpleOutboxHandler}. */
    public static OutboxStep single(String aggregateId, String jobType, String payloadJson) {
        return new OutboxStep(aggregateId, jobType, SimpleOutboxHandler.DEFAULT_STEP, payloadJson);
    }

    /** Convenience factory for 1-step {@link SimpleOutboxHandler} jobs with no extra JSON payload. */
    public static OutboxStep single(String aggregateId, String jobType) {
        return single(aggregateId, jobType, "{}");
    }

    public OutboxStep advanceTo(String nextStepName) {
        return new OutboxStep(aggregateId, jobType, nextStepName, payloadJson);
    }

    /**
     * Deterministic key across retries and redrives for this {@code (jobType, aggregateId, stepName)}.
     *
     * <p><b>WARNING:</b> Safe as a downstream idempotency key ONLY when {@code (jobType, aggregateId)} runs
     * at most once over an entity's lifetime (e.g. a unique {@code orderId} or {@code runId}). If the same
     * {@code (jobType, aggregateId)} can run multiple times (e.g. repeatable jobs on a mutable entity),
     * every job produces the SAME key — do NOT send it downstream; embed a per-run/version key in {@code payloadJson}.
     */
    public String idempotencyKey() {
        return jobType + ":" + aggregateId + ":" + stepName;
    }
}

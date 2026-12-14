package dev.outboxtemplate.outbox;

/**
 * Immutable JSON payload persisted in `scheduled_tasks.task_data` via JacksonSerializer.
 * Keep lean (IDs + small domain-specific JSON metadata — avoid raw PII blobs).
 *
 * <p>Intentionally does NOT implement {@code Serializable} so any accidental fallback to
 * db-scheduler's default binary {@code JavaSerializer} fails fast with {@code NotSerializableException}.
 */
public record StepPayload(
        String aggregateId,
        String jobType,
        String stepName,
        String payloadJson
) {

    public StepPayload {
        aggregateId = requireNonBlank(aggregateId, "aggregateId");
        jobType = requireNonBlank(jobType, "jobType");
        stepName = requireNonBlank(stepName, "stepName");
        payloadJson = payloadJson != null ? payloadJson : "{}";
    }

    private static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("StepPayload." + field + " must not be null or blank");
        }
        return value;
    }

    /** Convenience factory when handlers load fresh state from Postgres by aggregateId (no extra payload needed). */
    public static StepPayload of(String aggregateId, String jobType, String stepName) {
        return new StepPayload(aggregateId, jobType, stepName, "{}");
    }

    /** Convenience factory for 1-step jobs implementing {@link SimpleOutboxHandler}. */
    public static StepPayload singleStep(String aggregateId, String jobType, String payloadJson) {
        return new StepPayload(aggregateId, jobType, SimpleOutboxHandler.DEFAULT_STEP, payloadJson);
    }

    /** Convenience factory for 1-step {@link SimpleOutboxHandler} jobs with no extra JSON payload. */
    public static StepPayload singleStep(String aggregateId, String jobType) {
        return singleStep(aggregateId, jobType, "{}");
    }

    public StepPayload advanceTo(String nextStepName) {
        return new StepPayload(aggregateId, jobType, nextStepName, payloadJson);
    }

    /**
     * Deterministic key across retries and redrives for this {@code (jobType, aggregateId, stepName)}.
     *
     * <p><b>WARNING:</b> Safe as a downstream idempotency key ONLY when {@code (jobType, aggregateId)} runs
     * at most once over an entity's lifetime (e.g. a unique {@code orderId} or {@code runId}). If the same
     * {@code (jobType, aggregateId)} can run multiple times (e.g. repeatable sync jobs on a mutable entity),
     * every job produces the SAME key — do NOT send it downstream; embed a per-run/version key in {@code payloadJson}.
     */
    public String idempotencyKey() {
        return jobType + ":" + aggregateId + ":" + stepName;
    }
}
